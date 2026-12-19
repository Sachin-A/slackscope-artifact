package main

import (
	"encoding/json"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

type seen struct {
	url    string
	header http.Header
	body   string
}

var (
	proxyOnce   sync.Once
	proxyMu     sync.Mutex
	proxyAnswer func(r *http.Request, w http.ResponseWriter)
	proxyCalls  *[]seen
)

func outgoingProxy(t *testing.T, answer func(r *http.Request, w http.ResponseWriter)) (*sync.Mutex, *[]seen) {
	proxyOnce.Do(func() {
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := ioutil.ReadAll(r.Body)
			proxyMu.Lock()
			*proxyCalls = append(*proxyCalls, seen{r.URL.String(), r.Header.Clone(), string(b)})
			a := proxyAnswer
			proxyMu.Unlock()
			a(r, w)
		}))
		os.Setenv("HTTP_PROXY", proxy.URL)
	})
	proxyMu.Lock()
	proxyAnswer, proxyCalls = answer, &[]seen{}
	calls := proxyCalls
	proxyMu.Unlock()
	old := downstreamClient
	downstreamClient = newCallClient(&http.Transport{}, 5*time.Second)
	t.Cleanup(func() { downstreamClient = old })
	return &proxyMu, calls
}

func serve(t *testing.T, plan string, header map[string]string) (*httptest.ResponseRecorder, map[string]interface{}) {
	r := httptest.NewRequest(http.MethodPost, "http://svc-a:8080/a", strings.NewReader(plan))
	for k, v := range header {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	endpointHandler(EndpointSpec{})(w, r)
	var out map[string]interface{}
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w, out
}

func TestOutgoingCallsCarryOnlyTraceContext(t *testing.T) {
	mu, calls := outgoingProxy(t, func(r *http.Request, w http.ResponseWriter) { w.Write([]byte(`{}`)) })
	in := map[string]string{
		"Traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"Tracestate":  "vendor=opaque",
		"Baggage":     "slackscope.rid=r1,slackscope.path=svc-root>svc-a,other=x%2Cy;prop",

		"X-Slackscope-Request-Id": "r1", "X-Slackscope-Absolute-Due-Ms": "5", "X-Request-Id": "r1", "X-B3-Traceid": "abc",
	}
	w, out := serve(t, `{"work_ms":0,"parallel":[{"service":"svc-b","path":"/b","work_ms":1}],"sequential":[{"service":"svc-c","path":"/c","port":9090,"work_ms":2}]}`, in)
	if w.Code != 200 {
		t.Fatalf("status %d %s", w.Code, w.Body)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(*calls) != 2 {
		t.Fatalf("%d calls", len(*calls))
	}
	sort.Slice(*calls, func(i, j int) bool { return (*calls)[i].url < (*calls)[j].url })
	for i, want := range []string{"http://svc-b:8080/b", "http://svc-c:9090/c"} {
		c := (*calls)[i]
		if c.url != want {
			t.Errorf("call %d to %s, want %s", i, c.url, want)
		}
		var names []string
		for k := range c.header {
			switch k {
			case "User-Agent", "Accept-Encoding", "Content-Length", "Content-Type":
			default:
				names = append(names, k)
			}
		}
		sort.Strings(names)
		if strings.Join(names, " ") != "Baggage Traceparent Tracestate" {
			t.Errorf("call %s carries %v", c.url, names)
		}
		if c.header.Get("Baggage") != in["Baggage"] || c.header.Get("Tracestate") != in["Tracestate"] {
			t.Errorf("baggage or tracestate changed: %v", c.header)
		}
		if want := "00-4bf92f3577b34da6a3ce929d0e0e4736-" + out["span_id"].(string) + "-01"; c.header.Get("Traceparent") != want {
			t.Errorf("traceparent %q, want %q", c.header.Get("Traceparent"), want)
		}
		if !strings.Contains(c.body, `"work_ms"`) {
			t.Errorf("work plan not sent: %q", c.body)
		}
	}
	if out["request_id"] != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Errorf("trace id %v", out["request_id"])
	}
}

func TestStartsATraceWhenNoneCame(t *testing.T) {
	mu, calls := outgoingProxy(t, func(r *http.Request, w http.ResponseWriter) {})
	for _, tp := range []string{"", "00-00000000000000000000000000000000-00f067aa0ba902b7-01", "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01", "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "garbage"} {
		_, out := serve(t, `{"parallel":[{"service":"svc-b","path":"/b"}]}`, map[string]string{"Traceparent": tp})
		mu.Lock()
		got := (*calls)[len(*calls)-1].header
		mu.Unlock()
		trace, parent, flags, ok := parseTraceparent(got.Get("Traceparent"))
		if !ok || trace == "4bf92f3577b34da6a3ce929d0e0e4736" || parent != out["span_id"] || flags != "01" || got.Get("Baggage") != "" {
			t.Errorf("after %q: %v", tp, got)
		}
	}
	if _, _, _, ok := parseTraceparent("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00-future"); !ok {
		t.Error("a later version's extra fields are allowed")
	}
}

func TestAnyFailedCallCancelsTheRest(t *testing.T) {
	cancelled := make(chan struct{}, 4)
	mu, calls := outgoingProxy(t, func(r *http.Request, w http.ResponseWriter) {
		switch r.URL.Path {
		case "/slow":
			select {
			case <-r.Context().Done():
				cancelled <- struct{}{}
			case <-time.After(3 * time.Second):
			}
		case "/drop":
			time.Sleep(20 * time.Millisecond)
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("dropped by admission queue bound\n"))
		case "/inner":
			time.Sleep(20 * time.Millisecond)
			w.WriteHeader(http.StatusBadGateway)
			json.NewEncoder(w).Encode(map[string]string{"error": "call http://svc-x:8080/x returned 503: dropped by admission queue bound"})
		}
	})
	for _, c := range []struct{ failing, want string }{
		{"/drop", "returned 503: dropped by admission queue bound"},
		{"/inner", "returned 502: call http://svc-x:8080/x returned 503: dropped by admission queue bound"},
	} {
		start := time.Now()
		w, out := serve(t, `{"parallel":[{"service":"svc-b","path":"/slow"},{"service":"svc-c","path":"`+c.failing+`"}],"sequential":[{"service":"svc-d","path":"/never"}]}`, nil)
		select {
		case <-cancelled:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s: the open call was not cancelled", c.failing)
		}
		if w.Code != http.StatusBadGateway || !strings.HasSuffix(out["error"].(string), c.want) || strings.Contains(out["error"].(string), "canceled") {
			t.Errorf("%s: %d %v", c.failing, w.Code, out["error"])
		}
		if time.Since(start) > 2*time.Second {
			t.Errorf("%s: the span waited for the open call", c.failing)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, c := range *calls {
		if strings.HasSuffix(c.url, "/never") {
			t.Error("a call after a failure was made")
		}
	}
}

func TestFailureTextKeepsTheCause(t *testing.T) {
	long := strings.Repeat("call http://svc:8080/p returned 502: ", 200) + "dropped by admission queue bound"
	if got := failureText([]byte(long)); !strings.HasSuffix(got, "dropped by admission queue bound") || len(got) > 4100 {
		t.Errorf("%d bytes, ends %q", len(got), got[len(got)-40:])
	}
	if got := failureText([]byte(`{"error":"x"}`)); got != "x" {
		t.Errorf("%q", got)
	}
	if got := failureText([]byte("upstream connect error\n")); got != "upstream connect error" {
		t.Errorf("%q", got)
	}
}
