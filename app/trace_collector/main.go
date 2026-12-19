package main

import (
	"bufio"
	"encoding/json"
	"io/ioutil"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultMaxSpans        = 50_000
	defaultMaxStoreBytes   = 64 << 20
	defaultEstimatorWindow = 256
)

type spanRecord struct {
	RequestID     string   `json:"request_id"`
	SpanID        string   `json:"span_id"`
	ParentSpanID  string   `json:"parent_span_id,omitempty"`
	Service       string   `json:"service"`
	Path          string   `json:"path"`
	Method        string   `json:"method"`
	CallerService string   `json:"caller_service,omitempty"`
	PathServices  []string `json:"path_services,omitempty"`
	RootEndpoint  string   `json:"root_endpoint,omitempty"`
	RequestType   string   `json:"request_type,omitempty"`
	StageKey      string   `json:"stage_key,omitempty"`
	TenantID      string   `json:"tenant_id,omitempty"`
	NodeName      string   `json:"node_name,omitempty"`
	PodName       string   `json:"pod_name,omitempty"`
	PodUID        string   `json:"pod_uid,omitempty"`
	StartUnixNano int64    `json:"start_unix_nano"`
	EndUnixNano   int64    `json:"end_unix_nano"`
	ElapsedMs     float64  `json:"elapsed_ms"`
	SampledWorkMs float64  `json:"sampled_work_ms"`
	Children      []string `json:"children,omitempty"`
	StatusCode    int      `json:"status_code"`
	Error         string   `json:"error,omitempty"`
	CollectedAt   int64    `json:"collected_at_unix_nano,omitempty"`

	Baggage string `json:"baggage,omitempty"`
}

func fromBaggage(rec *spanRecord) {
	raw := rec.Baggage
	rec.Baggage = ""
	own := map[string]string{}
	for _, m := range strings.Split(raw, ",") {
		m = strings.Trim(m, " \t")
		eq := strings.IndexByte(m, '=')
		if eq <= 0 || !strings.HasPrefix(m, "slackscope.") {
			continue
		}
		value := m[eq+1:]
		if i := strings.IndexByte(value, ';'); i >= 0 {
			value = value[:i]
		}
		if v, err := url.PathUnescape(strings.Trim(value, " \t")); err == nil {
			value = v
		}
		own[strings.TrimRight(m[:eq], " \t")] = value
	}
	if len(own) == 0 {
		return
	}
	if rid := own["slackscope.rid"]; rid != "" {
		rec.RequestID = rid
	}
	if rec.RootEndpoint == "" {
		rec.RootEndpoint = own["slackscope.root"]
	}
	if rec.RequestType == "" {
		rec.RequestType = own["slackscope.type"]
		if rec.RequestType == "" {
			rec.RequestType = rec.RootEndpoint
		}
	}
	if rec.CallerService == "" && len(rec.PathServices) == 0 {

		var path []string
		for _, p := range strings.Split(own["slackscope.path"], ">") {
			if p = strings.TrimSpace(p); p != "" {
				path = append(path, p)
			}
		}
		if n := len(path); n > 0 {
			path = path[:n-1]
		}
		if n := len(path); n > 0 {
			rec.CallerService = path[n-1]
			rec.PathServices = path
		}
	}
}

type collector struct {
	mu              sync.RWMutex
	spans           []spanRecord
	storePath       string
	maxSpans        int
	maxStoreBytes   int64
	storeBytes      int64
	droppedSpans    uint64
	estimatorWindow int
	serviceTimes    map[string]*serviceTimeWindow
}

type serviceTimeWindow struct {
	RequestType string
	StageKey    string
	Service     string
	Samples     []float64
	Next        int
	TotalCount  uint64
}

type serviceTimeEstimate struct {
	RequestType string  `json:"request_type"`
	StageKey    string  `json:"stage_key"`
	Service     string  `json:"service,omitempty"`
	WindowCount int     `json:"window_count"`
	TotalCount  uint64  `json:"total_count"`
	MeanMs      float64 `json:"mean_ms"`
	P50Ms       float64 `json:"p50_ms"`
	P95Ms       float64 `json:"p95_ms"`
}

type serviceTimeSnapshot struct {
	ObservedAtUnixMs int64                 `json:"observed_at_unix_ms"`
	WindowSize       int                   `json:"window_size"`
	Source           string                `json:"source"`
	Estimates        []serviceTimeEstimate `json:"estimates"`
}

func newCollector(storePath string, maxSpans int, maxStoreBytes int64) *collector {
	return newCollectorWithEstimator(storePath, maxSpans, maxStoreBytes, defaultEstimatorWindow)
}

func newCollectorWithEstimator(storePath string, maxSpans int, maxStoreBytes int64, estimatorWindow int) *collector {
	if estimatorWindow < 1 {
		estimatorWindow = defaultEstimatorWindow
	}
	c := &collector{
		storePath:       strings.TrimSpace(storePath),
		maxSpans:        maxSpans,
		maxStoreBytes:   maxStoreBytes,
		estimatorWindow: estimatorWindow,
		serviceTimes:    map[string]*serviceTimeWindow{},
	}
	if c.storePath != "" {
		c.load()
	}
	return c
}

func (c *collector) appendMemoryLocked(rec spanRecord) bool {
	evicted := false
	if c.maxSpans > 0 && len(c.spans) >= c.maxSpans {
		drop := c.maxSpans / 10
		if drop < 1 {
			drop = 1
		}
		if drop > len(c.spans) {
			drop = len(c.spans)
		}
		copy(c.spans, c.spans[drop:])
		c.spans = c.spans[:len(c.spans)-drop]
		c.droppedSpans += uint64(drop)
		evicted = true
	}
	c.spans = append(c.spans, rec)
	return evicted
}

func (c *collector) load() {
	f, err := os.Open(c.storePath)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("trace load failed: %v", err)
		}
		return
	}
	defer f.Close()

	loaded := 0
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(strings.TrimSpace(string(line))) == 0 {
			continue
		}
		var rec spanRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			log.Printf("trace load decode failed: %v", err)
			continue
		}
		c.appendMemoryLocked(rec)
		c.observeServiceTimeLocked(rec)
		loaded++
	}
	if err := scanner.Err(); err != nil {
		log.Printf("trace load scanner failed: %v", err)
	}
	if info, err := f.Stat(); err == nil {
		c.storeBytes = info.Size()
	}
	if loaded > len(c.spans) || (c.maxStoreBytes > 0 && c.storeBytes > c.maxStoreBytes) {
		if err := c.compactLocked(); err != nil {
			log.Printf("trace store compaction after load failed: %v", err)
		}
	}
}

func (c *collector) append(rec spanRecord) error {
	rec.CollectedAt = time.Now().UnixNano()
	c.mu.Lock()
	defer c.mu.Unlock()
	evicted := c.appendMemoryLocked(rec)
	c.observeServiceTimeLocked(rec)

	if c.storePath == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(c.storePath), 0o755); err != nil {
		return err
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	f, err := os.OpenFile(c.storePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	c.storeBytes += int64(len(raw))
	if evicted || (c.maxStoreBytes > 0 && c.storeBytes > c.maxStoreBytes) {
		return c.compactLocked()
	}
	return nil
}

func (c *collector) compactLocked() error {
	if c.storePath == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(c.storePath), 0o755); err != nil {
		return err
	}
	tmp, err := ioutil.TempFile(filepath.Dir(c.storePath), ".spans-*.ndjson")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		_ = tmp.Close()
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()
	enc := json.NewEncoder(tmp)
	for _, rec := range c.spans {
		if err := enc.Encode(rec); err != nil {
			return err
		}
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, c.storePath); err != nil {
		return err
	}
	info, err := os.Stat(c.storePath)
	if err != nil {
		return err
	}
	c.storeBytes = info.Size()
	ok = true
	return nil
}

func (c *collector) list(requestID string) []spanRecord {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if requestID == "" {
		out := make([]spanRecord, len(c.spans))
		copy(out, c.spans)
		return out
	}
	out := make([]spanRecord, 0)
	for _, rec := range c.spans {
		if rec.RequestID == requestID {
			out = append(out, rec)
		}
	}
	return out
}

func (c *collector) clear() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.spans = nil
	c.storeBytes = 0
	c.droppedSpans = 0
	c.serviceTimes = map[string]*serviceTimeWindow{}
	if c.storePath == "" {
		return nil
	}
	if err := os.Remove(c.storePath); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func canonicalStageKey(rec spanRecord) string {
	if key := strings.TrimSpace(rec.StageKey); key != "" {
		return key
	}
	service := strings.TrimSpace(rec.Service)
	path := strings.TrimSpace(rec.Path)
	if service != "" && path != "" {
		return service + "@" + path
	}
	if service != "" {
		return service
	}
	return path
}

func (c *collector) observeServiceTimeLocked(rec spanRecord) {
	requestType := strings.TrimSpace(rec.RequestType)
	stage := canonicalStageKey(rec)

	if requestType == "" || stage == "" || rec.ElapsedMs <= 0 || rec.Error != "" || rec.StatusCode >= 500 {
		return
	}
	key := requestType + "\x00" + stage
	window := c.serviceTimes[key]
	if window == nil {
		window = &serviceTimeWindow{
			RequestType: requestType,
			StageKey:    stage,
			Service:     strings.TrimSpace(rec.Service),
		}
		c.serviceTimes[key] = window
	}
	window.TotalCount++
	if c.estimatorWindow <= 0 {
		return
	}
	if len(window.Samples) < c.estimatorWindow {
		window.Samples = append(window.Samples, rec.ElapsedMs)
		return
	}
	window.Samples[window.Next] = rec.ElapsedMs
	window.Next = (window.Next + 1) % c.estimatorWindow
}

func empiricalQuantile(sortedValues []float64, q float64) float64 {
	if len(sortedValues) == 0 {
		return 0
	}
	if len(sortedValues) == 1 || q <= 0 {
		return sortedValues[0]
	}
	if q >= 1 {
		return sortedValues[len(sortedValues)-1]
	}
	position := q * float64(len(sortedValues)-1)
	lower := int(math.Floor(position))
	upper := int(math.Ceil(position))
	if lower == upper {
		return sortedValues[lower]
	}
	weight := position - float64(lower)
	return sortedValues[lower]*(1-weight) + sortedValues[upper]*weight
}

func (c *collector) serviceTimeSnapshot() serviceTimeSnapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := serviceTimeSnapshot{
		ObservedAtUnixMs: time.Now().UnixNano() / 1_000_000,
		WindowSize:       c.estimatorWindow,
		Source:           "application_local_elapsed_ms",
		Estimates:        make([]serviceTimeEstimate, 0, len(c.serviceTimes)),
	}
	for _, window := range c.serviceTimes {
		values := append([]float64{}, window.Samples...)
		if len(values) == 0 {
			continue
		}
		sort.Float64s(values)
		sum := 0.0
		for _, value := range values {
			sum += value
		}
		out.Estimates = append(out.Estimates, serviceTimeEstimate{
			RequestType: window.RequestType,
			StageKey:    window.StageKey,
			Service:     window.Service,
			WindowCount: len(values),
			TotalCount:  window.TotalCount,
			MeanMs:      sum / float64(len(values)),
			P50Ms:       empiricalQuantile(values, 0.50),
			P95Ms:       empiricalQuantile(values, 0.95),
		})
	}
	sort.Slice(out.Estimates, func(i, j int) bool {
		if out.Estimates[i].RequestType != out.Estimates[j].RequestType {
			return out.Estimates[i].RequestType < out.Estimates[j].RequestType
		}
		return out.Estimates[i].StageKey < out.Estimates[j].StageKey
	})
	return out
}

type collectorStats struct {
	StoredSpans   int    `json:"stored_spans"`
	DroppedSpans  uint64 `json:"dropped_spans"`
	MaxSpans      int    `json:"max_spans"`
	StoreBytes    int64  `json:"store_bytes"`
	MaxStoreBytes int64  `json:"max_store_bytes"`
}

type endpointTraffic struct {
	Service        string `json:"service"`
	NodeName       string `json:"node_name,omitempty"`
	PodName        string `json:"pod_name,omitempty"`
	PodUID         string `json:"pod_uid,omitempty"`
	Spans          int    `json:"spans"`
	UniqueRequests int    `json:"unique_requests"`
}

func (c *collector) trafficByEndpoint() []endpointTraffic {
	c.mu.RLock()
	defer c.mu.RUnlock()
	type trafficState struct {
		traffic  endpointTraffic
		requests map[string]struct{}
	}
	byKey := map[string]*trafficState{}
	for _, rec := range c.spans {
		key := rec.Service + "\x00" + rec.NodeName + "\x00" + rec.PodName + "\x00" + rec.PodUID
		state := byKey[key]
		if state == nil {
			state = &trafficState{
				traffic: endpointTraffic{
					Service:  rec.Service,
					NodeName: rec.NodeName,
					PodName:  rec.PodName,
					PodUID:   rec.PodUID,
				},
				requests: map[string]struct{}{},
			}
			byKey[key] = state
		}
		state.traffic.Spans++
		state.requests[rec.RequestID] = struct{}{}
	}
	out := make([]endpointTraffic, 0, len(byKey))
	for _, state := range byKey {
		state.traffic.UniqueRequests = len(state.requests)
		out = append(out, state.traffic)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Service != out[j].Service {
			return out[i].Service < out[j].Service
		}
		if out[i].PodName != out[j].PodName {
			return out[i].PodName < out[j].PodName
		}
		return out[i].PodUID < out[j].PodUID
	})
	return out
}

func (c *collector) stats() collectorStats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return collectorStats{
		StoredSpans: len(c.spans), DroppedSpans: c.droppedSpans,
		MaxSpans: c.maxSpans, StoreBytes: c.storeBytes, MaxStoreBytes: c.maxStoreBytes,
	}
}

func (c *collector) countsByRequest() map[string]int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := map[string]int{}
	for _, rec := range c.spans {
		out[rec.RequestID]++
	}
	return out
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func getenvInt64(key string, fallback int64) int64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < 0 {
		log.Printf("invalid %s=%q; using %d", key, raw, fallback)
		return fallback
	}
	return value
}

func main() {
	port := os.Getenv("TRACE_COLLECTOR_PORT")
	if port == "" {
		port = "8080"
	}
	storePath := os.Getenv("TRACE_STORE_PATH")
	maxSpans := int(getenvInt64("TRACE_MAX_SPANS", defaultMaxSpans))
	maxStoreBytes := getenvInt64("TRACE_MAX_STORE_BYTES", defaultMaxStoreBytes)
	estimatorWindow := int(getenvInt64("TRACE_ESTIMATOR_WINDOW", defaultEstimatorWindow))
	c := newCollectorWithEstimator(storePath, maxSpans, maxStoreBytes, estimatorWindow)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true})
	})
	mux.HandleFunc("/api/spans", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			var rec spanRecord
			if err := json.NewDecoder(r.Body).Decode(&rec); err != nil {
				http.Error(w, "bad span", http.StatusBadRequest)
				return
			}
			fromBaggage(&rec)
			if rec.RequestID == "" || rec.SpanID == "" || rec.Service == "" {
				http.Error(w, "missing required span fields", http.StatusBadRequest)
				return
			}
			if err := c.append(rec); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			writeJSON(w, http.StatusCreated, map[string]interface{}{"stored": true})
		case http.MethodGet:
			requestID := strings.TrimSpace(r.URL.Query().Get("request_id"))
			spans := c.list(requestID)
			writeJSON(w, http.StatusOK, map[string]interface{}{
				"count":     len(spans),
				"spans":     spans,
				"retention": c.stats(),
			})
		case http.MethodDelete:
			if err := c.clear(); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			writeJSON(w, http.StatusOK, map[string]interface{}{"cleared": true})
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/api/summary", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"total_spans":            len(c.list("")),
			"requests_by_span_count": c.countsByRequest(),
			"traffic_by_endpoint":    c.trafficByEndpoint(),
			"retention":              c.stats(),
		})
	})
	mux.HandleFunc("/api/service-time-estimates", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, http.StatusOK, c.serviceTimeSnapshot())
	})

	addr := ":" + port
	log.Printf("trace collector listening on %s store_path=%q max_spans=%d max_store_bytes=%d estimator_window=%d", addr, storePath, maxSpans, maxStoreBytes, estimatorWindow)
	log.Fatal(http.ListenAndServe(addr, mux))
}
