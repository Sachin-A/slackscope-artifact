package main

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/ioutil"
	"log"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	headerTraceParent = "Traceparent"
	headerTraceState  = "Tracestate"
	headerBaggage     = "Baggage"
)

type CallSpec struct {
	Service string            `json:"service"`
	Port    int               `json:"port"`
	Path    string            `json:"path"`
	Method  string            `json:"method"`
	Headers map[string]string `json:"headers,omitempty"`
}

type DistSpec struct {
	Type       string    `json:"type,omitempty"`
	MeanMs     float64   `json:"mean_ms,omitempty"`
	StdMs      float64   `json:"std_ms,omitempty"`
	MinMs      float64   `json:"min_ms,omitempty"`
	MaxMs      float64   `json:"max_ms,omitempty"`
	ConstantMs float64   `json:"constant_ms,omitempty"`
	ValuesMs   []float64 `json:"values_ms,omitempty"`
}

type EndpointSpec struct {
	ProcessTimeMs   int        `json:"process_time_ms,omitempty"`
	Process         DistSpec   `json:"process,omitempty"`
	RequestType     string     `json:"request_type,omitempty"`
	SequentialCalls []CallSpec `json:"sequential_calls,omitempty"`
	ParallelCalls   []CallSpec `json:"parallel_calls,omitempty"`
	PostCalls       []CallSpec `json:"post_calls,omitempty"`
}

type Config struct {
	Endpoints map[string]EndpointSpec `json:"endpoints"`
}

type workPlan struct {
	WorkMs     float64    `json:"work_ms"`
	SpanID     string     `json:"span_id,omitempty"`
	Service    string     `json:"service,omitempty"`
	Path       string     `json:"path,omitempty"`
	Method     string     `json:"method,omitempty"`
	Port       int        `json:"port,omitempty"`
	Parallel   []workPlan `json:"parallel,omitempty"`
	Sequential []workPlan `json:"sequential,omitempty"`
	Post       []workPlan `json:"post,omitempty"`
}

const maxPlanBytes = 4 << 20

func planChildNames(plan *workPlan) []string {
	out := make([]string, 0, len(plan.Parallel)+len(plan.Sequential)+len(plan.Post))
	for _, group := range [][]workPlan{plan.Parallel, plan.Sequential, plan.Post} {
		for _, call := range group {
			out = append(out, fmt.Sprintf("%s@%s", call.Service, call.Path))
		}
	}
	return out
}

func plannedCalls(children []workPlan) ([]CallSpec, []*workPlan) {
	specs := make([]CallSpec, 0, len(children))
	plans := make([]*workPlan, 0, len(children))
	for i := range children {
		child := children[i]
		method := child.Method
		if method == "" {
			method = http.MethodPost
		}
		port := child.Port
		if port == 0 {
			port = 8080
		}
		specs = append(specs, CallSpec{Service: child.Service, Path: child.Path, Method: method, Port: port})
		plans = append(plans, &children[i])
	}
	return specs, plans
}

type spanContext struct {
	TraceID      string
	SpanID       string
	ParentSpanID string
	Flags        string
}

type traceRecord struct {
	RequestID     string   `json:"request_id"`
	SpanID        string   `json:"span_id"`
	ParentSpanID  string   `json:"parent_span_id,omitempty"`
	Service       string   `json:"service"`
	StageKey      string   `json:"stage_key,omitempty"`
	Path          string   `json:"path"`
	Method        string   `json:"method"`
	Baggage       string   `json:"baggage,omitempty"`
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
}

var (
	serviceName        string
	nodeName           string
	podName            string
	podUID             string
	defaultProcessTime int
	processSeed        string
	workMode           string
	traceCollectorURL  string
	downstreamTimeout  time.Duration
	workCPUOpsPerMs    float64
	downstreamClient   *http.Client
	traceClient        *http.Client
	traceQueue         chan traceRecord
	workSink           uint64
)

func getenvInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func getenvDurationMs(key string, def time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return time.Duration(n) * time.Millisecond
}

func getenvFloat(key string, def float64) float64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return def
	}
	return n
}

func normalizeDist(spec DistSpec, defaultMs int) DistSpec {
	if spec.Type == "" && len(spec.ValuesMs) > 0 {
		spec.Type = "empirical"
	}
	if spec.Type == "" && spec.ConstantMs == 0 && spec.MeanMs == 0 && defaultMs > 0 {
		spec.Type = "constant"
		spec.ConstantMs = float64(defaultMs)
	}
	if spec.Type == "" {
		if len(spec.ValuesMs) > 0 {
			spec.Type = "empirical"
		} else if spec.ConstantMs > 0 {
			spec.Type = "constant"
		} else if spec.MeanMs > 0 || spec.StdMs > 0 {
			spec.Type = "normal"
		} else {
			spec.Type = "constant"
			spec.ConstantMs = 0
		}
	}
	if spec.Type == "normal" || spec.Type == "gaussian" {
		if spec.MeanMs == 0 && spec.ConstantMs > 0 {
			spec.MeanMs = spec.ConstantMs
		}
	}
	if spec.MinMs < 0 {
		spec.MinMs = 0
	}
	return spec
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := crand.Read(b); err != nil {
		binary.BigEndian.PutUint64(b[len(b)-8:], uint64(time.Now().UnixNano()))
	}
	return hex.EncodeToString(b)
}

func isLowerHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	zero := true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
		zero = zero && c == '0'
	}
	return !zero
}

func parseTraceparent(raw string) (traceID, parentID, flags string, ok bool) {
	parts := strings.Split(strings.TrimSpace(raw), "-")
	if len(parts) < 4 || len(parts[0]) != 2 || parts[0] == "ff" || len(parts[3]) != 2 || (parts[0] == "00" && len(parts) != 4) {
		return "", "", "", false
	}
	if !isLowerHex(parts[1], 32) || !isLowerHex(parts[2], 16) {
		return "", "", "", false
	}
	return parts[1], parts[2], parts[3], true
}

func requestContextFromHeaders(r *http.Request) spanContext {
	ctx := spanContext{SpanID: randomHex(8), Flags: "01"}
	if traceID, parentID, flags, ok := parseTraceparent(r.Header.Get(headerTraceParent)); ok {
		ctx.TraceID, ctx.ParentSpanID, ctx.Flags = traceID, parentID, flags
	} else {
		ctx.TraceID = randomHex(16)
	}
	return ctx
}

func propagateTraceContext(in http.Header, out *http.Request, ctx spanContext) {
	out.Header.Set(headerTraceParent, "00-"+ctx.TraceID+"-"+ctx.SpanID+"-"+ctx.Flags)
	for _, name := range []string{headerTraceState, headerBaggage} {
		if values := in.Values(name); len(values) > 0 {
			out.Header[name] = append([]string(nil), values...)
		}
	}
}

func stageKey(service, endpointPath string) string {
	service = strings.TrimSpace(service)
	endpointPath = strings.TrimSpace(endpointPath)
	if service == "" {
		return endpointPath
	}
	if endpointPath == "" {
		return service
	}
	return service + "@" + endpointPath
}

func plannedChildNames(spec EndpointSpec) []string {
	out := make([]string, 0, len(spec.ParallelCalls)+len(spec.SequentialCalls)+len(spec.PostCalls))
	for _, call := range spec.ParallelCalls {
		if strings.TrimSpace(call.Service) != "" {
			out = append(out, stageKey(call.Service, call.Path))
		}
	}
	for _, call := range spec.SequentialCalls {
		if strings.TrimSpace(call.Service) != "" {
			out = append(out, stageKey(call.Service, call.Path))
		}
	}
	for _, call := range spec.PostCalls {
		if strings.TrimSpace(call.Service) != "" {
			out = append(out, stageKey(call.Service, call.Path))
		}
	}
	return out
}

func deterministicUnit(seedKey string, salt byte) float64 {
	sum := sha1.Sum(append([]byte(seedKey), salt))
	n := binary.BigEndian.Uint64(sum[:8])
	v := float64(n%9_999_999_999) / 9_999_999_999.0
	if v <= 0 {
		return 1e-12
	}
	if v >= 1 {
		return 1 - 1e-12
	}
	return v
}

func deterministicIndex(seedKey string, salt byte, n int) int {
	if n <= 1 {
		return 0
	}
	sum := sha1.Sum(append([]byte(seedKey), salt))
	v := binary.BigEndian.Uint64(sum[:8])
	return int(v % uint64(n))
}

func sampleWorkMs(spec DistSpec, ctx spanContext, endpointPath string) float64 {
	spec = normalizeDist(spec, 0)
	key := processSeed + "|" + ctx.TraceID + "|" + serviceName + "|" + endpointPath
	switch strings.ToLower(spec.Type) {
	case "constant", "fixed", "deterministic":
		return clampWork(spec.ConstantMs, spec.MinMs, spec.MaxMs)
	case "empirical":
		if len(spec.ValuesMs) == 0 {
			return clampWork(spec.ConstantMs, spec.MinMs, spec.MaxMs)
		}
		idx := deterministicIndex(key, 0x33, len(spec.ValuesMs))
		return clampWork(spec.ValuesMs[idx], spec.MinMs, spec.MaxMs)
	case "normal", "gaussian":
		mean := spec.MeanMs
		if mean == 0 {
			mean = spec.ConstantMs
		}
		std := spec.StdMs
		if std == 0 {
			return clampWork(mean, spec.MinMs, spec.MaxMs)
		}
		u1 := deterministicUnit(key, 0x11)
		u2 := deterministicUnit(key, 0x22)
		z := math.Sqrt(-2*math.Log(u1)) * math.Cos(2*math.Pi*u2)
		return clampWork(mean+std*z, spec.MinMs, spec.MaxMs)
	default:
		return clampWork(spec.ConstantMs, spec.MinMs, spec.MaxMs)
	}
}

func clampWork(v, minV, maxV float64) float64 {
	if minV > 0 && v < minV {
		v = minV
	}
	if maxV > 0 && v > maxV {
		v = maxV
	}
	if v < 0 {
		v = 0
	}
	return v
}

var postWorkFraction = getenvFloat("POST_WORK_FRACTION", 0)

func runWork(ms float64) {
	if ms <= 0 {
		return
	}
	switch workMode {
	case "cpu", "busy":
		ops := uint64(math.Round(ms * workCPUOpsPerMs))
		if ops == 0 {
			ops = 1
		}
		runCPUOps(ops)
		return
	case "sleep":
		time.Sleep(time.Duration(ms * float64(time.Millisecond)))
	default:
		time.Sleep(time.Duration(ms * float64(time.Millisecond)))
	}
}

func runCPUOps(ops uint64) {
	x := atomic.AddUint64(&workSink, 0x9e3779b97f4a7c15)
	for i := uint64(0); i < ops; i++ {
		x ^= x << 7
		x ^= x >> 9
		x = x*2862933555777941757 + 3037000493 + i
	}
	atomic.StoreUint64(&workSink, x)
}

func calibrateCPUOpsPerMs() float64 {
	if preset := getenvFloat("WORK_CPU_OPS_PER_MS", 0); preset > 0 {
		return preset
	}
	targetMs := getenvInt("WORK_CPU_CALIBRATION_MS", 200)
	if targetMs <= 0 {
		targetMs = 200
	}
	batchOps := uint64(getenvInt("WORK_CPU_CALIBRATION_BATCH_OPS", 250000))
	if batchOps < 1000 {
		batchOps = 1000
	}
	warmupBatches := getenvInt("WORK_CPU_CALIBRATION_WARMUP_BATCHES", 2)
	if warmupBatches < 0 {
		warmupBatches = 0
	}
	rounds := getenvInt("WORK_CPU_CALIBRATION_ROUNDS", 5)
	if rounds <= 0 {
		rounds = 1
	}
	for i := 0; i < warmupBatches; i++ {
		runCPUOps(batchOps)
	}

	samples := make([]float64, 0, rounds)
	targetDur := time.Duration(targetMs) * time.Millisecond
	for i := 0; i < rounds; i++ {
		start := time.Now()
		var totalOps uint64
		for time.Since(start) < targetDur {
			runCPUOps(batchOps)
			totalOps += batchOps
		}
		elapsedMs := time.Since(start).Seconds() * 1000.0
		if elapsedMs <= 0 || totalOps == 0 {
			continue
		}
		samples = append(samples, float64(totalOps)/elapsedMs)
	}
	if len(samples) == 0 {
		return 1
	}
	sort.Float64s(samples)
	mid := len(samples) / 2
	if len(samples)%2 == 1 {
		return samples[mid]
	}
	return (samples[mid-1] + samples[mid]) / 2.0
}

func failureText(body []byte) string {
	var answer struct {
		Error string `json:"error"`
	}
	text := strings.TrimSpace(string(body))
	if json.Unmarshal(body, &answer) == nil && answer.Error != "" {
		text = answer.Error
	}
	const most = 4096
	if len(text) > most {
		text = "..." + text[len(text)-most:]
	}
	return text
}

func doCall(ctx context.Context, spec CallSpec, parent spanContext, in http.Header, plan *workPlan) error {
	port := spec.Port
	if port == 0 {
		port = 8080
	}
	url := fmt.Sprintf("http://%s:%d%s", spec.Service, port, spec.Path)
	method := spec.Method
	if method == "" {
		method = http.MethodGet
	}
	var bodyReader io.Reader
	if plan != nil {
		encoded, err := json.Marshal(plan)
		if err != nil {
			return fmt.Errorf("marshal child plan for %s: %w", url, err)
		}
		bodyReader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, bodyReader)
	if err != nil {
		return fmt.Errorf("create request to %s: %w", url, err)
	}
	if plan != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	propagateTraceContext(in, req, parent)
	for k, v := range spec.Headers {
		req.Header.Set(k, v)
	}

	resp, err := downstreamClient.Do(req)
	if err != nil {
		return fmt.Errorf("call %s: %w", url, err)
	}
	defer resp.Body.Close()
	body, _ := ioutil.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("call %s returned %d: %s", url, resp.StatusCode, failureText(body))
	}
	return nil
}

func postTrace(record traceRecord) {
	if traceCollectorURL == "" {
		return
	}
	body, err := json.Marshal(record)
	if err != nil {
		log.Printf("[%s] trace marshal failed: %v", serviceName, err)
		return
	}
	req, err := http.NewRequest(http.MethodPost, traceCollectorURL, bytes.NewReader(body))
	if err != nil {
		log.Printf("[%s] trace request build failed: %v", serviceName, err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := traceClient.Do(req)
	if err != nil {
		log.Printf("[%s] trace post failed: %v", serviceName, err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusAccepted {
		log.Printf("[%s] trace post returned status=%d", serviceName, resp.StatusCode)
	}
}

func emitTrace(record traceRecord) {
	if traceCollectorURL == "" {
		return
	}
	if traceQueue == nil {
		go postTrace(record)
		return
	}
	select {
	case traceQueue <- record:
	default:
		go postTrace(record)
	}
}

func newCallClient(base *http.Transport, timeout time.Duration) *http.Client {
	calls := base.Clone()
	calls.Proxy = http.ProxyFromEnvironment
	return &http.Client{Timeout: timeout, Transport: calls}
}

func endpointHandler(spec EndpointSpec) http.HandlerFunc {
	spec.Process = normalizeDist(spec.Process, spec.ProcessTimeMs)
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := requestContextFromHeaders(r)

		var plan *workPlan
		if r.Body != nil {
			if raw, err := ioutil.ReadAll(io.LimitReader(r.Body, maxPlanBytes)); err == nil && len(raw) > 0 {
				decoded := &workPlan{}
				if err := json.Unmarshal(raw, decoded); err == nil {
					plan = decoded
				} else {
					log.Printf("[%s] malformed work plan on %s: %v", serviceName, r.URL.Path, err)
				}
			}
		}

		start := time.Now()
		childNames := plannedChildNames(spec)
		workMs := sampleWorkMs(spec.Process, ctx, r.URL.Path)
		if plan != nil {
			workMs = plan.WorkMs
			childNames = planChildNames(plan)
		}
		var (
			mu       sync.Mutex
			firstErr string
		)

		var failed int32
		callCtx, cancelCalls := context.WithCancel(r.Context())
		defer cancelCalls()
		recordErr := func(err error) {
			if err == nil {
				return
			}
			mu.Lock()
			if firstErr == "" {
				firstErr = err.Error()
			}
			mu.Unlock()
			atomic.StoreInt32(&failed, 1)
			cancelCalls()
		}
		hasFailed := func() bool { return atomic.LoadInt32(&failed) == 1 }

		parallel, sequential, post := spec.ParallelCalls, spec.SequentialCalls, spec.PostCalls
		var parallelPlans, sequentialPlans, postPlans []*workPlan
		if plan != nil {
			parallel, parallelPlans = plannedCalls(plan.Parallel)
			sequential, sequentialPlans = plannedCalls(plan.Sequential)
			post, postPlans = plannedCalls(plan.Post)
		} else {
			parallelPlans = make([]*workPlan, len(parallel))
			sequentialPlans = make([]*workPlan, len(sequential))
			postPlans = make([]*workPlan, len(post))
		}

		var wg sync.WaitGroup
		for i, call := range parallel {
			call, childPlan := call, parallelPlans[i]
			wg.Add(1)
			go func() {
				defer wg.Done()
				recordErr(doCall(callCtx, call, ctx, r.Header, childPlan))
			}()
		}

		answerWork := 0.0
		if len(sequential)+len(post) > 0 {
			answerWork = postWorkFraction * workMs
		}
		runWork(workMs - answerWork)
		localDone := time.Now()

		wg.Wait()

		for i, call := range sequential {
			if hasFailed() {
				break
			}
			recordErr(doCall(callCtx, call, ctx, r.Header, sequentialPlans[i]))
		}

		for i, call := range post {
			if hasFailed() {
				break
			}
			recordErr(doCall(callCtx, call, ctx, r.Header, postPlans[i]))
		}
		if answerWork > 0 && !hasFailed() {
			runWork(answerWork)
		}

		status := http.StatusOK
		mu.Lock()
		errText := firstErr
		mu.Unlock()
		if errText != "" {
			status = http.StatusBadGateway
		}

		localElapsed := localDone.Sub(start)
		responseElapsed := time.Since(start)
		emitTrace(traceRecord{
			RequestID:     ctx.TraceID,
			SpanID:        ctx.SpanID,
			ParentSpanID:  ctx.ParentSpanID,
			Service:       serviceName,
			StageKey:      stageKey(serviceName, r.URL.Path),
			Path:          r.URL.Path,
			Method:        r.Method,
			Baggage:       strings.Join(r.Header.Values(headerBaggage), ","),
			NodeName:      nodeName,
			PodName:       podName,
			PodUID:        podUID,
			StartUnixNano: start.UnixNano(),
			EndUnixNano:   localDone.UnixNano(),
			ElapsedMs:     localElapsed.Seconds() * 1000.0,
			SampledWorkMs: workMs,
			Children:      append([]string{}, childNames...),
			StatusCode:    status,
			Error:         errText,
		})

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"service":          serviceName,
			"elapsed_ms":       responseElapsed.Seconds() * 1000.0,
			"local_elapsed_ms": localElapsed.Seconds() * 1000.0,
			"sampled_work_ms":  workMs,
			"path":             r.URL.Path,
			"request_id":       ctx.TraceID,
			"span_id":          ctx.SpanID,
			"children":         childNames,
			"error":            errText,
		})
	}
}

func processHandler(w http.ResponseWriter, r *http.Request) {
	spec := EndpointSpec{}
	processMs := defaultProcessTime
	if v := r.URL.Query().Get("process_ms"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			processMs = n
		}
	}
	spec.Process = DistSpec{
		Type:       "constant",
		ConstantMs: float64(processMs),
	}
	endpointHandler(spec)(w, r)
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK"))
}

func main() {
	serviceName = os.Getenv("SERVICE_NAME")
	if serviceName == "" {
		serviceName = "unknown"
	}
	nodeName = os.Getenv("NODE_NAME")
	podName = os.Getenv("POD_NAME")
	podUID = os.Getenv("POD_UID")
	defaultProcessTime = getenvInt("PROCESS_TIME_MS", 0)
	processSeed = os.Getenv("PROCESS_SEED")
	if processSeed == "" {
		processSeed = "0"
	}
	workMode = strings.ToLower(strings.TrimSpace(os.Getenv("WORK_MODE")))
	if workMode == "" {
		workMode = "cpu"
	}
	traceCollectorURL = strings.TrimSpace(os.Getenv("TRACE_COLLECTOR_URL"))
	downstreamTimeout = getenvDurationMs("DOWNSTREAM_HTTP_TIMEOUT_MS", 60*time.Second)
	traceQueueSize := getenvInt("TRACE_EMIT_QUEUE_SIZE", 4096)
	traceWorkers := getenvInt("TRACE_EMIT_WORKERS", 4)
	if workMode == "cpu" || workMode == "busy" {
		workCPUOpsPerMs = calibrateCPUOpsPerMs()
	} else {
		workCPUOpsPerMs = 0
	}
	log.Printf("[%s] work_mode=%s calibrated_cpu_ops_per_ms=%.2f", serviceName, workMode, workCPUOpsPerMs)

	baseTransport := &http.Transport{
		MaxIdleConns:        1024,
		MaxIdleConnsPerHost: 256,
		IdleConnTimeout:     90 * time.Second,
	}
	downstreamClient = newCallClient(baseTransport, downstreamTimeout)
	traceClient = &http.Client{Timeout: 2 * time.Second, Transport: baseTransport.Clone()}
	if traceCollectorURL != "" && traceQueueSize > 0 {
		traceQueue = make(chan traceRecord, traceQueueSize)
		for i := 0; i < traceWorkers; i++ {
			go func() {
				for record := range traceQueue {
					postTrace(record)
				}
			}()
		}
	}

	port := os.Getenv("SERVICE_PORT")
	if port == "" {
		port = "8080"
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/healthz", healthHandler)
	processRegistered := false

	configJSON := os.Getenv("ENDPOINTS_CONFIG")
	if configJSON != "" {
		var config Config
		if err := json.Unmarshal([]byte(configJSON), &config); err != nil {
			log.Fatalf("failed to parse ENDPOINTS_CONFIG: %v", err)
		}
		for path, spec := range config.Endpoints {
			spec.Process = normalizeDist(spec.Process, spec.ProcessTimeMs)
			log.Printf("[%s] registering endpoint %s process_type=%s parallel=%d sequential=%d post=%d",
				serviceName, path, spec.Process.Type, len(spec.ParallelCalls), len(spec.SequentialCalls), len(spec.PostCalls))
			mux.HandleFunc(path, endpointHandler(spec))
			if path == "/process" {
				processRegistered = true
			}
		}
	}

	if !processRegistered {
		mux.HandleFunc("/process", processHandler)
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" || r.URL.Path == "" || strings.HasPrefix(r.URL.Path, "/health") {
			healthHandler(w, r)
			return
		}
		processHandler(w, r)
	})

	addr := ":" + port
	log.Printf("[%s] starting on %s default_process_time=%d work_mode=%s cpu_ops_per_ms=%.2f trace_collector=%q http_proxy=%q downstream_timeout_ms=%d trace_queue_size=%d trace_workers=%d",
		serviceName, addr, defaultProcessTime, workMode, workCPUOpsPerMs, traceCollectorURL, os.Getenv("HTTP_PROXY"), downstreamTimeout/time.Millisecond, traceQueueSize, traceWorkers)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}
