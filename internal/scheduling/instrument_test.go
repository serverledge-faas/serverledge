package scheduling

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/executor"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/instrument"
)

// stubExecutor serves invocations on the address of the fake containers. A
// request with the parameter "wait" sends on started, then blocks until gate
// is closed.
func stubExecutor(t *testing.T, started chan<- struct{}, gate <-chan struct{}) {
	t.Helper()
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", executor.DEFAULT_EXECUTOR_PORT))
	if err != nil {
		t.Skipf("executor port not available: %v", err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req executor.InvocationRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if _, ok := req.Params["wait"]; ok {
			started <- struct{}{}
			<-gate
		}
		_ = json.NewEncoder(w).Encode(executor.InvocationResult{Success: true, Result: "ok"})
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
}

// runScheduler runs the scheduler loop on p until the end of the test.
func runScheduler(t *testing.T, p Policy) {
	t.Helper()
	reqs := make(chan *scheduledRequest, 10)
	comps := make(chan *completionNotification, 10)
	requests, completions = reqs, comps
	quit, done := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		close(quit)
		<-done
	})
	go func() {
		defer close(done)
		for {
			select {
			case r := <-reqs:
				go p.OnArrival(r)
			case c := <-comps:
				handleCompletion(p, c)
			case <-quit:
				return
			}
		}
	}()
}

func submit(f *function.Function, params map[string]interface{}) (*function.ExecutionReport, error) {
	return SubmitRequest(&function.Request{
		Ctx:     context.WithValue(context.Background(), "ReqId", fmt.Sprintf("r%d", reqCounter.Add(1))),
		Fun:     f,
		Params:  params,
		Arrival: time.Now(),
	})
}

// checkOrder verifies that the timestamps of a request are in order.
func checkOrder(t *testing.T, name string, tm *instrument.RequestTiming) {
	t.Helper()
	steps := []int64{tm.Arrival}
	if tm.Enqueued != 0 {
		steps = append(steps, tm.Enqueued, tm.Dequeued)
	}
	steps = append(steps, tm.Acquired, tm.Ready, tm.ExecStart, tm.ExecEnd)
	for i := 1; i < len(steps); i++ {
		if steps[i] == 0 || steps[i] < steps[i-1] {
			t.Errorf("%s: timestamps out of order: %+v", name, *tm)
			return
		}
	}
}

// With instrumentation on, the execution report follows the request through
// the node, and the event log has one line per request.
func TestRequestTiming(t *testing.T) {
	started, gate := make(chan struct{}, 1), make(chan struct{})
	stubExecutor(t, started, gate)
	p := setupPolicy(t, 256, 4)
	path := filepath.Join(t.TempDir(), "events.jsonl")
	if err := instrument.Enable(path, instrument.Options{Locks: true}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instrument.Disable() })
	runScheduler(t, p)
	f := testFunction("f", 128)
	g := testFunction("g", 256)

	// cold start
	r1, err := submit(f, nil)
	if err != nil {
		t.Fatal(err)
	}
	tm := r1.Timing
	if tm == nil {
		t.Fatal("no timing in the report")
	}
	checkOrder(t, "cold", tm)
	if r1.IsWarmStart || tm.Creation == nil || tm.Container == "" || tm.Evicted != 0 || tm.Enqueued != 0 {
		t.Errorf("cold start: warm=%v timing %+v", r1.IsWarmStart, *tm)
	}

	// warm start, on the same container
	r2, err := submit(f, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkOrder(t, "warm", r2.Timing)
	if !r2.IsWarmStart || r2.Timing.Creation != nil || r2.Timing.Container != tm.Container ||
		r2.Timing.Acquired != r2.Timing.Ready {
		t.Errorf("warm start: warm=%v timing %+v", r2.IsWarmStart, *r2.Timing)
	}

	// g needs all the memory: the idle container of f is evicted
	r3, err := submit(g, nil)
	if err != nil {
		t.Fatal(err)
	}
	if r3.Timing.Evicted != 1 {
		t.Errorf("evicted %d, want 1", r3.Timing.Evicted)
	}

	// while a request of g runs, the next one waits in the queue
	first := make(chan *function.ExecutionReport)
	go func() {
		r, err := submit(g, map[string]interface{}{"wait": true})
		if err != nil {
			t.Error(err)
		}
		first <- r
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the first request did not start")
	}
	second := make(chan *function.ExecutionReport)
	go func() {
		r, err := submit(g, nil)
		if err != nil {
			t.Error(err)
		}
		second <- r
	}()
	deadline := time.Now().Add(5 * time.Second)
	for queueLen(p) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the second request was not queued")
		}
		time.Sleep(time.Millisecond)
	}
	close(gate)
	<-first
	r5 := <-second
	checkOrder(t, "queued", r5.Timing)
	if r5.Timing.Enqueued == 0 || !r5.IsWarmStart {
		t.Errorf("queued: warm=%v timing %+v", r5.IsWarmStart, *r5.Timing)
	}

	if err := instrument.Disable(); err != nil {
		t.Fatal(err)
	}
	lines, err := instrument.ReadLog(path)
	if err != nil {
		t.Fatal(err)
	}
	var done []map[string]any
	locks := map[string]bool{}
	for _, l := range lines {
		switch l["t"] {
		case "request":
			done = append(done, l)
		case "lock":
			locks[l["lock"].(string)+"/"+l["site"].(string)] = true
		}
	}
	if len(done) != 5 {
		t.Fatalf("%d request events, want 5", len(done))
	}
	for _, d := range done {
		if d["outcome"] != "executed" || d["timing"] == nil {
			t.Errorf("request event %v", d)
		}
	}
	for _, want := range []string{"policy/arrival", "policy/completion", "resources/acquire_warm",
		"resources/release", "resources/reserve", "resources/created"} {
		if !locks[want] {
			t.Errorf("no lock event for %s: %v", want, locks)
		}
	}
}

// Without instrumentation, reports have no timing.
func TestNoRequestTimingWhenOff(t *testing.T) {
	stubExecutor(t, nil, nil)
	p := setupPolicy(t, 256, 0)
	runScheduler(t, p)
	r, err := submit(testFunction("f", 128), nil)
	if err != nil {
		t.Fatal(err)
	}
	if r.Timing != nil {
		t.Errorf("timing %+v with instrumentation off", *r.Timing)
	}
	b, _ := json.Marshal(r)
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	if _, ok := m["Timing"]; ok {
		t.Error("the report has a Timing field with instrumentation off")
	}
}

// A dropped request is logged as such.
func TestDroppedRequestEvent(t *testing.T) {
	p := setupPolicy(t, 64, 0)
	path := filepath.Join(t.TempDir(), "events.jsonl")
	if err := instrument.Enable(path, instrument.Options{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instrument.Disable() })
	runScheduler(t, p)
	if _, err := submit(testFunction("big", 128), nil); err == nil {
		t.Fatal("the request should be dropped")
	}
	_ = instrument.Disable()
	lines, _ := instrument.ReadLog(path)
	for _, l := range lines {
		if l["t"] == "request" {
			if l["outcome"] != "dropped" || l["fn"] != "big" {
				t.Errorf("request event %v", l)
			}
			return
		}
	}
	t.Error("no request event")
}
