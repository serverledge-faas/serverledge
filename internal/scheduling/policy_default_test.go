package scheduling

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/container/fakefactory"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/spf13/viper"
)

// setupPolicy resets the node with a fake container factory and returns a
// DefaultLocalPolicy with the given queue capacity.
// The fake factory is installed once: background destroys of a previous run
// may still be using it.
var (
	installFakeFactory sync.Once
	fakeFactory        *fakefactory.Factory
)

func setupPolicy(t *testing.T, memoryMB int, queueCapacity int) *DefaultLocalPolicy {
	t.Helper()
	installFakeFactory.Do(func() {
		fakeFactory = fakefactory.New()
		container.SetFactory(fakeFactory)
	})
	viper.Set(config.POOL_MEMORY_MB, memoryMB)
	viper.Set(config.POOL_CPUS, 1000.0)
	viper.Set(config.SCHEDULER_QUEUE_CAPACITY, queueCapacity)
	t.Cleanup(func() {
		viper.Set(config.POOL_MEMORY_MB, nil)
		viper.Set(config.POOL_CPUS, nil)
		viper.Set(config.SCHEDULER_QUEUE_CAPACITY, nil)
	})
	node.LocalResources = node.Resources{} // Init does not reset the counters
	node.LocalResources.Init()
	node.LocalNode.Arch = runtime.GOARCH

	p := &DefaultLocalPolicy{}
	p.Init()
	return p
}

func testFunction(name string, memoryMB int64) *function.Function {
	return &function.Function{
		Name:           name,
		Runtime:        container.CUSTOM_RUNTIME,
		CustomImage:    "fake",
		MemoryMB:       memoryMB,
		MaxConcurrency: 1,
		SupportedArchs: []string{runtime.GOARCH},
	}
}

var reqCounter atomic.Int64

func newTestRequest(f *function.Function) *scheduledRequest {
	id := fmt.Sprintf("r%d", reqCounter.Add(1))
	return &scheduledRequest{
		Request: &function.Request{
			Ctx:     context.WithValue(context.Background(), "ReqId", id),
			Fun:     f,
			Arrival: time.Now(),
		},
		ExecutionReport: &function.ExecutionReport{},
		decisionChannel: make(chan schedDecision, 1),
	}
}

// queueLen returns the current length of the policy queue.
func queueLen(p *DefaultLocalPolicy) int {
	p.Lock()
	defer p.Unlock()
	return p.queue.len()
}

// stressResult summarizes a stress run.
type stressResult struct {
	executed, dropped int64
	bypasses          int64 // arrivals served while older requests were queued
	stuck             int   // requests left in the queue on an idle node
}

// runStress drives the policy like the scheduler does: arrivals call OnArrival
// (here sequentially, so their order is well defined) and a single goroutine
// handles completions, as the scheduler loop does. Each executed request
// holds its container for a random service time.
func runStress(t *testing.T, p *DefaultLocalPolicy, funcs []*function.Function, n int, seed int64) stressResult {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	completionsCh := make(chan *completionNotification, n)
	loopDone := make(chan struct{})
	go func() { // the scheduler loop
		for c := range completionsCh {
			handleCompletion(p, c)
		}
		close(loopDone)
	}()

	var res stressResult
	var inFlight sync.WaitGroup
	quit := make(chan struct{})

	execute := func(r *scheduledRequest, service time.Duration) {
		defer inFlight.Done()
		select {
		case d := <-r.decisionChannel:
			if d.action == DROP {
				atomic.AddInt64(&res.dropped, 1)
				return
			}
			atomic.AddInt64(&res.executed, 1)
			time.Sleep(service)
			completionsCh <- &completionNotification{fun: r.Fun, cont: d.cont}
		case <-quit:
		}
	}

	for i := 0; i < n; i++ {
		f := funcs[rng.Intn(len(funcs))]
		r := newTestRequest(f)
		p.OnArrival(r)
		// An arrival served immediately while older requests of the same
		// (single) function are queued has bypassed the queue.
		if len(funcs) == 1 && len(r.decisionChannel) == 1 && queueLen(p) > 0 {
			d := <-r.decisionChannel
			if d.action == EXEC_LOCAL {
				res.bypasses++
			}
			r.decisionChannel <- d
		}
		inFlight.Add(1)
		go execute(r, time.Duration(rng.Intn(500))*time.Microsecond)
		time.Sleep(time.Duration(rng.Intn(100)) * time.Microsecond)
	}

	// Wait until the node is quiescent: no completion for a while.
	allDone := make(chan struct{})
	go func() { inFlight.Wait(); close(allDone) }()
	select {
	case <-allDone:
	case <-time.After(2 * time.Second):
		// Some requests never got a decision. The node is idle (all
		// executions are long over), so they are stuck in the queue.
		res.stuck = queueLen(p)
		close(quit)
		<-allDone
	}
	close(completionsCh)
	<-loopDone
	return res
}

// S4: with a single function, an arrival must never be served while older
// requests are waiting in the queue, and no request may be left in the queue
// when the node is idle (lost wakeup).
func TestNoQueueBypassSingleFunction(t *testing.T) {
	if testing.Short() {
		t.Skip("stress test")
	}
	var bypasses int64
	stuck := 0
	for round := 0; round < 10; round++ {
		p := setupPolicy(t, 512, 1000)
		f := testFunction("f", 128)
		res := runStress(t, p, []*function.Function{f}, 2000, int64(round))
		bypasses += res.bypasses
		stuck += res.stuck
		if res.executed+res.dropped+int64(res.stuck) != 2000 {
			t.Fatalf("round %d: executed %d + dropped %d + stuck %d != 2000", round, res.executed, res.dropped, res.stuck)
		}
	}
	if bypasses > 0 {
		t.Errorf("%d arrivals bypassed a non-empty queue", bypasses)
	}
	if stuck > 0 {
		t.Errorf("%d requests left in the queue on an idle node (lost wakeup)", stuck)
	}
}

// S4: as above with several functions sharing memory, so arrivals and queued
// requests also trigger evictions and cold starts.
func TestNoLostWakeupWithEvictions(t *testing.T) {
	if testing.Short() {
		t.Skip("stress test")
	}
	stuck := 0
	for round := 0; round < 10; round++ {
		p := setupPolicy(t, 512, 1000)
		funcs := []*function.Function{testFunction("a", 128), testFunction("b", 128), testFunction("c", 256)}
		res := runStress(t, p, funcs, 2000, int64(100+round))
		stuck += res.stuck
		if node.LocalResources.UsedMemory() != 0 {
			t.Fatalf("round %d: %d MB still busy on an idle node", round, node.LocalResources.UsedMemory())
		}
		if err := node.CheckInvariants(); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}
	if stuck > 0 {
		t.Errorf("%d requests left in the queue on an idle node (lost wakeup)", stuck)
	}
}

// S4, deterministic: while the scheduler is handling a completion (release +
// OnCompletion), an arrival cannot take the released container; the queued
// request gets it.
func TestArrivalWaitsForCompletionHandling(t *testing.T) {
	p := setupPolicy(t, 128, 10)
	f := testFunction("f", 128)

	running := newTestRequest(f)
	p.OnArrival(running)
	d := <-running.decisionChannel
	if d.action != EXEC_LOCAL {
		t.Fatalf("first request not executed: %v", d.action)
	}

	queued := newTestRequest(f)
	p.OnArrival(queued)
	if queueLen(p) != 1 {
		t.Fatalf("second request not queued")
	}

	// The scheduler loop is in the middle of handleCompletion.
	p.Lock()
	node.HandleCompletion(d.cont, f)
	late := newTestRequest(f)
	arrived := make(chan struct{})
	go func() { p.OnArrival(late); close(arrived) }()
	time.Sleep(20 * time.Millisecond)
	if len(late.decisionChannel) != 0 {
		t.Fatalf("the late arrival was served before the completion was handled")
	}
	p.OnCompletion(f, nil)
	p.Unlock()
	<-arrived

	select {
	case dq := <-queued.decisionChannel:
		if dq.action != EXEC_LOCAL || dq.cont != d.cont {
			t.Errorf("queued request: action %v on %v, want the released container", dq.action, dq.cont)
		}
	default:
		t.Errorf("queued request not served")
	}
	if len(late.decisionChannel) != 0 || queueLen(p) != 1 {
		t.Errorf("late arrival should be queued (queue length %d)", queueLen(p))
	}
}

// S7: when a cold start from the queue fails, its resources are released and
// offered to the next queued request.
func TestFailedQueuedColdStartServesNextRequest(t *testing.T) {
	p := setupPolicy(t, 128, 10)
	f := testFunction("f", 128)
	g := testFunction("g", 128)

	running := newTestRequest(f)
	p.OnArrival(running)
	d := <-running.decisionChannel
	q1, q2 := newTestRequest(g), newTestRequest(g)
	p.OnArrival(q1)
	p.OnArrival(q2)
	if queueLen(p) != 2 {
		t.Fatalf("queue length %d, want 2", queueLen(p))
	}

	fakeFactory.FailNextCreates = 1 // the cold start for q1 fails
	handleCompletion(p, &completionNotification{fun: f, cont: d.cont})

	wait := func(r *scheduledRequest) schedDecision {
		select {
		case d := <-r.decisionChannel:
			return d
		case <-time.After(time.Second):
			t.Fatalf("no decision for %s", r)
			return schedDecision{}
		}
	}
	if d1 := wait(q1); d1.action != DROP {
		t.Errorf("q1: action %v, want DROP", d1.action)
	}
	if d2 := wait(q2); d2.action != EXEC_LOCAL {
		t.Errorf("q2: action %v, want EXEC_LOCAL", d2.action)
	}
	if err := node.CheckInvariants(); err != nil {
		t.Error(err)
	}
}
