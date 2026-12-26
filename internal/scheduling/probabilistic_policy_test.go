package scheduling

import (
	"math"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/registration"
)

// setupProbabilistic is setupPolicy for the probabilistic policy.
func setupProbabilistic(t *testing.T, memoryMB, queueCapacity int) *ProbabilisticPolicy {
	t.Helper()
	setupPolicy(t, memoryMB, queueCapacity)
	p := &ProbabilisticPolicy{}
	p.Init()
	t.Cleanup(func() {
		currentShares.Store(nil)
		EnableObservations(0)
	})
	return p
}

func offloadable(f *function.Function) *scheduledRequest {
	r := newTestRequest(f)
	r.CanDoOffloading = true
	return r
}

func setShares(t *testing.T, ttl float64, shares ...Shares) {
	t.Helper()
	if err := SetShares(SharesUpdate{Shares: shares, TTL: ttl}); err != nil {
		t.Fatal(err)
	}
}

// decide passes r to the policy and returns the decision, if there is one yet
// (a request in the queue has none).
func decide(p Policy, r *scheduledRequest) (action, bool) {
	p.OnArrival(r)
	select {
	case d := <-r.decisionChannel:
		return d.action, true
	default:
		return 0, false
	}
}

func TestSharesAreRespected(t *testing.T) {
	setupProbabilistic(t, 512, 0)
	setShares(t, 0, Shares{"a", nil, 0.7, 0.3}, Shares{"b", nil, 0.5, 0.2}, Shares{"none", nil, 0, 1}, Shares{"all", nil, 1, 0},
		Shares{"thirds", nil, 1. / 3, 2. / 3})
	const n = 100_000
	for name, want := range map[string][3]float64{ // dropped, local, offloaded
		"a": {0, 0.7, 0.3}, "b": {0.3, 0.5, 0.2}, "none": {0, 0, 1}, "all": {0, 1, 0}, "thirds": {0, 1. / 3, 2. / 3},
		"unknown": {0, 1, 0},
	} {
		var got [3]float64
		for i := 0; i < n; i++ {
			got[chooseAction(name, 0)] += 1. / n
		}
		for a := range got {
			sd := math.Sqrt(want[a] * (1 - want[a]) / n)
			if math.Abs(got[a]-want[a]) > 5*sd+1e-9 {
				t.Errorf("%s: %v, want %v", name, got, want)
				break
			}
		}
	}
}

func TestInvalidSharesChangeNothing(t *testing.T) {
	setupProbabilistic(t, 512, 0)
	setShares(t, 60, Shares{"f", nil, 0.25, 0.75})
	for name, u := range map[string]SharesUpdate{
		"negative":    {Shares: []Shares{{"f", nil, -0.1, 1}}},
		"more than 1": {Shares: []Shares{{"f", nil, 0.6, 0.6}}},
		"NaN":         {Shares: []Shares{{"f", nil, math.NaN(), 0}}},
		"no function": {Shares: []Shares{{"", nil, 1, 0}}},
		"twice":       {Shares: []Shares{{"f", nil, 1, 0}, {"f", nil, 0, 1}}},
		"one of two":  {Shares: []Shares{{"g", nil, 1, 0}, {"h", nil, 2, 0}}},
		"ttl":         {TTL: -1},
		"NaN ttl":     {TTL: math.NaN()},
		"endless ttl": {TTL: math.Inf(1)},
	} {
		if SetShares(u) == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	u := GetShares()
	if len(u.Shares) != 1 || u.Shares[0] != (Shares{"f", nil, 0.25, 0.75}) || u.TTL <= 0 || u.TTL > 60 {
		t.Errorf("shares are now %+v", u)
	}
}

// A class uses its own shares, or else those of the function without a class,
// or else its requests stay on the node.
func TestSharesByClass(t *testing.T) {
	p := setupProbabilistic(t, 1024, 0)
	startCloud(t, container.X86)
	zero, two := int64(0), int64(2)
	setShares(t, 0, Shares{"f", nil, 0, 1}, Shares{"f", &two, 0, 0}, Shares{"g", &zero, 0, 1})
	for _, c := range []struct {
		function string
		class    int64
		want     action
	}{{"f", 0, EXEC_REMOTE}, {"f", 1, EXEC_REMOTE}, {"f", 2, DROP}, {"g", 0, EXEC_REMOTE}, {"g", 1, EXEC_LOCAL}} {
		f := testFunction(c.function, 128)
		f.SupportedArchs = []string{container.X86, container.ARM}
		r := offloadable(f)
		r.Class = c.class
		if a, ok := decide(p, r); !ok || a != c.want {
			t.Errorf("%s, class %d: action %v, want %v", c.function, c.class, a, c.want)
		}
	}
	if n := len(GetShares().Shares); n != 3 {
		t.Errorf("%d shares returned, want 3", n)
	}
	other := int64(2)
	if SetShares(SharesUpdate{Shares: []Shares{{"f", &two, 1, 0}, {"f", &other, 0, 1}}}) == nil {
		t.Error("two entries for the same class accepted")
	}
}

func TestSharesNeedThePolicy(t *testing.T) {
	setupPolicy(t, 512, 0)
	if SharesEnabled() || SetShares(SharesUpdate{}) == nil {
		t.Error("shares accepted by the default policy")
	}
	if _, ok := GetObservations(0); ok {
		t.Error("observations recorded with the default policy")
	}
}

// Expired shares, and those left out of an update, no longer count.
func TestSharesExpireAndAreReplaced(t *testing.T) {
	setupProbabilistic(t, 512, 0)
	setShares(t, 0.05, Shares{"f", nil, 0, 1})
	if chooseAction("f", 0) != EXEC_REMOTE {
		t.Fatal("not offloaded")
	}
	time.Sleep(60 * time.Millisecond)
	if chooseAction("f", 0) != EXEC_LOCAL || len(GetShares().Shares) != 0 {
		t.Error("the shares have not expired")
	}
	setShares(t, 0, Shares{"f", nil, 0, 1})
	setShares(t, 0, Shares{"g", nil, 0, 1})
	if chooseAction("f", 0) != EXEC_LOCAL || chooseAction("g", 0) != EXEC_REMOTE {
		t.Error("the update did not replace the shares")
	}
}

// What stays on the node: a container, then the queue, then the cloud.
func TestOverflowIsOffloaded(t *testing.T) {
	p := setupProbabilistic(t, 256, 1)
	startCloud(t, container.X86)
	f := testFunction("f", 256)
	f.SupportedArchs = []string{container.X86, container.ARM}
	if a, ok := decide(p, offloadable(f)); !ok || a != EXEC_LOCAL {
		t.Fatalf("first request: %v %v", a, ok)
	}
	if a, ok := decide(p, offloadable(f)); ok {
		t.Fatalf("second request: action %v, want queued", a)
	}
	if a, ok := decide(p, offloadable(f)); !ok || a != EXEC_REMOTE {
		t.Errorf("queue full: %v %v, want offloaded", a, ok)
	}
	if a, ok := decide(p, newTestRequest(f)); !ok || a != DROP {
		t.Errorf("queue full, not offloadable: %v %v, want dropped", a, ok)
	}
	registration.SetRemoteOffloadingTarget(nil)
	if a, ok := decide(p, offloadable(f)); !ok || a != DROP {
		t.Errorf("queue full, no cloud: %v %v, want dropped", a, ok)
	}
}

// A request sent to the cloud that cannot go there stays on the node, and one
// that this node cannot run goes to the cloud.
func TestWhereARequestCanGo(t *testing.T) {
	p := setupProbabilistic(t, 1024, 0)
	setShares(t, 0, Shares{"f", nil, 0, 1}, Shares{"dropped", nil, 0, 0})
	local := testFunction("f", 128)
	if a, _ := decide(p, offloadable(local)); a != EXEC_LOCAL {
		t.Errorf("no cloud: action %v", a)
	}
	other := container.ARM
	if local.SupportsArch(other) {
		other = container.X86
	}
	startCloud(t, other)
	if a, _ := decide(p, offloadable(local)); a != EXEC_LOCAL {
		t.Errorf("the cloud has another architecture: action %v", a)
	}
	foreign := testFunction("unknown", 128)
	foreign.SupportedArchs = []string{other}
	if a, _ := decide(p, offloadable(foreign)); a != EXEC_REMOTE {
		t.Errorf("this node has another architecture: action %v", a)
	}
	both := testFunction("f", 128)
	both.SupportedArchs = []string{container.X86, container.ARM}
	if a, _ := decide(p, offloadable(both)); a != EXEC_REMOTE {
		t.Errorf("offloaded: action %v", a)
	}
	if a, _ := decide(p, newTestRequest(both)); a != EXEC_LOCAL {
		t.Errorf("not offloadable: action %v", a)
	}
	if a, _ := decide(p, offloadable(testFunction("dropped", 128))); a != DROP {
		t.Errorf("no share: action %v, want dropped", a)
	}
}

// Requests, updates of the shares and reads of the observations at the same
// time (for the race detector); every request ends, and is observed once.
func TestProbabilisticUnderLoad(t *testing.T) {
	stubExecutor(t, nil, nil)
	p := setupProbabilistic(t, 512, 4)
	cloud := startCloud(t, container.X86)
	runScheduler(t, p)
	funcs := []*function.Function{testFunction("f", 128), testFunction("g", 256)}
	for _, f := range funcs {
		f.SupportedArchs = []string{container.X86, container.ARM}
	}

	stop, background := make(chan struct{}), sync.WaitGroup{}
	var arrivals, completions int
	var next uint64
	read := func() {
		o, _ := GetObservations(next)
		if o.Since != next {
			t.Errorf("events from %d to %d lost", next, o.Since)
		}
		next = o.Next
		arrivals += len(o.Arrivals)
		completions += len(o.Completions)
	}
	background.Add(1)
	go func() {
		defer background.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
				x := float64(i%11) / 10
				_ = SetShares(SharesUpdate{Shares: []Shares{{"f", nil, x, 1 - x}, {"g", nil, 1 - x, x}}})
				read()
				time.Sleep(time.Millisecond)
			}
		}
	}()

	const n = 600
	var requests sync.WaitGroup
	for i := 0; i < n; i++ {
		requests.Add(1)
		go func(i int) {
			defer requests.Done()
			r := offloadable(funcs[i%2])
			report, err := SubmitRequest(r.Request)
			if err != nil {
				t.Errorf("request failed: %v", err)
			} else if report.Timing != nil {
				t.Error("timing in the report, without instrumentation")
			}
		}(i)
		time.Sleep(200 * time.Microsecond)
	}
	requests.Wait()
	close(stop)
	background.Wait()
	read()
	if arrivals != n || completions != n {
		t.Errorf("%d arrivals and %d completions observed, want %d", arrivals, completions, n)
	}
	if s := cloud.served.Load(); s == 0 || s == n {
		t.Errorf("%d requests of %d offloaded", s, n)
	}
}

func TestObservations(t *testing.T) {
	started, gate := make(chan struct{}, 1), make(chan struct{})
	stubExecutor(t, started, gate)
	p := setupProbabilistic(t, 256, 1)
	cloud := startCloud(t, container.X86)
	runScheduler(t, p)
	f := testFunction("f", 256)
	f.SupportedArchs = []string{container.X86, container.ARM}

	submitAs := func(class int64, params map[string]interface{}) error {
		r := offloadable(f).Request
		r.Class, r.Params = class, params
		_, err := SubmitRequest(r)
		return err
	}
	first := make(chan error, 1)
	go func() { first <- submitAs(1, map[string]interface{}{"wait": true}) }() // cold start
	<-started
	queued := make(chan error, 1)
	go func() { queued <- submitAs(2, nil) }()
	for queueLen(&p.DefaultLocalPolicy) == 0 {
		time.Sleep(time.Millisecond)
	}
	if err := submitAs(3, nil); err != nil { // to the cloud
		t.Fatal(err)
	}
	cloud.status.Store(http.StatusTooManyRequests)
	if err := submitAs(4, nil); err == nil {
		t.Fatal("refused by the cloud, but no error")
	}
	close(gate)
	if err1, err2 := <-first, <-queued; err1 != nil || err2 != nil {
		t.Fatal(err1, err2)
	}

	o, ok := GetObservations(0)
	if !ok || len(o.Arrivals) != 4 || len(o.Completions) != 4 || o.Next != 8 || o.Epoch == 0 {
		t.Fatalf("observations: %+v", o)
	}
	by := map[int64]ObservedCompletion{}
	for _, c := range o.Completions {
		by[c.Class] = c
	}
	inOrder := func(c ObservedCompletion) bool {
		return 0 < c.Arrival && c.Arrival <= c.Acquired && c.Acquired <= c.Ready && c.Ready <= c.ExecStart &&
			c.ExecStart < c.ExecEnd && c.ExecEnd <= o.Now
	}
	if c := by[1]; c.Outcome != "executed" || c.Warm || !inOrder(c) || c.Ready == c.Acquired {
		t.Errorf("cold start: %+v", c)
	}
	if c := by[2]; c.Outcome != "executed" || !c.Warm || !inOrder(c) || c.Acquired < by[1].ExecEnd {
		t.Errorf("from the queue: %+v", c)
	}
	if c := by[3]; c.Outcome != "offloaded" || c.Failed || c.Duration != 0.2 || c.InitTime != 0.1 || c.ExecEnd != 0 {
		t.Errorf("offloaded: %+v", c)
	}
	if c := by[4]; c.Outcome != "offloaded" || !c.Failed {
		t.Errorf("refused by the cloud: %+v", c)
	}
}

// Old events are overwritten, and the reader can tell.
func TestObservationsWrapAround(t *testing.T) {
	EnableObservations(10)
	t.Cleanup(func() { EnableObservations(0) })
	f := testFunction("f", 128)
	for i := 0; i < 25; i++ {
		r := newTestRequest(f)
		r.Class = int64(i)
		observeArrival(r)
	}
	for _, c := range []struct{ since, from uint64 }{{0, 15}, {14, 15}, {15, 15}, {20, 20}, {25, 25}, {99, 25}} {
		o, _ := GetObservations(c.since)
		if o.Since != c.from || o.Next != 25 || len(o.Arrivals) != int(25-c.from) {
			t.Errorf("since %d: from %d to %d, %d events", c.since, o.Since, o.Next, len(o.Arrivals))
			continue
		}
		for i, a := range o.Arrivals {
			if a.Class != int64(c.from)+int64(i) {
				t.Errorf("since %d: event %d is the arrival %d", c.since, i, a.Class)
			}
		}
	}
}
