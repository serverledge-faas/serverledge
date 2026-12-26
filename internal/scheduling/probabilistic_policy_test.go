package scheduling

import (
	"math"
	"net"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/registration"
	"github.com/spf13/viper"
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

// chosen draws once for a function, without a class.
func chosen(function string) choice {
	o := oddsFor(function, 0)
	return o.draw()
}

func TestSharesAreRespected(t *testing.T) {
	setupProbabilistic(t, 512, 0)
	setShares(t, 0, Shares{"a", nil, 0.7, 0.3, 0}, Shares{"b", nil, 0.5, 0.2, 0}, Shares{"none", nil, 0, 1, 0},
		Shares{"all", nil, 1, 0, 0}, Shares{"thirds", nil, 1. / 3, 1. / 3, 1. / 3}, Shares{"edge", nil, 0, 0, 1},
		Shares{"four", nil, 0.1, 0.2, 0.3})
	const n = 100_000
	for name, want := range map[string][4]float64{ // dropped, local, cloud, edge
		"a": {0, 0.7, 0.3, 0}, "b": {0.3, 0.5, 0.2, 0}, "none": {0, 0, 1, 0}, "all": {0, 1, 0, 0},
		"thirds": {0, 1. / 3, 1. / 3, 1. / 3}, "edge": {0, 0, 0, 1}, "four": {0.4, 0.1, 0.2, 0.3}, "unknown": {0, 1, 0, 0},
	} {
		var got [4]float64
		for i := 0; i < n; i++ {
			o := oddsFor(name, 0)
			got[o.draw()] += 1. / n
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
	setShares(t, 60, Shares{"f", nil, 0.25, 0.75, 0})
	for name, u := range map[string]SharesUpdate{
		"negative":    {Shares: []Shares{{"f", nil, -0.1, 1, 0}}},
		"more than 1": {Shares: []Shares{{"f", nil, 0.6, 0.6, 0}}},
		"with edge":   {Shares: []Shares{{"f", nil, 0.5, 0.3, 0.3}}},
		"edge < 0":    {Shares: []Shares{{"f", nil, 0.5, 0.3, -0.1}}},
		"NaN":         {Shares: []Shares{{"f", nil, math.NaN(), 0, 0}}},
		"no function": {Shares: []Shares{{"", nil, 1, 0, 0}}},
		"twice":       {Shares: []Shares{{"f", nil, 1, 0, 0}, {"f", nil, 0, 1, 0}}},
		"one of two":  {Shares: []Shares{{"g", nil, 1, 0, 0}, {"h", nil, 2, 0, 0}}},
		"ttl":         {TTL: -0.5},
		"ttl -2":      {TTL: -2},
		"NaN ttl":     {TTL: math.NaN()},
		"endless ttl": {TTL: math.Inf(1)},
	} {
		if SetShares(u) == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	u := GetShares()
	if len(u.Shares) != 1 || u.Shares[0] != (Shares{"f", nil, 0.25, 0.75, 0}) || u.TTL <= 0 || u.TTL > 60 {
		t.Errorf("shares are now %+v", u)
	}
}

// A class uses its own shares, or else those of the function without a class,
// or else its requests stay on the node.
func TestSharesByClass(t *testing.T) {
	p := setupProbabilistic(t, 1024, 0)
	startCloud(t, container.X86)
	zero, two := int64(0), int64(2)
	setShares(t, 0, Shares{"f", nil, 0, 1, 0}, Shares{"f", &two, 0, 0, 0}, Shares{"g", &zero, 0, 1, 0})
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
	if SetShares(SharesUpdate{Shares: []Shares{{"f", &two, 1, 0, 0}, {"f", &other, 0, 1, 0}}}) == nil {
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
	setShares(t, 0.05, Shares{"f", nil, 0, 1, 0})
	if chosen("f") != chooseCloud {
		t.Fatal("not offloaded")
	}
	time.Sleep(60 * time.Millisecond)
	if chosen("f") != chooseLocal || len(GetShares().Shares) != 0 {
		t.Error("the shares have not expired")
	}
	setShares(t, 0, Shares{"f", nil, 0, 1, 0})
	setShares(t, 0, Shares{"g", nil, 0, 1, 0})
	if chosen("f") != chooseLocal || chosen("g") != chooseCloud {
		t.Error("the update did not replace the shares")
	}
}

func TestSharesThatDoNotExpire(t *testing.T) {
	setupProbabilistic(t, 512, 0)
	if u := GetShares(); u.TTL != 0 {
		t.Errorf("ttl %v before any update", u.TTL)
	}
	setShares(t, NoExpiration, Shares{"f", nil, 0, 1, 0})
	if u := GetShares(); chosen("f") != chooseCloud || u.TTL != NoExpiration || len(u.Shares) != 1 {
		t.Errorf("shares %+v", u)
	}
	setShares(t, 0.02, Shares{"f", nil, 0, 1, 0})
	time.Sleep(30 * time.Millisecond)
	if chosen("f") != chooseLocal {
		t.Error("the next update does not expire either")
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

// With the fallback "drop", the cloud gets its share only.
func TestOverflowIsDropped(t *testing.T) {
	viper.Set(config.SCHEDULING_PROBABILISTIC_FALLBACK, "drop")
	t.Cleanup(func() { viper.Set(config.SCHEDULING_PROBABILISTIC_FALLBACK, nil) })
	p := setupProbabilistic(t, 256, 1)
	startCloud(t, container.X86)
	setShares(t, 0, Shares{"f", nil, 1, 0, 0}, Shares{"g", nil, 0, 1, 0})
	f, g := testFunction("f", 256), testFunction("g", 256)
	g.SupportedArchs = []string{container.X86, container.ARM}
	f.SupportedArchs = g.SupportedArchs
	if a, ok := decide(p, offloadable(f)); !ok || a != EXEC_LOCAL {
		t.Fatalf("first request: %v %v", a, ok)
	}
	if a, ok := decide(p, offloadable(f)); ok {
		t.Fatalf("second request: action %v, want queued", a)
	}
	if a, ok := decide(p, offloadable(f)); !ok || a != DROP {
		t.Errorf("queue full: %v %v, want dropped", a, ok)
	}
	if a, ok := decide(p, offloadable(g)); !ok || a != EXEC_REMOTE {
		t.Errorf("share of the cloud: %v %v, want offloaded", a, ok)
	}
	if p.setFallback("clod") == nil || p.fallback != fallbackDrop {
		t.Error("an invalid fallback was accepted")
	}
}

// What each fallback does when the only action with a share is not possible.
func TestFallbacks(t *testing.T) {
	cloud := startCloud(t, container.X86)
	target := registration.GetRemoteOffloadingTarget()
	t.Cleanup(func() { viper.Set(config.SCHEDULING_PROBABILISTIC_FALLBACK, nil) })
	local, toCloud, edge := Shares{"f", nil, 1, 0, 0}, Shares{"f", nil, 0, 1, 0}, Shares{"f", nil, 0, 0, 1}
	const here, there, no = "executed", "cloud", "dropped"
	for _, c := range []struct {
		name                        string
		shares                      Shares
		full, offloadable, hasCloud bool
		cloud, drop, redraw         string // with each fallback
	}{
		{"local, node full", local, true, true, true, there, no, there},
		{"local, node full, no cloud", local, true, true, false, no, no, no},
		{"local, node full, not offloadable", local, true, false, true, no, no, no},
		{"cloud, there is none", toCloud, false, true, false, no, no, no},
		{"cloud, not offloadable", toCloud, false, false, true, here, here, no},
		{"cloud, not offloadable, node full", toCloud, true, false, true, no, no, no},
		{"edge, no peers", edge, false, true, true, there, no, no},
		{"edge, no peers, node full", edge, true, true, true, there, no, no},
		{"edge, no peers, no cloud", edge, false, true, false, no, no, no},
		{"edge, not offloadable", edge, false, false, true, here, here, no},
	} {
		for fallback, want := range map[string]string{"cloud": c.cloud, "drop": c.drop, "redraw": c.redraw} {
			viper.Set(config.SCHEDULING_PROBABILISTIC_FALLBACK, fallback)
			memory := 256
			if c.full {
				memory = 128
			}
			p := setupProbabilistic(t, memory, 0)
			registration.SetRemoteOffloadingTarget(nil)
			if c.hasCloud {
				registration.SetRemoteOffloadingTarget(target)
			}
			addPeers(t, cloud, nil, nil)
			setShares(t, 0, c.shares)
			f := testFunction("f", 256)
			f.SupportedArchs = []string{container.X86, container.ARM}
			r := newTestRequest(f)
			r.CanDoOffloading = c.offloadable
			a, ok := decide(p, r)
			got := map[action]string{DROP: no, EXEC_LOCAL: here, EXEC_REMOTE: r.target}[a]
			if !ok || got != want {
				t.Errorf("%s, fallback %s: %s, want %s", c.name, fallback, got, want)
			}
		}
	}
}

// With the fallback "redraw", what is not possible leaves its share to the
// others, in proportion.
func TestRedraw(t *testing.T) {
	viper.Set(config.SCHEDULING_PROBABILISTIC_FALLBACK, "redraw")
	t.Cleanup(func() { viper.Set(config.SCHEDULING_PROBABILISTIC_FALLBACK, nil) })
	cloud := startCloud(t, container.X86)
	target := registration.GetRemoteOffloadingTarget()
	peers := map[string]int64{"a": 1000}
	const n = 5000
	for _, c := range []struct {
		name, function                        string
		full, offloadable, hasCloud, hasPeers bool
		want                                  [4]float64 // dropped, local, cloud, edge
	}{
		{"all possible", "f", false, true, true, true, [4]float64{0.1, 0.5, 0.1, 0.3}},
		{"node full", "f", true, true, true, true, [4]float64{0.2, 0, 0.2, 0.6}},
		{"no peers", "f", false, true, true, false, [4]float64{1. / 7, 5. / 7, 1. / 7, 0}},
		{"node full, no peers", "f", true, true, true, false, [4]float64{0.5, 0, 0.5, 0}},
		{"no cloud", "f", false, true, false, true, [4]float64{1. / 9, 5. / 9, 0, 3. / 9}},
		{"from a peer", "f", false, false, true, true, [4]float64{1. / 6, 5. / 6, 0, 0}},
		{"from a peer, node full", "f", true, false, true, true, [4]float64{1, 0, 0, 0}},
		{"node full, nothing left", "local", true, true, true, true, [4]float64{0, 0, 1, 0}},
		{"node full, nothing left, no cloud", "local", true, true, false, true, [4]float64{1, 0, 0, 0}},
		{"node full, no shares", "unknown", true, true, true, true, [4]float64{0, 0, 1, 0}},
		{"from a peer, nothing left", "cloud", false, false, true, true, [4]float64{1, 0, 0, 0}},
	} {
		registration.SetRemoteOffloadingTarget(nil)
		if c.hasCloud {
			registration.SetRemoteOffloadingTarget(target)
		}
		addPeers(t, cloud, nil, nil)
		if c.hasPeers {
			addPeers(t, cloud, peers, nil)
		}
		memory := 256
		if c.full {
			memory = 128
		}
		p := setupProbabilistic(t, memory, 0)
		setShares(t, 0, Shares{"f", nil, 0.5, 0.1, 0.3}, Shares{"local", nil, 1, 0, 0}, Shares{"cloud", nil, 0, 1, 0})
		f := testFunction(c.function, 256)
		f.SupportedArchs = []string{container.X86, container.ARM}
		var got [4]float64
		for i := 0; i < n; i++ {
			r := newTestRequest(f)
			r.CanDoOffloading = c.offloadable
			p.OnArrival(r)
			d := <-r.decisionChannel
			switch {
			case d.action == DROP:
				got[0] += 1. / n
			case d.action == EXEC_LOCAL:
				got[1] += 1. / n
				node.HandleCompletion(d.cont, f, false)
			case r.target == targetCloud:
				got[2] += 1. / n
			default:
				got[3] += 1. / n
			}
			if len(r.decisionChannel) > 0 {
				t.Fatalf("%s: two decisions", c.name)
			}
		}
		for a := range got {
			sd := math.Sqrt(c.want[a] * (1 - c.want[a]) / n)
			if math.Abs(got[a]-c.want[a]) > 5*sd+1e-9 {
				t.Errorf("%s: %v, want %v", c.name, got, c.want)
				break
			}
		}
	}
}

// A request for a cloud that cannot run it is dropped, one that this node cannot
// run goes to the cloud, and one that must not be offloaded stays.
func TestWhereARequestCanGo(t *testing.T) {
	p := setupProbabilistic(t, 1024, 0)
	setShares(t, 0, Shares{"f", nil, 0, 1, 0}, Shares{"dropped", nil, 0, 0, 0})
	local := testFunction("f", 128)
	if a, _ := decide(p, offloadable(local)); a != DROP {
		t.Errorf("no cloud: action %v", a)
	}
	other := container.ARM
	if local.SupportsArch(other) {
		other = container.X86
	}
	startCloud(t, other)
	if a, _ := decide(p, offloadable(local)); a != DROP {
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

// addPeers makes nodes of the same area known to this one, all at the address of
// peer, with the memory available (MB) and the architecture given by key.
func addPeers(t *testing.T, peer *fakeCloud, memory map[string]int64, arch map[string]string) {
	t.Helper()
	host, port, _ := net.SplitHostPort(peer.Listener.Addr().String())
	p, _ := strconv.Atoi(port)
	var nodes []registration.NodeRegistration
	status := map[string]*registration.StatusInformation{}
	for key, m := range memory {
		a := container.X86
		if arch[key] != "" {
			a = arch[key]
		}
		nodes = append(nodes, registration.NodeRegistration{
			NodeID: node.NodeID{Area: "edge", Key: key, Arch: a}, IPAddress: host, APIPort: p})
		if m >= 0 { // else its status is not known
			status[key] = &registration.StatusInformation{AvailableMemory: m}
		}
	}
	registration.SetNeighbors(nodes, status)
	t.Cleanup(func() { registration.SetNeighbors(nil, nil) })
}

// Peers are drawn in proportion to their memory, among those that can serve f.
func TestChoiceOfThePeer(t *testing.T) {
	f := testFunction("f", 128)
	f.SupportedArchs = []string{container.X86}
	if edgeTargetFor(f) != nil {
		t.Fatal("a peer, but there is none")
	}
	addPeers(t, startCloud(t, container.X86), map[string]int64{"a": 1000, "b": 3000, "full": 127, "arm": 9000, "silent": -1},
		map[string]string{"arm": container.ARM})
	const n = 20_000
	got := map[string]float64{}
	for i := 0; i < n; i++ {
		got[edgeTargetFor(f).Key] += 1. / n
	}
	if len(got) != 2 || math.Abs(got["a"]-0.25) > 5*math.Sqrt(0.25*0.75/n) {
		t.Errorf("peers chosen: %v", got)
	}
}

// The share for the peers: executed there, once.
func TestOffloadToAPeer(t *testing.T) {
	stubExecutor(t, nil, nil)
	p := setupProbabilistic(t, 1024, 0)
	cloud := startCloud(t, container.X86)
	peer := startCloud(t, container.X86)
	registration.SetRemoteOffloadingTarget(nil)
	runScheduler(t, p)
	setShares(t, 0, Shares{"f", nil, 0, 0, 1})
	f := testFunction("f", 128)
	f.SupportedArchs = []string{container.X86, container.ARM}
	submit := func(r *scheduledRequest) {
		if _, err := SubmitRequest(r.Request); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := SubmitRequest(offloadable(f).Request); err == nil { // no peers, no cloud
		t.Fatal("not dropped")
	}
	addPeers(t, peer, map[string]int64{"a": 1000}, nil)
	submit(newTestRequest(f)) // not offloadable, as if it came from a peer
	if n := peer.served.Load(); n != 0 {
		t.Fatalf("the peer has served %d requests", n)
	}
	submit(offloadable(f))
	if n := peer.served.Load(); n != 1 || peer.last.Load().CanDoOffloading || cloud.served.Load() != 0 {
		t.Errorf("the peer has served %d requests, the last %+v", n, peer.last.Load())
	}
	o, _ := GetObservations(0)
	for i, want := range []ObservedCompletion{{Outcome: "dropped"}, {Outcome: "executed"}, {Outcome: "offloaded", Target: "edge"}} {
		if c := o.Completions[i]; c.Outcome != want.Outcome || c.Target != want.Target {
			t.Errorf("request %d: %+v", i, c)
		}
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
				_ = SetShares(SharesUpdate{Shares: []Shares{{"f", nil, x, 1 - x, 0}, {"g", nil, 1 - x, x, 0}}})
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
	if c := by[3]; c.Outcome != "offloaded" || c.Target != "cloud" || c.Failed || c.Duration != 0.2 || c.InitTime != 0.1 || c.ExecEnd != 0 {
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
