package node

import (
	"errors"
	"testing"
	"time"
)

func waitAlive(t *testing.T, alive func() int, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for alive() != want && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := alive(); n != want {
		t.Errorf("%d containers alive, want %d", n, want)
	}
}

// S6: a container whose executor never becomes ready is removed, and its
// resources are released.
func TestFailedReadinessRemovesContainer(t *testing.T) {
	ff := setupNode(t, 512, 4)
	ff.ReadyErr = errors.New("executor not ready")
	f := testFunction("a", 128)
	f.CPUDemand = 1

	if _, _, err := AcquireContainer(f, false); err == nil {
		t.Fatal("cold start should fail")
	}
	expectCounters(t, 0, 0, 0)
	waitAlive(t, ff.Alive, 0)
}

// S11: a container released with discard=true is removed, not reused.
func TestDiscardedContainerIsRemoved(t *testing.T) {
	ff := setupNode(t, 512, 4)
	f := testFunction("a", 128)
	f.CPUDemand = 1
	c, _, err := AcquireContainer(f, false)
	if err != nil {
		t.Fatal(err)
	}

	HandleCompletion(c, f, true)
	expectCounters(t, 0, 0, 0)
	checkAccounting(t)
	if fp := LocalResources.containerPools["a"]; len(fp.idle)+len(fp.busy) != 0 {
		t.Errorf("discarded container still in the pool")
	}
	waitAlive(t, ff.Alive, 0)

	if _, warm, err := AcquireContainer(f, false); err != nil || warm {
		t.Errorf("next request should cold start: warm=%v err=%v", warm, err)
	}
}

// S11: a discarded container shared by concurrent requests is not given to new
// requests, and is removed when the last running request completes.
func TestDiscardWaitsForRunningRequests(t *testing.T) {
	ff := setupNode(t, 512, 4)
	f := testFunction("a", 128)
	f.MaxConcurrency = 2
	c, _, _ := AcquireContainer(f, false)
	if c2, _, _ := AcquireContainer(f, false); c2 != c {
		t.Fatal("second request should share the container")
	}

	HandleCompletion(c, f, true) // first request failed: broken container
	if c3, warm, err := AcquireContainer(f, false); err != nil || warm || c3 == c {
		t.Fatalf("new request must not use the discarded container: warm=%v err=%v", warm, err)
	}
	HandleCompletion(c, f, false) // second request done
	checkAccounting(t)
	waitAlive(t, ff.Alive, 1) // only the container of the third request
}

// S13: after a function update, containers running the old definition serve
// no new request: idle ones are removed at once, busy ones when they become
// idle, and so are those created later for requests with the old definition.
func TestOutdatedContainersAreNotReused(t *testing.T) {
	ff := setupNode(t, 1024, 4)
	v1 := testFunction("a", 128)
	v1.Version = 1
	v2 := testFunction("a", 128)
	v2.Version = 2

	if _, err := PrewarmInstances(v1, 1, false); err != nil {
		t.Fatal(err)
	}
	busy, warm, err := AcquireContainer(v1, false)
	if err != nil || !warm {
		t.Fatalf("v1 should start warm: warm=%v err=%v", warm, err)
	}
	if _, err := PrewarmInstances(v1, 1, false); err != nil {
		t.Fatal(err)
	}

	InvalidateContainersFor("a", v2.Version) // the function is updated
	if n := len(LocalResources.containerPools["a"].idle); n != 0 {
		t.Errorf("%d idle v1 containers left", n)
	}

	// A request with the old definition (e.g., queued before the update).
	late, warm, err := AcquireContainer(v1, false)
	if err != nil || warm {
		t.Fatalf("late v1 request should cold start: warm=%v err=%v", warm, err)
	}

	HandleCompletion(busy, v1, false)
	HandleCompletion(late, v1, false)
	if n := len(LocalResources.containerPools["a"].idle); n != 0 {
		t.Errorf("%d v1 containers became idle after the update", n)
	}
	expectCounters(t, 0, 0, 0)
	checkAccounting(t)
	waitAlive(t, ff.Alive, 0)

	// Prewarming the old definition after the update fails cleanly.
	if _, err := PrewarmInstances(v1, 1, false); err == nil {
		t.Errorf("prewarming an outdated definition should fail")
	}
	expectCounters(t, 0, 0, 0)

	// The new definition is reused as usual.
	c, _, _ := AcquireContainer(v2, false)
	HandleCompletion(c, v2, false)
	if c2, warm, err := AcquireContainer(v2, false); err != nil || !warm || c2 != c {
		t.Errorf("v2 container should be reused: warm=%v err=%v", warm, err)
	}
	checkAccounting(t)
}
