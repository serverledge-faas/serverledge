package node

import (
	"errors"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/container"
)

func counters() (busy, warm int64, cpus float64) {
	LocalResources.RLock()
	defer LocalResources.RUnlock()
	return LocalResources.busyPoolUsedMem, LocalResources.warmPoolUsedMem, LocalResources.usedCPUs
}

func expectCounters(t *testing.T, busy, warm int64, cpus float64) {
	t.Helper()
	b, w, c := counters()
	if b != busy || w != warm || c != cpus {
		t.Errorf("counters busy=%d warm=%d cpus=%.1f, want busy=%d warm=%d cpus=%.1f", b, w, c, busy, warm, cpus)
	}
}

// S7: a warm container that cannot start for lack of CPUs must stay in the
// idle pool.
func TestWarmAcquireWithoutCPUKeepsIdleContainer(t *testing.T) {
	setupNode(t, 512, 1)
	f := testFunction("a", 128)
	f.CPUDemand = 1
	g := testFunction("b", 128)
	g.CPUDemand = 1

	if _, err := PrewarmInstances(g, 1, false); err != nil {
		t.Fatal(err)
	}
	cf, _, err := AcquireContainer(f, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := AcquireContainer(g, false); !errors.Is(err, OutOfResourcesErr) {
		t.Fatalf("err = %v, want OutOfResourcesErr", err)
	}
	if n := len(LocalResources.containerPools["b"].idle); n != 1 {
		t.Errorf("idle containers of b = %d, want 1", n)
	}
	expectCounters(t, 128, 128, 1)
	checkAccounting(t)

	HandleCompletion(cf, f, false)
	if _, warm, err := AcquireContainer(g, false); err != nil || !warm {
		t.Errorf("b should start warm once CPUs are free: warm=%v err=%v", warm, err)
	}
}

// S7: a failed asynchronous cold start must release its resources.
func TestAsyncCreationFailureReleasesResources(t *testing.T) {
	ff := setupNode(t, 512, 4)
	ff.CreateErr = errors.New("create failed")
	f := testFunction("a", 128)
	f.CPUDemand = 1

	if !AcquireResourcesForNewContainer(f, false) {
		t.Fatal("cannot acquire resources")
	}
	done := make(chan error, 1)
	NewContainerWithAcquiredResourcesAsync(f,
		func(*container.Container) { done <- nil },
		func(e error) { done <- e })
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("creation should fail")
		}
	case <-time.After(time.Second):
		t.Fatal("no callback")
	}
	expectCounters(t, 0, 0, 0)
}

// S7: a failed prewarm must release the warm memory it acquired (and must not
// touch the busy memory or the CPUs).
func TestPrewarmFailureReleasesWarmMemory(t *testing.T) {
	ff := setupNode(t, 512, 4)
	ff.CreateErr = errors.New("create failed")
	f := testFunction("a", 128)
	f.CPUDemand = 1

	if n, err := PrewarmInstances(f, 1, false); err == nil || n != 0 {
		t.Fatalf("prewarm: n=%d err=%v, want a failure", n, err)
	}
	expectCounters(t, 0, 0, 0)
}

// S7: a container that was created but failed to start must be removed.
func TestFailedStartRemovesContainer(t *testing.T) {
	ff := setupNode(t, 512, 4)
	ff.StartErr = errors.New("start failed")
	f := testFunction("a", 128)

	if _, _, err := AcquireContainer(f, false); err == nil {
		t.Fatal("cold start should fail")
	}
	expectCounters(t, 0, 0, 0)
	deadline := time.Now().Add(time.Second)
	for ff.Alive() > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := ff.Alive(); n != 0 {
		t.Errorf("%d orphan containers left", n)
	}
}

// Prewarmed containers must get an expiration time, not expire at the next
// janitor run.
func TestPrewarmedContainerDoesNotExpireImmediately(t *testing.T) {
	setupNode(t, 512, 4)
	f := testFunction("a", 128)
	if _, err := PrewarmInstances(f, 1, false); err != nil {
		t.Fatal(err)
	}
	DeleteExpiredContainer()
	if n := len(LocalResources.containerPools["a"].idle); n != 1 {
		t.Errorf("idle containers = %d, want 1", n)
	}
}

// S7: accounting must use the resources of the container, not those of the
// current function definition (which may have been updated meanwhile).
func TestAccountingUsesContainerResources(t *testing.T) {
	setupNode(t, 512, 4)
	old := testFunction("a", 256)
	old.CPUDemand = 2
	c, _, err := AcquireContainer(old, false)
	if err != nil {
		t.Fatal(err)
	}

	updated := testFunction("a", 128)
	updated.CPUDemand = 1
	HandleCompletion(c, updated, false)
	expectCounters(t, 0, 256, 0)
	checkAccounting(t)

	if c2, warm, err := AcquireContainer(updated, false); err != nil || !warm || c2 != c {
		t.Fatalf("reuse: warm=%v err=%v", warm, err)
	}
	expectCounters(t, 256, 0, 2)
	checkAccounting(t)
}
