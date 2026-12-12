package node

import (
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
)

// fakeFactory is an in-memory container factory. Destroy and GetMemoryMB can
// be made slow, to mimic the latency of the Docker daemon.
type fakeFactory struct {
	mu             sync.Mutex
	next           int
	memory         map[container.ContainerID]int64
	destroyed      []container.ContainerID
	inspectCalls   int
	destroyLatency time.Duration
	inspectLatency time.Duration
}

func newFakeFactory() *fakeFactory {
	return &fakeFactory{memory: make(map[container.ContainerID]int64)}
}

func (ff *fakeFactory) Create(_ string, opts *container.ContainerOptions) (container.ContainerID, error) {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	ff.next++
	id := fmt.Sprintf("c%d", ff.next)
	ff.memory[id] = opts.MemoryMB
	return id, nil
}

func (ff *fakeFactory) CopyToContainer(container.ContainerID, io.Reader, string) error { return nil }
func (ff *fakeFactory) Start(container.ContainerID) error                              { return nil }
func (ff *fakeFactory) HasImage(string) bool                                           { return true }
func (ff *fakeFactory) PullImage(string) error                                         { return nil }
func (ff *fakeFactory) GetIPAddress(container.ContainerID) (string, error)             { return "127.0.0.1", nil }
func (ff *fakeFactory) GetLog(container.ContainerID) (string, error)                   { return "", nil }
func (ff *fakeFactory) GetImageArchitectures(string) ([]string, error) {
	return []string{"amd64", "arm64"}, nil
}

func (ff *fakeFactory) Destroy(id container.ContainerID) error {
	time.Sleep(ff.destroyLatency)
	ff.mu.Lock()
	defer ff.mu.Unlock()
	ff.destroyed = append(ff.destroyed, id)
	delete(ff.memory, id)
	return nil
}

func (ff *fakeFactory) GetMemoryMB(id container.ContainerID) (int64, error) {
	time.Sleep(ff.inspectLatency)
	ff.mu.Lock()
	defer ff.mu.Unlock()
	ff.inspectCalls++
	m, ok := ff.memory[id]
	if !ok {
		return -1, fmt.Errorf("no such container: %s", id)
	}
	return m, nil
}

func (ff *fakeFactory) destroyedIDs() []container.ContainerID {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	return append([]container.ContainerID(nil), ff.destroyed...)
}

// waitDestroyed waits until n containers have been destroyed, or fails.
func (ff *fakeFactory) waitDestroyed(t *testing.T, n int, timeout time.Duration) []container.ContainerID {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ids := ff.destroyedIDs(); len(ids) >= n {
			return ids
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("expected %d destroyed containers within %v, got %v", n, timeout, ff.destroyedIDs())
	return nil
}

// setupNode resets the node resources and installs a fake container factory.
func setupNode(t *testing.T, memoryMB int64, cpus float64) *fakeFactory {
	t.Helper()
	ff := newFakeFactory()
	container.SetFactory(ff)
	LocalResources = Resources{
		totalMemory:    memoryMB,
		totalCPUs:      cpus,
		containerPools: make(map[string]*ContainerPool),
	}
	return ff
}

func testFunction(name string, memoryMB int64) *function.Function {
	return &function.Function{
		Name:           name,
		Runtime:        container.CUSTOM_RUNTIME,
		CustomImage:    "fake",
		MemoryMB:       memoryMB,
		CPUDemand:      0,
		MaxConcurrency: 1,
	}
}

// checkAccounting verifies that the memory accounting matches the pools.
func checkAccounting(t *testing.T) {
	t.Helper()
	LocalResources.RLock()
	defer LocalResources.RUnlock()
	var busy, idle int64
	for _, fp := range LocalResources.containerPools {
		for _, c := range fp.busy {
			busy += c.MemoryMB
		}
		for _, c := range fp.idle {
			idle += c.MemoryMB
		}
	}
	if busy != LocalResources.busyPoolUsedMem || idle != LocalResources.warmPoolUsedMem {
		t.Fatalf("accounting drift: pools busy=%d idle=%d, accounted busy=%d warm=%d",
			busy, idle, LocalResources.busyPoolUsedMem, LocalResources.warmPoolUsedMem)
	}
}

// S1: an eviction must not hold the node lock while the Docker daemon removes
// the container, and must not inspect containers to learn their memory.
func TestEvictionDoesNotBlockOnDestroy(t *testing.T) {
	ff := setupNode(t, 512, 4)
	fA := testFunction("a", 256)
	fB := testFunction("b", 256)

	if n, err := PrewarmInstances(fA, 2, false); err != nil || n != 2 {
		t.Fatalf("prewarm: n=%d err=%v", n, err)
	}
	checkAccounting(t)

	ff.destroyLatency = 500 * time.Millisecond
	ff.inspectLatency = 100 * time.Millisecond

	// While the eviction runs, another goroutine reads the node status.
	start := time.Now()
	c, warm, err := AcquireContainer(fB, false)
	elapsed := time.Since(start)
	if err != nil || warm {
		t.Fatalf("cold start for b: warm=%v err=%v", warm, err)
	}
	if elapsed > 100*time.Millisecond {
		t.Errorf("AcquireContainer took %v: eviction is blocking on Docker", elapsed)
	}
	if ff.inspectCalls != 0 {
		t.Errorf("eviction inspected containers %d times; it should use the known memory", ff.inspectCalls)
	}
	if got := LocalResources.busyPoolUsedMem; got != 256 {
		t.Errorf("busy memory = %d, want 256", got)
	}
	if got := LocalResources.warmPoolUsedMem; got != 256 {
		t.Errorf("warm memory = %d, want 256", got)
	}
	checkAccounting(t)

	// The evicted container is eventually destroyed, in the background.
	ids := ff.waitDestroyed(t, 1, 2*time.Second)
	if len(ids) != 1 || ids[0] == c.ID {
		t.Errorf("destroyed %v; want exactly one idle container of a", ids)
	}
}

// S1: the janitor must not hold the node lock while destroying expired
// containers.
func TestExpiryDoesNotBlockOnDestroy(t *testing.T) {
	ff := setupNode(t, 512, 4)
	fA := testFunction("a", 256)
	if _, err := PrewarmInstances(fA, 2, false); err != nil {
		t.Fatal(err)
	}
	for _, c := range LocalResources.containerPools["a"].idle {
		c.ExpirationTime = time.Now().Add(-time.Second).UnixNano()
	}

	ff.destroyLatency = 500 * time.Millisecond
	ff.inspectLatency = 100 * time.Millisecond

	start := time.Now()
	DeleteExpiredContainer()
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Errorf("DeleteExpiredContainer took %v: expiry is blocking on Docker", elapsed)
	}
	if ff.inspectCalls != 0 {
		t.Errorf("expiry inspected containers %d times", ff.inspectCalls)
	}
	if got := LocalResources.warmPoolUsedMem; got != 0 {
		t.Errorf("warm memory = %d, want 0", got)
	}
	checkAccounting(t)
	ff.waitDestroyed(t, 2, 2*time.Second)
}

// An eviction that cannot free enough memory must leave the pools untouched.
func TestEvictionNotEnoughMemory(t *testing.T) {
	ff := setupNode(t, 512, 4)
	fA := testFunction("a", 256)
	fBig := testFunction("big", 512)
	if _, _, err := AcquireContainer(fA, false); err != nil { // busy, not evictable
		t.Fatal(err)
	}
	if _, err := PrewarmInstances(fA, 1, false); err != nil {
		t.Fatal(err)
	}
	if _, _, err := AcquireContainer(fBig, false); err != OutOfResourcesErr {
		t.Fatalf("err = %v, want OutOfResourcesErr", err)
	}
	if len(LocalResources.containerPools["a"].idle) != 1 || LocalResources.warmPoolUsedMem != 256 {
		t.Errorf("failed eviction changed the warm pool")
	}
	checkAccounting(t)
	time.Sleep(20 * time.Millisecond)
	if ids := ff.destroyedIDs(); len(ids) != 0 {
		t.Errorf("failed eviction destroyed %v", ids)
	}
}

// S3: releasing a container more times than it was acquired must not corrupt
// its request count or the memory accounting.
func TestExtraReleaseIsIgnored(t *testing.T) {
	setupNode(t, 512, 4)
	f := testFunction("a", 256)
	f.MaxConcurrency = 2

	c, _, err := AcquireContainer(f, false)
	if err != nil {
		t.Fatal(err)
	}
	if c2, warm, err := AcquireContainer(f, false); err != nil || !warm || c2 != c {
		t.Fatalf("second request should share the container: warm=%v err=%v", warm, err)
	}

	HandleCompletion(c, f) // first request done
	if c.RequestsCount != 1 || len(LocalResources.containerPools["a"].busy) != 1 {
		t.Fatalf("after one release: count=%d, want the container still busy", c.RequestsCount)
	}
	HandleCompletion(c, f) // second request done
	HandleCompletion(c, f) // spurious
	if c.RequestsCount != 0 {
		t.Errorf("RequestsCount = %d, want 0", c.RequestsCount)
	}
	if n := len(LocalResources.containerPools["a"].idle); n != 1 {
		t.Errorf("idle containers = %d, want 1", n)
	}
	checkAccounting(t)

	// The container is reused with a clean count.
	if c3, warm, err := AcquireContainer(f, false); err != nil || !warm || c3 != c || c3.RequestsCount != 1 {
		t.Errorf("reuse: warm=%v err=%v count=%d", warm, err, c.RequestsCount)
	}
	checkAccounting(t)
}
