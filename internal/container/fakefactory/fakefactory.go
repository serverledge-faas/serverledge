// Package fakefactory provides an in-memory container.Factory for tests,
// with configurable latencies to mimic the Docker daemon.
package fakefactory

import (
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/container"
)

// Factory is an in-memory container factory for tests. Destroy and GetMemoryMB can
// be made slow, to mimic the latency of the Docker daemon.
type Factory struct {
	mu             sync.Mutex
	next           int
	memory         map[container.ContainerID]int64
	destroyed      []container.ContainerID
	inspectCalls   int
	ipCalls        int
	DestroyLatency time.Duration
	InspectLatency time.Duration
	CreateLatency  time.Duration
	// CreateErr and StartErr, if set, make Create and Start fail.
	CreateErr error
	StartErr  error
	// FailNextCreates makes the next n calls to Create fail.
	FailNextCreates int
	// ReadyErr and ReadyLatency control the readiness probe installed by
	// Install.
	ReadyErr     error
	ReadyLatency time.Duration
}

func New() *Factory {
	return &Factory{memory: make(map[container.ContainerID]int64)}
}

func (ff *Factory) Create(_ string, opts *container.ContainerOptions) (container.ContainerID, error) {
	time.Sleep(ff.CreateLatency)
	ff.mu.Lock()
	defer ff.mu.Unlock()
	if ff.CreateErr != nil {
		return "", ff.CreateErr
	}
	if ff.FailNextCreates > 0 {
		ff.FailNextCreates--
		return "", fmt.Errorf("injected create failure")
	}
	ff.next++
	id := fmt.Sprintf("c%d", ff.next)
	ff.memory[id] = opts.MemoryMB
	return id, nil
}

func (ff *Factory) CopyToContainer(container.ContainerID, io.Reader, string) error { return nil }
func (ff *Factory) HasImage(string) bool                                           { return true }
func (ff *Factory) PullImage(string) error                                         { return nil }
func (ff *Factory) GetLog(container.ContainerID) (string, error)                   { return "", nil }
func (ff *Factory) GetImageArchitectures(string) ([]string, error) {
	return []string{"amd64", "arm64"}, nil
}

func (ff *Factory) Destroy(id container.ContainerID) error {
	time.Sleep(ff.DestroyLatency)
	ff.mu.Lock()
	defer ff.mu.Unlock()
	ff.destroyed = append(ff.destroyed, id)
	delete(ff.memory, id)
	return nil
}

func (ff *Factory) GetMemoryMB(id container.ContainerID) (int64, error) {
	time.Sleep(ff.InspectLatency)
	ff.mu.Lock()
	defer ff.mu.Unlock()
	ff.inspectCalls++
	m, ok := ff.memory[id]
	if !ok {
		return -1, fmt.Errorf("no such container: %s", id)
	}
	return m, nil
}

// DestroyedIDs returns the containers destroyed so far.
func (ff *Factory) DestroyedIDs() []container.ContainerID {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	return append([]container.ContainerID(nil), ff.destroyed...)
}

// WaitDestroyed waits until n containers have been destroyed, or fails.
func (ff *Factory) WaitDestroyed(t *testing.T, n int, timeout time.Duration) []container.ContainerID {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ids := ff.DestroyedIDs(); len(ids) >= n {
			return ids
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("expected %d destroyed containers within %v, got %v", n, timeout, ff.DestroyedIDs())
	return nil
}

// GetIPAddress returns a fixed address and counts the calls.
func (ff *Factory) GetIPAddress(container.ContainerID) (string, error) {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	ff.ipCalls++
	return "127.0.0.1", nil
}

// InspectCalls returns how many times GetMemoryMB was called.
func (ff *Factory) InspectCalls() int {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	return ff.inspectCalls
}

// IPCalls returns how many times GetIPAddress was called.
func (ff *Factory) IPCalls() int {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	return ff.ipCalls
}

// Start fails if StartErr is set.
func (ff *Factory) Start(container.ContainerID) error {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	return ff.StartErr
}

// Alive returns how many containers exist (created and not destroyed).
func (ff *Factory) Alive() int {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	return len(ff.memory)
}

// Install makes ff the container factory of the node, with a readiness probe
// that does not contact any executor.
func (ff *Factory) Install() {
	container.SetFactory(ff)
	container.SetReadinessProbe(func(string) error {
		time.Sleep(ff.ReadyLatency)
		ff.mu.Lock()
		defer ff.mu.Unlock()
		return ff.ReadyErr
	})
}
