package lb

import (
	"testing"

	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/stretchr/testify/assert"
)

type enoughResources struct{}

func (enoughResources) HasEnoughResources(*middleware.ProxyTarget, *function.Function) bool {
	return true
}

func TestHashRingFirecracker(t *testing.T) {
	ring := NewHashRing(16)
	ring.resourceChecker = enoughResources{}
	for _, name := range []string{"n1", "n2", "n3"} {
		ring.Add(newTarget(name, container.X86))
	}
	f := &function.Function{Name: "f", SupportedArchs: []string{container.X86}, Sandbox: function.SandboxFirecracker}
	assert.Nil(t, ring.Get(f))

	able := newTarget("n4", container.X86)
	able.Meta["firecracker"] = true
	ring.Add(able)
	assert.Equal(t, able, ring.Get(f))
	f.Sandbox = function.SandboxDocker
	assert.NotNil(t, ring.Get(f))
}

// A request forwarded although no node has enough free resources still needs a node that can run it.
func TestLeastBusyFirecracker(t *testing.T) {
	busy, idle := newTarget(t.Name()+"-busy", container.X86), newTarget(t.Name()+"-idle", container.X86)
	busy.Meta["firecracker"] = true
	NodeMetrics.Update(busy.Name, 0, 1000, 1, 0, 4)
	NodeMetrics.Update(idle.Name, 1000, 1000, 1, 4, 4)
	defer NodeMetrics.Remove(busy.Name)
	defer NodeMetrics.Remove(idle.Name)
	f := &function.Function{Name: "f", MemoryMB: 100, CPUDemand: 1, SupportedArchs: []string{container.X86},
		Sandbox: function.SandboxFirecracker}
	b := NewArchitectureUnawareBalancer([]*middleware.ProxyTarget{busy, idle})
	assert.Equal(t, busy, leastBusy(b, f))
	f.Sandbox = function.SandboxDocker
	assert.Equal(t, idle, leastBusy(b, f))
}
