package lb

import (
	"log"
	"math"
	"sync"
	"time"

	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/mab"
)

const MAB = "MAB"
const RR = "RoundRobin"

var AllMemoryAvailable = int64(10_000_000) // A high value to symbolize all memory is free

// MemoryChecker is the function that checks if the node selected has enough memory and CPU to execute the function.
// it is an interface, and it's put in HashRing to make unit-tests possible by mocking it
type MemoryChecker interface {
	HasEnoughMemory(target *middleware.ProxyTarget, fun *function.Function) bool
}

type DefaultMemoryChecker struct{}

// HasEnoughMemory checks both the memory and the CPUs that are free.
func (m *DefaultMemoryChecker) HasEnoughMemory(candidate *middleware.ProxyTarget, fun *function.Function) bool {
	freeMemoryMB, freeCPU := NodeMetrics.GetFree(candidate.Name)
	return freeMemoryMB >= fun.MemoryMB && freeCPU+cpuTolerance >= fun.CPUDemand
}

// cpuTolerance is for the rounding errors in sums of CPU demands
const cpuTolerance = 1e-6

// reportGrace is for how long a completed request can still be counted by the reports of its node, which
// replies before it releases the container. Reports also arrive in any order.
const reportGrace = time.Second

var NodeMetrics = &NodeMetricCache{
	metrics: make(map[string]*NodeMetric),
}

// ArchitectureCacheLB This map will cache the architecture chosen previously to try and maximize the use of warm containers of targets
var ArchitectureCacheLB = &ArchitectureCache{
	cache: make(map[string]ArchitectureCacheEntry),
}

// NodeMetric is what the load balancer knows about the resources of a node: what the
// requests it sent there and not completed yet need, which it counts, and what other
// requests use, according to the last report of the node. The reports alone are not
// enough: they do not include the requests that are still on their way.
type NodeMetric struct {
	TotalMemoryMB    int64 // 0 until the first report
	TotalCPU         float64
	LastUpdate       int64 // of the last report, on the clock of the node
	reservedMemoryMB int64
	reservedCPU      float64
	otherMemoryMB    int64
	otherCPU         float64
	completed        []completion // in the last reportGrace, in order
}

// completion is a request sent to a node and completed, with what it needed.
type completion struct {
	at       time.Time
	memoryMB int64
	cpu      float64
}

// ownUse returns the most that a report can include of the requests sent to the node: those that are not
// completed, and those that just did.
func (m *NodeMetric) ownUse(now time.Time) (int64, float64) {
	for len(m.completed) > 0 && now.Sub(m.completed[0].at) > reportGrace {
		m.completed = m.completed[1:]
	}
	memoryMB, cpu := m.reservedMemoryMB, m.reservedCPU
	for _, c := range m.completed {
		memoryMB += c.memoryMB
		cpu += c.cpu
	}
	return memoryMB, cpu
}

// free returns the memory and the CPUs available. They can be negative.
func (m *NodeMetric) free() (int64, float64) {
	if m.TotalMemoryMB == 0 {
		// This can probably only happen in the first phases of execution of Serverledge; we have the list of neighbors
		// but we haven't completed yet the first polling round for status information. This means the full system has
		// already started and there should be enough free resources.
		// Plus, these are cloud nodes, so the total memory should be sufficient to execute any function.
		return AllMemoryAvailable, math.Inf(1)
	}
	return m.TotalMemoryMB - m.reservedMemoryMB - m.otherMemoryMB, m.TotalCPU - m.reservedCPU - m.otherCPU
}

type NodeMetricCache struct {
	mu      sync.RWMutex
	metrics map[string]*NodeMetric
}

// reservation is what a request sent to a node needs, until it completes.
type reservation struct {
	node     *NodeMetric
	memoryMB int64
	cpu      float64
	released bool
}

type ArchitectureCacheEntry struct {
	Arch      string
	Timestamp int64
}

type ArchitectureCache struct {
	mu    sync.RWMutex
	cache map[string]ArchitectureCacheEntry
}

// get returns the metrics of a node, new ones if there are none. c.mu must be locked.
func (c *NodeMetricCache) get(nodeName string) *NodeMetric {
	m, ok := c.metrics[nodeName]
	if !ok {
		m = &NodeMetric{}
		c.metrics[nodeName] = m
	}
	return m
}

// Update info about the resources of a specific node, with what it reported at updateTime. If totalMemMB = 0, then we
// keep the previous totals.
func (c *NodeMetricCache) Update(nodeName string, freeMemMB int64, totalMemMB int64, updateTime int64, freeCpu float64, totalCpu float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.get(nodeName)
	if updateTime < m.LastUpdate {
		return // if this branch is taken, we do not update. The info we already have is "fresher" than the one we received now
	}
	if totalMemMB > 0 {
		m.TotalMemoryMB, m.TotalCPU = totalMemMB, totalCpu
	}
	if m.TotalMemoryMB == 0 {
		return // what is free says nothing yet
	}
	ownMemoryMB, ownCPU := m.ownUse(time.Now())
	otherMemoryMB := max(0, m.TotalMemoryMB-freeMemMB-ownMemoryMB)
	otherCPU := max(0, m.TotalCPU-freeCpu-ownCPU)
	if updateTime == m.LastUpdate {
		// The reports of the same second can arrive in any order, and an older one still includes requests that
		// completed later: the lowest use is the closest to the truth.
		otherMemoryMB, otherCPU = min(otherMemoryMB, m.otherMemoryMB), min(otherCPU, m.otherCPU)
	}
	m.LastUpdate, m.otherMemoryMB, m.otherCPU = updateTime, otherMemoryMB, otherCPU
}

// GetFree returns the memory and the CPUs of a node that are available.
func (c *NodeMetricCache) GetFree(nodeName string) (int64, float64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	m, ok := c.metrics[nodeName]
	if !ok {
		m = &NodeMetric{}
	}
	return m.free()
}

// IsLargeEnough reports whether a node can run fun when it is idle, as far as known.
func (c *NodeMetricCache) IsLargeEnough(nodeName string, fun *function.Function) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	m, ok := c.metrics[nodeName]
	return !ok || m.TotalMemoryMB == 0 || (m.TotalMemoryMB >= fun.MemoryMB && m.TotalCPU+cpuTolerance >= fun.CPUDemand)
}

// Remove forgets a node.
func (c *NodeMetricCache) Remove(nodeName string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.metrics, nodeName)
}

// Reserve counts a request for fun among those running on a node, until Release.
func (c *NodeMetricCache) Reserve(nodeName string, fun *function.Function) *reservation {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := &reservation{node: c.get(nodeName), memoryMB: fun.MemoryMB, cpu: fun.CPUDemand}
	r.node.reservedMemoryMB += r.memoryMB
	r.node.reservedCPU += r.cpu
	return r
}

// Release can be called more than once, and with nil.
func (c *NodeMetricCache) Release(r *reservation) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r == nil || r.released {
		return
	}
	r.released = true
	r.node.reservedMemoryMB -= r.memoryMB
	r.node.reservedCPU -= r.cpu
	now := time.Now()
	r.node.ownUse(now) // forgets the old ones
	r.node.completed = append(r.node.completed, completion{at: now, memoryMB: r.memoryMB, cpu: r.cpu})
}

// Calculate the avg utilization of each architecture
func (b *ArchitectureAwareBalancer) calculateSystemContext() *mab.Context {

	archs := []string{container.ARM, container.X86}
	usageMap := make(map[string]float64)

	for _, arch := range archs {
		var totalFree int64 = 0
		var totalCap int64 = 0

		var nodes []*middleware.ProxyTarget
		if arch == container.ARM {
			nodes = b.armRing.GetAllTargets()
		} else {
			nodes = b.x86Ring.GetAllTargets()
		}

		if len(nodes) == 0 {
			usageMap[arch] = 100.0 // If no node let's assume it's full. This architecture will not be used anyway.
			continue
		}

		for _, node := range nodes {

			NodeMetrics.mu.RLock() // Assumo tu abbia reso pubblico il mutex o aggiunto un metodo Getter completo
			metric, ok := NodeMetrics.metrics[node.Name]
			var free, total int64
			if ok {
				free, _ = metric.free()
				total = metric.TotalMemoryMB
			}
			NodeMetrics.mu.RUnlock()

			if total > 0 {
				totalFree += free
				totalCap += total
			} else {
				log.Printf("[AALB] Node %s has a TotalMemoryMB attribute = 0. It wasn't initialized correctly?\n", node.Name)
				panic(0) // it should never happen
			}
		}

		used := float64(totalCap - totalFree)
		usageMap[arch] = used / float64(totalCap) // % utilization (0.0 - 1.0) fort this specific architecture

	}

	return &mab.Context{ArchMemUsage: usageMap}
}
