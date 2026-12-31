package lb

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/cache"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/registration"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
)

// worker is a node with some CPUs and a lot of memory, behind the load balancer:
// it executes any request that it receives, and reports its resources as nodes do.
type worker struct {
	name     string
	cpus     int
	duration time.Duration
	skew     time.Duration // of its clock
	server   *httptest.Server

	mu                 sync.Mutex
	running, max, done int
	busy               int // CPUs, as the node reports them: released just after the reply
}

const workerMemory = 100_000

func (w *worker) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	if req.URL.Path == "/status" {
		w.mu.Lock()
		defer w.mu.Unlock()
		_ = json.NewEncoder(rw).Encode(registration.StatusInformation{
			TotalMemory: workerMemory, AvailableMemory: workerMemory, TotalCPU: float64(w.cpus),
			UsedCPU: float64(w.busy), LastUpdateTime: time.Now().Add(w.skew).Unix()})
		return
	}
	w.mu.Lock()
	w.running++
	w.busy++
	w.max = max(w.max, w.running)
	w.mu.Unlock()
	time.Sleep(w.duration)
	w.mu.Lock()
	w.running--
	w.done++
	free := w.cpus - w.busy
	w.mu.Unlock()
	time.AfterFunc(5*time.Millisecond, func() {
		w.mu.Lock()
		w.busy--
		w.mu.Unlock()
	})
	h := rw.Header()
	h.Set("Serverledge-Node-Name", w.name)
	h.Set("Serverledge-Free-Mem", fmt.Sprint(workerMemory))
	h.Set("Serverledge-Free-CPU", fmt.Sprintf("%f", float64(free)))
	h.Set("Serverledge-Timestamp", fmt.Sprint(time.Now().Add(w.skew).Unix()))
	_, _ = io.WriteString(rw, "{}")
}

// startCluster returns three workers of 4 CPUs and the URL of their load balancer.
func startCluster(t *testing.T, skew time.Duration) ([]*worker, string) {
	log.SetOutput(io.Discard)
	workers := make([]*worker, 3)
	targets := make([]*middleware.ProxyTarget, 0)
	for i := range workers {
		w := &worker{name: fmt.Sprintf("%s-%d", t.Name(), i), cpus: 4, duration: 50 * time.Millisecond, skew: skew}
		w.server = httptest.NewServer(w)
		u, err := url.Parse(w.server.URL)
		assert.NoError(t, err)
		targets = append(targets, &middleware.ProxyTarget{Name: w.name, URL: u, Meta: echo.Map{"arch": container.X86}})
		workers[i] = w
	}
	e := echo.New()
	e.Logger.SetOutput(io.Discard)
	e.Use(middleware.RecoverWithConfig(middleware.RecoverConfig{DisablePrintStack: true}))
	e.Use(newProxy(NewArchitectureUnawareBalancer(targets), false)...)
	front := httptest.NewServer(e)
	t.Cleanup(func() {
		front.Close()
		for _, w := range workers {
			w.server.Close()
		}
		log.SetOutput(os.Stderr)
	})
	return workers, front.URL
}

// invoke keeps some requests for a function of 1 CPU running for a while, and
// returns how many had each status.
func invoke(t *testing.T, target string, clients int, length time.Duration) map[int]int {
	fun := &function.Function{Name: t.Name(), MemoryMB: 128, CPUDemand: 1, SupportedArchs: []string{container.X86}}
	cache.GetCacheInstance().Set(fun.Name, fun, time.Minute)
	t.Cleanup(func() { cache.GetCacheInstance().Delete(fun.Name) })
	c := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: clients}}
	statuses := make(map[int]int)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for end, i := time.Now().Add(length), 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(end) {
				status := 0
				if res, err := c.Post(target+"/invoke/"+fun.Name, "application/json", nil); err == nil {
					_, _ = io.Copy(io.Discard, res.Body)
					_ = res.Body.Close()
					status = res.StatusCode
				}
				mu.Lock()
				statuses[status]++
				mu.Unlock()
				if status != http.StatusOK {
					time.Sleep(5 * time.Millisecond)
				}
			}
		}()
	}
	wg.Wait()
	return statuses
}

func report(t *testing.T, workers []*worker, statuses map[int]int) {
	for _, w := range workers {
		t.Logf("%s: %d requests, at most %d together", w.name, w.done, w.max)
	}
	t.Logf("statuses: %v", statuses)
}

// checkSpread checks that no node had more requests than CPUs, while others were free.
func checkSpread(t *testing.T, workers []*worker) {
	busy := 0
	for _, w := range workers {
		assert.LessOrEqual(t, w.max, w.cpus, w.name)
		if w.done > 0 {
			busy++
		}
	}
	assert.Greater(t, busy, 1)
}

func TestLoadSpillsOverWhenCPUsAreBusy(t *testing.T) {
	workers, target := startCluster(t, 0)
	statuses := invoke(t, target, 8, time.Second)
	report(t, workers, statuses)
	checkSpread(t, workers)
	assert.Len(t, statuses, 1)
	assert.Greater(t, statuses[http.StatusOK], 80) // 160 at most
}

func TestFewRequestsStayOnOneNode(t *testing.T) {
	workers, target := startCluster(t, 0)
	statuses := invoke(t, target, 4, time.Second)
	report(t, workers, statuses)
	assert.Equal(t, statuses[http.StatusOK], max(workers[0].done, workers[1].done, workers[2].done))
}

// The clocks of the nodes can differ from that of the load balancer.
func TestLoadSpillsOverWithOtherClocks(t *testing.T) {
	for _, skew := range []time.Duration{-5 * time.Second, 5 * time.Second} {
		t.Run(skew.String(), func(t *testing.T) {
			workers, target := startCluster(t, skew)
			statuses := invoke(t, target, 8, time.Second)
			report(t, workers, statuses)
			checkSpread(t, workers)
			assert.Len(t, statuses, 1)
			assert.Greater(t, statuses[http.StatusOK], 80)
		})
	}
}

func TestAllNodesBusy(t *testing.T) {
	workers, target := startCluster(t, 0)
	statuses := invoke(t, target, 18, time.Second)
	report(t, workers, statuses)
	checkSpread(t, workers)
	assert.Greater(t, statuses[http.StatusOK], 120) // 240 at most
	assert.Greater(t, statuses[http.StatusTooManyRequests], 0)
	assert.Len(t, statuses, 2)
}

func TestAllNodesBusyForward(t *testing.T) {
	viper.Set(config.LB_FALLBACK, fallbackForward)
	defer viper.Set(config.LB_FALLBACK, nil)
	workers, target := startCluster(t, 0)
	statuses := invoke(t, target, 18, time.Second)
	report(t, workers, statuses)
	assert.Len(t, statuses, 1)
	for _, w := range workers {
		assert.LessOrEqual(t, w.max, 7) // 18 requests over three nodes
	}
}

func TestOtherRequestsAreForwarded(t *testing.T) {
	_, target := startCluster(t, 0)
	res, err := http.Get(target + "/status") // not an invocation: any node replies
	assert.NoError(t, err)
	assert.Equal(t, http.StatusOK, res.StatusCode)
	_ = res.Body.Close()
}

// A node that does not reply must not keep the resources of its requests.
func TestFailedRequestsAreReleased(t *testing.T) {
	workers, target := startCluster(t, 0)
	for _, w := range workers {
		w.server.Close()
	}
	statuses := invoke(t, target, 2, 100*time.Millisecond)
	assert.Zero(t, statuses[http.StatusOK])
	assert.Zero(t, statuses[http.StatusTooManyRequests])
	for _, w := range workers {
		_, cpu := NodeMetrics.GetFree(w.name)
		assert.Equal(t, 4.0, cpu)
	}
}

func TestNodeMetrics(t *testing.T) {
	c := &NodeMetricCache{metrics: make(map[string]*NodeMetric)}
	fun := &function.Function{Name: "f", MemoryMB: 100, CPUDemand: 1}
	free := func(memory int64, cpu float64) {
		t.Helper()
		m, f := c.GetFree("n")
		assert.Equal(t, memory, m)
		assert.InDelta(t, cpu, f, 1e-9)
	}
	m, f := c.GetFree("n") // nothing is known yet
	assert.Equal(t, AllMemoryAvailable, m)
	assert.True(t, f > 1000)

	c.Update("n", 1000, 1000, 10, 4, 4)
	first, second := c.Reserve("n", fun), c.Reserve("n", fun)
	free(800, 2)
	c.Update("n", 1000, 0, 11, 4, 0) // sent before the two requests arrived there
	free(800, 2)
	c.Update("n", 700, 0, 12, 1, 0) // they did, and there is another one, not ours
	free(700, 1)
	c.Release(first)
	c.Release(first)
	free(800, 2)
	c.Update("n", 0, 0, 5, 0, 0) // an old report
	free(800, 2)
	c.Release(second)
	c.Update("n", 1000, 0, 13, 4, 0)
	free(1000, 4)
	c.Update("n", 700, 0, 13, 1, 0) // of the same second, but older
	free(1000, 4)
	c.Release(nil)
}

// Nodes reply before they release the container, so the last report of a burst still includes
// its request: that must not keep a CPU busy until the next report.
func TestBurstsAfterPauses(t *testing.T) {
	workers, target := startCluster(t, 0)
	for i := 0; i < 5; i++ {
		statuses := invoke(t, target, 12, 10*time.Millisecond) // one request for each CPU
		assert.Equal(t, map[int]int{http.StatusOK: 12}, statuses)
		time.Sleep(20 * time.Millisecond)
	}
	checkSpread(t, workers)
}

func TestReportsAfterCompletion(t *testing.T) {
	c := &NodeMetricCache{metrics: make(map[string]*NodeMetric)}
	fun := &function.Function{Name: "f", MemoryMB: 100, CPUDemand: 1}
	c.Update("n", 1000, 1000, 10, 4, 4)
	c.Release(c.Reserve("n", fun))
	c.Update("n", 900, 0, 11, 3, 0) // the node has not released it yet
	_, cpu := c.GetFree("n")
	assert.Equal(t, 4.0, cpu)
	c.metrics["n"].completed[0].at = time.Now().Add(-2 * reportGrace)
	c.Update("n", 900, 0, 12, 3, 0) // by now it is the request of somebody else
	_, cpu = c.GetFree("n")
	assert.Equal(t, 3.0, cpu)
	assert.Empty(t, c.metrics["n"].completed)
}
