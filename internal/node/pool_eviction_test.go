package node

import (
	"fmt"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
)

// use runs one request of f on a warm container, which becomes the most
// recently used one, and returns the container.
func use(t *testing.T, f *function.Function) *container.Container {
	t.Helper()
	c, warm, err := AcquireContainer(f, false)
	if err != nil || !warm {
		t.Fatalf("no warm start for %s: warm=%v err=%v", f.Name, warm, err)
	}
	HandleCompletion(c, f, false)
	return c
}

// The function whose container is evicted must depend on when the containers
// were used, not on the order in which the functions are stored.
func TestEvictionLeastRecentlyUsedFirst(t *testing.T) {
	names := []string{"a", "b", "c"}
	for oldest := range names {
		for rep := 0; rep < 20; rep++ { // the iteration order of a map changes
			t.Run(fmt.Sprintf("%s-%d", names[oldest], rep), func(t *testing.T) {
				setupNode(t, 3*128, 4)
				funs := make([]*function.Function, len(names))
				for i, n := range names {
					funs[i] = testFunction(n, 128)
					if _, err := PrewarmInstances(funs[i], 1, false); err != nil {
						t.Fatal(err)
					}
				}
				for i := range funs {
					use(t, funs[(oldest+i)%len(funs)])
				}
				if _, _, err := AcquireContainer(testFunction("new", 128), false); err != nil {
					t.Fatal(err)
				}
				for i, n := range names {
					want := 1
					if i == oldest {
						want = 0
					}
					if got := len(LocalResources.containerPools[n].idle); got != want {
						t.Errorf("%s has %d idle containers, want %d", n, got, want)
					}
				}
				checkAccounting(t)
			})
		}
	}
}

// An eviction must not change the order of the containers left: they are still
// reused from the most recently used one, and evicted from the oldest one.
func TestEvictionKeepsIdleOrder(t *testing.T) {
	setupNode(t, 4*128, 4)
	fA := testFunction("a", 128)
	var conts []*container.Container
	for i := 0; i < 4; i++ {
		c, _, err := AcquireContainer(fA, false)
		if err != nil {
			t.Fatal(err)
		}
		conts = append(conts, c)
	}
	for _, c := range conts {
		HandleCompletion(c, fA, false)
	}
	for evicted := 1; evicted <= 2; evicted++ {
		if _, _, err := AcquireContainer(testFunction("b", 128), false); err != nil {
			t.Fatal(err)
		}
		idle := LocalResources.containerPools["a"].idle
		if len(idle) != 4-evicted {
			t.Fatalf("%d idle containers after %d evictions", len(idle), evicted)
		}
		for i, c := range idle {
			if c != conts[evicted+i] {
				t.Errorf("after %d evictions, idle[%d] is not the expected container", evicted, i)
			}
		}
	}
	if c := use(t, fA); c != conts[3] {
		t.Errorf("reused container is not the most recently used one")
	}
	checkAccounting(t)
}
