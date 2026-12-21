package workflow

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/cache"
)

// These tests are mostly useful with -race.

const nTasks = 20

func must(t *testing.T, w *Workflow, err error) *Workflow {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	w.Name = "w"
	return w
}

func builtChain(t *testing.T) *Workflow {
	b := NewBuilder()
	for i := 0; i < nTasks; i++ {
		b.AddPassNodeWithId("", fmt.Sprintf("t%d", i))
	}
	w, err := b.Build()
	return must(t, w, err)
}

func decoded(t *testing.T, w *Workflow) *Workflow {
	t.Helper()
	payload, err := json.Marshal(w)
	if err != nil {
		t.Fatal(err)
	}
	var d Workflow
	return must(t, &d, json.Unmarshal(payload, &d))
}

func decodedChain(t *testing.T) *Workflow {
	return decoded(t, builtChain(t))
}

// uninitializedChain returns a workflow whose predecessors have never been computed
func uninitializedChain(t *testing.T) *Workflow {
	w := builtChain(t)
	w.prevTasks = nil
	return w
}

var chains = map[string]func(*testing.T) *Workflow{
	"built":         builtChain,
	"decoded":       decodedChain,
	"uninitialized": uninitializedChain,
}

// use reads the predecessors as Invoke does, and checks that they are complete
func use(t *testing.T, w *Workflow) {
	last := TaskId(fmt.Sprintf("t%d", nTasks-1))
	if prev := w.GetPreviousTasks(w.End.Id); len(prev) != 1 || prev[0] != last {
		t.Errorf("wrong predecessors of the end task: %v", prev)
	}
	if w.IsTaskEligibleForExecution(w.End.Id, &Progress{Status: map[TaskId]TaskStatus{last: Pending}}) {
		t.Errorf("end task is eligible, but its predecessor is pending")
	}
}

// concurrently runs all the functions at the same time and waits for them
func concurrently(fs ...func()) {
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, f := range fs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			f()
		}()
	}
	close(start)
	wg.Wait()
}

func TestPrevTasksShared(t *testing.T) {
	for name, newChain := range chains {
		t.Run(name, func(t *testing.T) {
			for r := 0; r < 200; r++ {
				w := newChain(t)
				f := func() { use(t, w) }
				concurrently(f, f, f)
			}
		})
	}
}

// On a miss, the request uses the pointer stored in the cache; on a hit, it uses a shallow copy.
func TestPrevTasksCacheMissThenHits(t *testing.T) {
	for name, newChain := range chains {
		t.Run(name, func(t *testing.T) {
			for r := 0; r < 200; r++ {
				w := newChain(t)
				cache.GetCacheInstance().Set(w.Name, w, cache.DefaultExp)
				miss := func() { use(t, w) }
				hit := func() {
					c, ok := getFromCache(w.Name)
					if !ok {
						t.Error("workflow not in cache")
						return
					}
					use(t, c)
				}
				concurrently(miss, hit, hit, hit)
			}
			cache.GetCacheInstance().Delete("w")
		})
	}
}

// Building chains the tasks of the branches again, so the predecessors must reflect the final workflow.
func TestPrevTasksInitialized(t *testing.T) {
	pass := func(id string) (*Workflow, error) { return NewBuilder().AddPassNodeWithId("", id).Build() }
	b1, _ := pass("b1")
	b2, _ := pass("b2")
	parallel, err := NewBuilder().AddParallelNode([]*Workflow{b1, b2}, "p").AddPassNodeWithId("", "join").Build()
	must(t, parallel, err)
	choice, err := NewBuilder().AddPassNodeWithId("", "first").
		AddChoiceNode(NewConstCondition(false), NewConstCondition(true), NewConstCondition(true)).
		NextBranch(pass("c1")).
		NextBranch(pass("c2")).
		EndChoiceAndBuild()
	must(t, choice, err)
	empty, err := CreateEmptyWorkflow()
	must(t, empty, err)

	for name, w := range map[string]*Workflow{"chain": builtChain(t), "parallel": parallel, "choice": choice, "empty": empty} {
		for source, w := range map[string]*Workflow{"built": w, "decoded": decoded(t, w)} {
			if w.prevTasks == nil {
				t.Errorf("%s %s: predecessors not computed", source, name)
			}
			if expected := w.computePreviousTasks(); !reflect.DeepEqual(expected, w.prevTasks) {
				t.Errorf("%s %s: expected %v, found %v", source, name, expected, w.prevTasks)
			}
		}
	}

	if prev := parallel.GetPreviousTasks("join"); len(prev) != 2 {
		t.Errorf("wrong predecessors of the join task: %v", prev)
	}
	if prev := choice.GetPreviousTasks(choice.End.Id); len(prev) != 3 { // c1, c2 and the choice task
		t.Errorf("wrong predecessors of the end task: %v", prev)
	}
}

// Deletion requests are decoded as workflows, but only have a name.
func TestDecodeNameOnly(t *testing.T) {
	payload, err := json.Marshal(Workflow{Name: "w"})
	if err != nil {
		t.Fatal(err)
	}
	var w Workflow
	if err = json.Unmarshal(payload, &w); err != nil || w.Name != "w" {
		t.Fatalf("could not decode %s: %v", payload, err)
	}
}

func TestDecodeMissingNextTask(t *testing.T) {
	src := builtChain(t)
	delete(src.Tasks, "t3")
	w := decoded(t, src)
	if prev := w.GetPreviousTasks("t2"); len(prev) != 1 || prev[0] != "t1" {
		t.Errorf("wrong predecessors: %v", prev)
	}
}

// Tasks reachable through many paths must be visited once, or the time is exponential in the number of fan-ins.
func TestPrevTasksManyFanIns(t *testing.T) {
	b := NewBuilder()
	for i := 0; i < 40; i++ {
		b1, _ := NewBuilder().AddPassNode("").Build()
		b2, _ := NewBuilder().AddPassNode("").Build()
		b.AddParallelNode([]*Workflow{b1, b2}, fmt.Sprintf("p%d", i))
	}
	w, err := b.Build()
	must(t, w, err)
	if prev := w.GetPreviousTasks("p39"); len(prev) != 2 {
		t.Errorf("wrong predecessors: %v", prev)
	}
}
