package node

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/instrument"
)

// enableInstrumentation turns instrumentation on for a test; the returned
// function turns it off and returns the event log.
func enableInstrumentation(t *testing.T) func() []map[string]any {
	t.Helper()
	path := filepath.Join(t.TempDir(), "events.jsonl")
	if err := instrument.Enable(path, instrument.Options{Locks: true}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instrument.Disable() })
	return func() []map[string]any {
		t.Helper()
		pendingDestroys.Wait()
		if err := instrument.Disable(); err != nil {
			t.Fatal(err)
		}
		lines, err := instrument.ReadLog(path)
		if err != nil {
			t.Fatal(err)
		}
		return lines
	}
}

// eventsOf returns the events of type typ.
func eventsOf(lines []map[string]any, typ string) []map[string]any {
	var out []map[string]any
	for _, l := range lines {
		if l["t"] == typ {
			out = append(out, l)
		}
	}
	return out
}

// A new container records how long each step of its creation took.
func TestCreationTiming(t *testing.T) {
	ff := setupNode(t, 512, 4)
	ff.CreateLatency = 3 * time.Millisecond
	ff.ReadyLatency = 2 * time.Millisecond
	stop := enableInstrumentation(t)

	f := testFunction("f", 128)
	c, warm, err := AcquireContainer(f, false)
	if err != nil || warm {
		t.Fatalf("cold start: warm=%v err=%v", warm, err)
	}
	ct := c.Creation
	if ct == nil {
		t.Fatal("no creation timing")
	}
	if ct.Create < 3e6 || ct.Ready < 2e6 || ct.Total < ct.Create+ct.Ready || ct.Start == 0 {
		t.Errorf("creation timing %+v", *ct)
	}

	lines := stop()
	ops := map[string]bool{}
	for _, e := range eventsOf(lines, "op") {
		ops[e["op"].(string)] = true
		if e["container"] != c.ID {
			t.Errorf("op on container %v, want %s", e["container"], c.ID)
		}
	}
	for _, op := range []string{"create", "start", "inspect", "ready"} {
		if !ops[op] {
			t.Errorf("no %s event: %v", op, ops)
		}
	}
	created := eventsOf(lines, "container")
	if len(created) != 1 || created[0]["event"] != "created" || created[0]["fn"] != "f" || created[0]["creation"] == nil {
		t.Errorf("container events %v", created)
	}
}

// Without instrumentation nothing is recorded.
func TestNoCreationTimingWhenOff(t *testing.T) {
	setupNode(t, 512, 4)
	c, _, err := AcquireContainer(testFunction("f", 128), false)
	if err != nil {
		t.Fatal(err)
	}
	if c.Creation != nil {
		t.Errorf("creation timing %+v with instrumentation off", *c.Creation)
	}
}

// Containers removed by the node are logged with the reason.
func TestContainerEvents(t *testing.T) {
	setupNode(t, 256, 4)
	stop := enableInstrumentation(t)
	fA := testFunction("a", 128)
	fB := testFunction("b", 256)

	ca, _, err := AcquireContainer(fA, false)
	if err != nil {
		t.Fatal(err)
	}
	HandleCompletion(ca, fA, false)           // idle
	cb, _, err := AcquireContainer(fB, false) // evicts ca
	if err != nil {
		t.Fatal(err)
	}
	HandleCompletion(cb, fB, true) // discarded: stale

	ca2, _, err := AcquireContainer(fA, false)
	if err != nil {
		t.Fatal(err)
	}
	HandleCompletion(ca2, fA, false)
	ca2.ExpirationTime = 0
	DeleteExpiredContainer() // expired

	ca3, _, err := AcquireContainer(fA, false)
	if err != nil {
		t.Fatal(err)
	}
	HandleCompletion(ca3, fA, false)
	InvalidateContainersFor("a", 0) // invalidated

	var got []string
	for _, e := range eventsOf(stop(), "container") {
		if e["event"] != "created" {
			got = append(got, fmt.Sprintf("%s %s %s", e["event"], e["container"], e["fn"]))
		}
	}
	want := []string{
		fmt.Sprintf("evicted %s a", ca.ID),
		fmt.Sprintf("stale %s b", cb.ID),
		fmt.Sprintf("expired %s a", ca2.ID),
		fmt.Sprintf("invalidated %s a", ca3.ID),
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("container events\n got %v\nwant %v", got, want)
	}
	checkAccounting(t)
}
