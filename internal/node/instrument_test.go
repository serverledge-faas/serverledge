package node

import (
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
