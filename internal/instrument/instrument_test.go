package instrument

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// readLog returns the lines of an event log, decoded.
func readLog(t *testing.T, path string) []map[string]any {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []map[string]any
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("line %q: %v", sc.Text(), err)
		}
		out = append(out, m)
	}
	return out
}

func enable(t *testing.T, opts Options) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "events.jsonl")
	if err := Enable(path, opts); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = Disable() })
	return path
}

func TestOffByDefault(t *testing.T) {
	if Enabled() {
		t.Fatal("instrumentation should be off")
	}
	var mu sync.Mutex
	h := Lock(&mu, "m", "test")
	if !h.t1.IsZero() {
		t.Error("a lock is timed with instrumentation off")
	}
	h.Unlock()
	if d := StartOp("create", "").End(nil); d != 0 {
		t.Errorf("an operation is timed with instrumentation off: %d", d)
	}
	Emit(map[string]any{"t": "x"}) // no writer: ignored
	if err := Disable(); err != nil {
		t.Fatal(err)
	}
}

func TestEventLog(t *testing.T) {
	path := enable(t, Options{Locks: true, Start: map[string]any{"node": "n1"}})

	var mu sync.Mutex
	h := Lock(&mu, "resources", "here")
	time.Sleep(2 * time.Millisecond)
	h.Unlock()
	var rw sync.RWMutex
	RLock(&rw, "resources", "status").Unlock()
	if d := StartOp("create", "").EndFor("c1", nil); d <= 0 {
		t.Errorf("operation duration %d", d)
	}
	StartOp("remove", "c1").End(errors.New("boom"))
	ContainerChange("evicted", "c1", "f", 128)

	if err := Disable(); err != nil {
		t.Fatal(err)
	}
	if Enabled() {
		t.Fatal("still enabled")
	}
	lines := readLog(t, path)
	types := []string{}
	for _, l := range lines {
		types = append(types, l["t"].(string))
	}
	want := []string{"start", "lock", "lock", "op", "op", "container", "stop"}
	if len(types) != len(want) {
		t.Fatalf("events %v, want %v", types, want)
	}
	for i := range want {
		if types[i] != want[i] {
			t.Fatalf("events %v, want %v", types, want)
		}
	}
	if lines[0]["node"] != "n1" || lines[0]["locks"] != true {
		t.Errorf("start line %v", lines[0])
	}
	if l := lines[1]; l["lock"] != "resources" || l["site"] != "here" || l["mode"] != "w" || l["hold"].(float64) < 2e6 {
		t.Errorf("lock event %v", l)
	}
	if lines[2]["mode"] != "r" {
		t.Errorf("shared lock event %v", lines[2])
	}
	if l := lines[3]; l["op"] != "create" || l["container"] != "c1" {
		t.Errorf("op event %v", l)
	}
	if lines[4]["err"] != "boom" {
		t.Errorf("failed op event %v", lines[4])
	}
	if l := lines[5]; l["event"] != "evicted" || l["memory_mb"].(float64) != 128 {
		t.Errorf("container event %v", l)
	}
	if lines[6]["dropped"].(float64) != 0 {
		t.Errorf("stop line %v", lines[6])
	}
	// Timestamps are Unix ns, close to now.
	if ts := int64(lines[1]["ts"].(float64)); time.Since(time.Unix(0, ts)) > time.Minute {
		t.Errorf("lock timestamp %d is not recent", ts)
	}
}

func TestLockEventsCanBeOff(t *testing.T) {
	path := enable(t, Options{Locks: false})
	var mu sync.Mutex
	Lock(&mu, "resources", "here").Unlock()
	StartOp("create", "c1").End(nil)
	_ = Disable()
	for _, l := range readLog(t, path) {
		if l["t"] == "lock" {
			t.Fatalf("lock event with Locks off: %v", l)
		}
	}
}

// A full buffer drops events (Emit never blocks), and the stop line counts
// them.
func TestFullBufferDropsEvents(t *testing.T) {
	old := bufferSize
	bufferSize = 1
	t.Cleanup(func() { bufferSize = old })
	path := enable(t, Options{})
	const n = 10000
	for i := 0; i < n; i++ {
		Emit(map[string]any{"t": "x", "i": i})
	}
	dropped := Dropped()
	_ = Disable()
	lines := readLog(t, path)
	stop := lines[len(lines)-1]
	if stop["t"] != "stop" || int64(stop["dropped"].(float64)) != dropped {
		t.Fatalf("stop line %v, dropped %d", stop, dropped)
	}
	if got := int64(len(lines)-2) + dropped; got != n { // minus start and stop
		t.Errorf("%d written + %d dropped, want %d events", len(lines)-2, dropped, n)
	}
	if dropped == 0 {
		t.Error("expected drops with a buffer of 1")
	}
}

// Emit may race with Disable: no panic (send on a closed channel), and no
// event after the stop line.
func TestEmitDuringDisable(t *testing.T) {
	path := enable(t, Options{Locks: true})
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var mu sync.Mutex
			for {
				select {
				case <-stop:
					return
				default:
					Lock(&mu, "m", "loop").Unlock()
				}
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	if err := Disable(); err != nil {
		t.Fatal(err)
	}
	close(stop)
	wg.Wait()
	lines := readLog(t, path)
	if lines[len(lines)-1]["t"] != "stop" {
		t.Fatalf("last line %v", lines[len(lines)-1])
	}
}

// Timestamps follow the monotonic clock: differences match durations.
func TestStamp(t *testing.T) {
	t0 := time.Now()
	t1 := t0.Add(1500 * time.Microsecond)
	if d := Stamp(t1) - Stamp(t0); d != 1500000 {
		t.Errorf("difference %d ns, want 1500000", d)
	}
}
