// Package instrument records what happens inside a node, for performance
// studies: per-request timestamps (returned in the execution report) and a
// node event log, one JSON object per line, with lock wait and hold times,
// container operations and their latencies, and one line per request.
//
// Instrumentation is off unless Enable is called (configuration key
// instrumentation.enabled). When it is off, every function of this package
// returns at once, and the lock helpers only lock and unlock.
//
// Events are handed to a background writer through a buffered channel: Emit
// never blocks, and never does I/O on the caller's goroutine. If the buffer
// is full the event is dropped and counted; the count is written in the last
// line of the log.
package instrument

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

var enabled, locks atomic.Bool

// Enabled reports whether instrumentation is on.
func Enabled() bool {
	return enabled.Load()
}

// lockEvents reports whether lock events are recorded.
func lockEvents() bool {
	return locks.Load()
}

// Options of the event log.
type Options struct {
	// Locks: record a LockEvent for every acquisition of the node's locks.
	Locks bool
	// Start: extra fields of the first line (start).
	Start map[string]any
}

// The clock: wall-clock Unix nanoseconds, advanced with the monotonic clock
// from a base taken once, so that differences between timestamps are not
// affected by clock adjustments (NTP) during a run.
var (
	baseTime = time.Now()
	baseWall = baseTime.UnixNano()
)

// Now returns the current time in Unix nanoseconds (see Stamp).
func Now() int64 {
	return Stamp(time.Now())
}

// Stamp converts t, taken with time.Now in this process, to Unix
// nanoseconds on the instrumentation clock.
func Stamp(t time.Time) int64 {
	return baseWall + t.Sub(baseTime).Nanoseconds()
}

// bufferSize is the capacity of the event channel (a variable for tests).
var bufferSize = 1 << 16

type writer struct {
	mu      sync.RWMutex // Emit holds it for reading; Close for writing
	closed  bool
	ch      chan any
	done    chan struct{}
	dropped atomic.Int64
	file    *os.File
	err     error // first write error
}

var current atomic.Pointer[writer]

// Enable turns instrumentation on and starts writing the event log to path
// (truncated). The first line describes the process (start).
func Enable(path string, opts Options) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("instrumentation: cannot open the event log: %w", err)
	}
	w := &writer{ch: make(chan any, bufferSize), done: make(chan struct{}), file: f}
	if old := current.Swap(w); old != nil {
		old.close()
	}
	go w.run()
	locks.Store(opts.Locks)
	enabled.Store(true)
	ev := map[string]any{"t": "start", "ts": Now(), "pid": os.Getpid(), "locks": opts.Locks}
	for k, v := range opts.Start {
		ev[k] = v
	}
	w.emit(ev)
	return nil
}

// Disable turns instrumentation off and closes the event log, after writing
// the events still buffered and a last line (stop) with the number of events
// dropped. It returns the first write error, if any.
func Disable() error {
	enabled.Store(false)
	locks.Store(false)
	w := current.Swap(nil)
	if w == nil {
		return nil
	}
	return w.close()
}

// Emit hands an event to the writer. ev must encode as a JSON object; by
// convention its field "t" is the event type and "ts" its time (Now).
func Emit(ev any) {
	if w := current.Load(); w != nil {
		w.emit(ev)
	}
}

func (w *writer) emit(ev any) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return
	}
	select {
	case w.ch <- ev:
	default:
		w.dropped.Add(1)
	}
}

func (w *writer) run() {
	defer close(w.done)
	bw := bufio.NewWriterSize(w.file, 1<<16)
	enc := json.NewEncoder(bw)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	write := func(ev any) {
		if err := enc.Encode(ev); err != nil && w.err == nil {
			w.err = err
		}
	}
	for {
		select {
		case ev, ok := <-w.ch:
			if !ok {
				write(map[string]any{"t": "stop", "ts": Now(), "dropped": w.dropped.Load()})
				if err := bw.Flush(); err != nil && w.err == nil {
					w.err = err
				}
				return
			}
			write(ev)
		case <-ticker.C:
			if err := bw.Flush(); err != nil && w.err == nil {
				w.err = err
			}
		}
	}
}

func (w *writer) close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	close(w.ch)
	w.mu.Unlock()
	<-w.done
	if err := w.file.Close(); err != nil && w.err == nil {
		w.err = err
	}
	return w.err
}

// Dropped returns the number of events dropped so far because the buffer was
// full.
func Dropped() int64 {
	if w := current.Load(); w != nil {
		return w.dropped.Load()
	}
	return 0
}

// ReadLog decodes an event log (e.g., in tests).
func ReadLog(path string) ([]map[string]any, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []map[string]any
	dec := json.NewDecoder(f)
	for {
		var m map[string]any
		if err := dec.Decode(&m); err == io.EOF {
			return out, nil
		} else if err != nil {
			return out, err
		}
		out = append(out, m)
	}
}
