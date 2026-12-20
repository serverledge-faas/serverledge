package instrument

import (
	"sync"
	"time"
)

// LockEvent: a lock was held. Ts is when it was acquired; Wait is the time
// spent waiting for it, Hold the time it was held (ns).
type LockEvent struct {
	T    string `json:"t"` // "lock"
	Ts   int64  `json:"ts"`
	Lock string `json:"lock"` // which lock, e.g. "resources", "policy"
	Mode string `json:"mode"` // "w" (exclusive) or "r" (shared)
	Site string `json:"site"` // the code that took it
	Wait int64  `json:"wait"`
	Hold int64  `json:"hold"`
}

// Held is a lock taken with Lock or RLock; release it with its Unlock.
type Held struct {
	l      sync.Locker
	rw     *sync.RWMutex // set for a shared lock
	name   string
	site   string
	t0, t1 time.Time // zero unless lock events are recorded
}

// Lock acquires l. With instrumentation (and lock events) on, the returned
// Held's Unlock emits a LockEvent, after releasing the lock. name says which
// lock it is, site which code takes it.
//
//	defer instrument.Lock(&mu, "resources", "acquireWarm").Unlock()
func Lock(l sync.Locker, name, site string) Held {
	h := Held{l: l, name: name, site: site}
	if lockEvents() {
		h.t0 = time.Now()
		l.Lock()
		h.t1 = time.Now()
		return h
	}
	l.Lock()
	return h
}

// RLock is Lock for the shared side of a sync.RWMutex.
func RLock(l *sync.RWMutex, name, site string) Held {
	h := Held{rw: l, name: name, site: site}
	if lockEvents() {
		h.t0 = time.Now()
		l.RLock()
		h.t1 = time.Now()
		return h
	}
	l.RLock()
	return h
}

// Unlock releases the lock.
func (h Held) Unlock() {
	if h.t1.IsZero() {
		if h.rw != nil {
			h.rw.RUnlock()
		} else {
			h.l.Unlock()
		}
		return
	}
	t2 := time.Now()
	mode := "w"
	if h.rw != nil {
		h.rw.RUnlock()
		mode = "r"
	} else {
		h.l.Unlock()
	}
	Emit(LockEvent{T: "lock", Ts: Stamp(h.t1), Lock: h.name, Mode: mode, Site: h.site,
		Wait: h.t1.Sub(h.t0).Nanoseconds(), Hold: t2.Sub(h.t1).Nanoseconds()})
}

// OpEvent: an operation on a container (a Docker call, or the readiness
// probe). Ts is when it started; Dur its duration (ns).
type OpEvent struct {
	T         string `json:"t"`  // "op"
	Ts        int64  `json:"ts"` // start
	Op        string `json:"op"` // image_check, pull, create, copy, start, inspect, ready, remove
	Container string `json:"container,omitempty"`
	Dur       int64  `json:"dur"`
	Err       string `json:"err,omitempty"`
}

// Span times an operation: start it with StartOp, and call End when the
// operation is over.
type Span struct {
	op        string
	container string
	t0        time.Time // zero if instrumentation is off
}

// StartOp starts timing an operation on a container (the container may be
// empty, e.g. before its creation).
func StartOp(op, container string) Span {
	if !Enabled() {
		return Span{}
	}
	return Span{op: op, container: container, t0: time.Now()}
}

// End emits the OpEvent of the operation, which failed if err is not nil,
// and returns its duration in ns (0 if instrumentation is off).
func (s Span) End(err error) int64 {
	if s.t0.IsZero() {
		return 0
	}
	d := time.Since(s.t0).Nanoseconds()
	ev := OpEvent{T: "op", Ts: Stamp(s.t0), Op: s.op, Container: s.container, Dur: d}
	if err != nil {
		ev.Err = err.Error()
	}
	Emit(ev)
	return d
}

// EndFor is End for an operation that created the container id.
func (s Span) EndFor(id string, err error) int64 {
	s.container = id
	return s.End(err)
}

// ContainerEvent: a change in a container's life: created, evicted (to free
// memory), expired (keep-alive), stale (removed instead of becoming idle:
// broken or outdated), invalidated (function updated or deleted).
type ContainerEvent struct {
	T         string          `json:"t"` // "container"
	Ts        int64           `json:"ts"`
	Event     string          `json:"event"`
	Container string          `json:"container"`
	Function  string          `json:"fn,omitempty"`
	MemoryMB  int64           `json:"memory_mb,omitempty"`
	Creation  *CreationTiming `json:"creation,omitempty"` // for created
}

// ContainerChange emits a ContainerEvent (if instrumentation is on).
func ContainerChange(event, container, function string, memoryMB int64) {
	if Enabled() {
		Emit(ContainerEvent{T: "container", Ts: Now(), Event: event, Container: container, Function: function,
			MemoryMB: memoryMB})
	}
}

// CreationTiming describes the creation of a container: when it started,
// and how long each step took (ns). Steps that did not run are 0.
type CreationTiming struct {
	Start   int64 `json:"start"`
	Create  int64 `json:"create"`  // docker create (with the image check, and a pull if needed)
	Copy    int64 `json:"copy"`    // copy of the function code
	StartOp int64 `json:"start_c"` // docker start
	Inspect int64 `json:"inspect"` // address lookup
	Ready   int64 `json:"ready"`   // until the executor accepts connections
	Total   int64 `json:"total"`
}

// RequestTiming follows a request through a node. Times are Unix ns on the
// instrumentation clock (see Now); 0 means that the step did not happen.
type RequestTiming struct {
	Arrival  int64 `json:"arrival"`            // the node received the request
	Enqueued int64 `json:"enqueued,omitempty"` // put in the queue
	Dequeued int64 `json:"dequeued,omitempty"` // taken from the queue
	// Acquired: a warm container was taken, or the resources for a new one
	// reserved.
	Acquired  int64 `json:"acquired,omitempty"`
	Ready     int64 `json:"ready,omitempty"` // the container is ready (= Acquired if warm)
	ExecStart int64 `json:"exec_start,omitempty"`
	ExecEnd   int64 `json:"exec_end,omitempty"`
	// Container serving the request.
	Container string `json:"container,omitempty"`
	// Evicted: idle containers removed to make room for this request's.
	Evicted  int             `json:"evicted,omitempty"`
	Creation *CreationTiming `json:"creation,omitempty"` // for a cold start
}

// RequestEvent: a request finished: executed, dropped, failed (error), or
// offloaded.
type RequestEvent struct {
	T        string         `json:"t"` // "request"
	Ts       int64          `json:"ts"`
	Request  string         `json:"req"`
	Function string         `json:"fn"`
	Outcome  string         `json:"outcome"`
	Warm     bool           `json:"warm,omitempty"`
	Error    string         `json:"err,omitempty"`
	Timing   *RequestTiming `json:"timing,omitempty"`
}
