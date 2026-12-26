package scheduling

import (
	"sync"
	"sync/atomic"

	"github.com/serverledge-faas/serverledge/internal/instrument"
)

// Observations of the recent requests, for a controller outside the node (see
// ProbabilisticPolicy): the arrivals, whatever is decided for them, and how
// the requests ended. Times are Unix ns on the clock of package instrument,
// which does not need to be on.

// ObservedArrival is the arrival of a request.
type ObservedArrival struct {
	Function string `json:"function"`
	Class    int64  `json:"class"`
	Time     int64  `json:"time"`
}

// ObservedCompletion is the end of a request. For one executed on this node
// the queueing time is Acquired-Arrival, that of the cold start Ready-Acquired
// and that of the execution ExecEnd-ExecStart; for an offloaded one, Duration,
// InitTime and Latency (s) are what the remote node reported, with the rest of
// the time spent. Steps that did not happen are 0.
type ObservedCompletion struct {
	Function  string  `json:"function"`
	Class     int64   `json:"class"`
	Outcome   string  `json:"outcome"`          // executed, offloaded, dropped, failed
	Target    string  `json:"target,omitempty"` // of an offloaded one: cloud or edge
	Failed    bool    `json:"failed,omitempty"` // no result, also if offloaded
	Warm      bool    `json:"warm,omitempty"`
	Arrival   int64   `json:"arrival"`
	Acquired  int64   `json:"acquired,omitempty"`
	Ready     int64   `json:"ready,omitempty"`
	ExecStart int64   `json:"exec_start,omitempty"`
	ExecEnd   int64   `json:"exec_end,omitempty"`
	Duration  float64 `json:"duration,omitempty"`
	InitTime  float64 `json:"init_time,omitempty"`
	Latency   float64 `json:"latency,omitempty"`
}

// Observations are the events numbered from Since (included) to Next
// (excluded). To read everything once, ask for those since the last Next; if
// Since is higher than asked, the events between were overwritten. The numbers
// restart, with another Epoch, when the node does.
type Observations struct {
	Epoch       int64                `json:"epoch"`
	Now         int64                `json:"now"`
	Since       uint64               `json:"since"`
	Next        uint64               `json:"next"`
	Arrivals    []ObservedArrival    `json:"arrivals"`
	Completions []ObservedCompletion `json:"completions"`
}

// observer keeps the last events in a ring: event number n is at n modulo the
// capacity.
type observer struct {
	mu       sync.Mutex
	epoch    int64
	capacity int
	next     uint64
	events   []any // ObservedArrival or ObservedCompletion
}

var observing atomic.Pointer[observer] // nil: off

// EnableObservations starts recording the last capacity events, dropping those
// recorded so far; 0 turns it off.
func EnableObservations(capacity int) {
	if capacity <= 0 {
		observing.Store(nil)
		return
	}
	observing.Store(&observer{epoch: instrument.Now(), capacity: capacity})
}

func (o *observer) add(event any) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.events) < o.capacity {
		o.events = append(o.events, event)
	} else {
		o.events[o.next%uint64(o.capacity)] = event
	}
	o.next++
}

// GetObservations returns the events since number since that are still
// available, or false if they are not recorded.
func GetObservations(since uint64) (Observations, bool) {
	o := observing.Load()
	if o == nil {
		return Observations{}, false
	}
	o.mu.Lock()
	first := o.next - uint64(len(o.events))
	since = min(max(since, first), o.next)
	events := make([]any, 0, o.next-since)
	for n := since; n < o.next; n++ {
		events = append(events, o.events[n%uint64(o.capacity)])
	}
	res := Observations{Epoch: o.epoch, Now: instrument.Now(), Since: since, Next: o.next,
		Arrivals: []ObservedArrival{}, Completions: []ObservedCompletion{}}
	o.mu.Unlock()

	for _, e := range events {
		switch e := e.(type) {
		case ObservedArrival:
			res.Arrivals = append(res.Arrivals, e)
		case ObservedCompletion:
			res.Completions = append(res.Completions, e)
		}
	}
	return res, true
}

func observeArrival(r *scheduledRequest) {
	if o := observing.Load(); o != nil {
		o.add(ObservedArrival{Function: r.Fun.Name, Class: r.Class, Time: instrument.Stamp(r.Arrival)})
	}
}

func observeCompletion(r *scheduledRequest, outcome string, err error) {
	o := observing.Load()
	if o == nil {
		return
	}
	c := ObservedCompletion{Function: r.Fun.Name, Class: r.Class, Outcome: outcome, Failed: err != nil,
		Arrival: instrument.Stamp(r.Arrival)}
	if outcome == "offloaded" {
		c.Target = r.target
		c.Warm, c.Duration, c.InitTime, c.Latency = r.IsWarmStart, r.Duration, r.InitTime, r.OffloadLatency
	} else if t := r.Timing; t != nil {
		c.Warm = t.Acquired != 0 && t.Acquired == t.Ready
		c.Acquired, c.Ready, c.ExecStart, c.ExecEnd = t.Acquired, t.Ready, t.ExecStart, t.ExecEnd
	}
	o.add(c)
}
