package scheduling

import (
	"fmt"
	"log"
	"math"
	"math/rand"
	"sync/atomic"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
)

// ProbabilisticPolicy decides at random, for every request, whether it stays
// on the node or is offloaded, to the remote area or to a peer in the area of
// the node (see edgeTargetFor), with the shares of its
// function, and possibly of its QoS class, set through the API (see SetShares),
// e.g. by a controller that computes them periodically. The requests that stay are served as by
// DefaultLocalPolicy, with its queue; those that find no room are offloaded to
// the remote area, if they can be, or dropped, as configured
// (config.SCHEDULING_PROBABILISTIC_FALLBACK).
//
// The class counts only for this choice: the node serves the requests that stay
// in the same way, whatever their class.
//
// A function without valid shares keeps all its requests: without a
// controller, only the fallback applies. A request that cannot be offloaded, or for
// which there is no node to offload to, stays on the node. So does one that a peer
// has offloaded here, unless it is dropped.
type ProbabilisticPolicy struct {
	DefaultLocalPolicy
	dropOverflow bool // the fallback is to drop, not to offload
}

// Shares of the requests of a function: those that stay on the node and those
// offloaded to the remote area and to the peers. The others, if any, are dropped.
type Shares struct {
	Function string `json:"function"`
	// Class is the QoS class they are for; nil: all those of the function
	// without shares of their own.
	Class *int64  `json:"class,omitempty"`
	Local float64 `json:"local"`
	Cloud float64 `json:"cloud"`
	Edge  float64 `json:"edge"`
}

// SharesUpdate replaces the shares of all the functions.
type SharesUpdate struct {
	Shares []Shares `json:"shares"`
	// TTL is how long the shares are valid (s); by default DefaultSharesTTL.
	TTL float64 `json:"ttl"`
}

// DefaultSharesTTL is in seconds.
const DefaultSharesTTL = 180

// rounding is the error allowed on a sum of shares that should be 1.
const rounding = 1e-6

// defaultObservations is the capacity of the observations with this policy.
const defaultObservations = 1 << 16

// functionClass identifies the requests that some shares are for.
type functionClass struct {
	function string
	class    int64
	others   bool // the classes without shares of their own (class is 0)
}

func (s *Shares) key() functionClass {
	if s.Class == nil {
		return functionClass{function: s.Function, others: true}
	}
	return functionClass{function: s.Function, class: *s.Class}
}

func (k functionClass) String() string {
	if k.others {
		return "function " + k.function
	}
	return fmt.Sprintf("function %s, class %d", k.function, k.class)
}

type shareTable struct {
	shares  map[functionClass]Shares
	expires time.Time
}

// The shares in use: replaced as a whole, so that no request sees half of an
// update. nil: the policy is not in use.
var currentShares atomic.Pointer[shareTable]

func (p *ProbabilisticPolicy) Init() {
	p.DefaultLocalPolicy.Init()
	fallback := config.GetString(config.SCHEDULING_PROBABILISTIC_FALLBACK, fallbackCloud)
	if err := p.setFallback(fallback); err != nil {
		log.Fatal(err)
	}
	log.Printf("Requests that find no room on the node: %s\n", fallback)
	EnableObservations(config.GetInt(config.SCHEDULER_OBSERVATIONS, defaultObservations))
	currentShares.Store(&shareTable{})
}

// Values of config.SCHEDULING_PROBABILISTIC_FALLBACK.
const (
	fallbackCloud = "cloud"
	fallbackDrop  = "drop"
)

func (p *ProbabilisticPolicy) setFallback(fallback string) error {
	if fallback != fallbackCloud && fallback != fallbackDrop {
		return fmt.Errorf("invalid %s: %q (it must be %q or %q)", config.SCHEDULING_PROBABILISTIC_FALLBACK,
			fallback, fallbackCloud, fallbackDrop)
	}
	p.dropOverflow = fallback == fallbackDrop
	return nil
}

// SharesEnabled tells whether the policy that uses the shares is active.
func SharesEnabled() bool {
	return currentShares.Load() != nil
}

// SetShares replaces the shares of all the functions, or none if the update is
// not valid. Those of the functions that it leaves out are removed.
func SetShares(u SharesUpdate) error {
	if !SharesEnabled() {
		return fmt.Errorf("the probabilistic scheduling policy is not in use")
	}
	if u.TTL == 0 {
		u.TTL = DefaultSharesTTL
	}
	const longest = 10 * 365 * 24 * 3600
	if !(u.TTL > 0 && u.TTL <= longest) { // false for NaN too
		return fmt.Errorf("invalid ttl: %v", u.TTL)
	}
	table := &shareTable{shares: make(map[functionClass]Shares, len(u.Shares)),
		expires: time.Now().Add(time.Duration(u.TTL * float64(time.Second)))}
	for _, s := range u.Shares {
		if s.Function == "" {
			return fmt.Errorf("shares without a function")
		}
		key := s.key()
		if _, ok := table.shares[key]; ok {
			return fmt.Errorf("%s: more than one entry", key)
		}
		if !(s.Local >= 0 && s.Cloud >= 0 && s.Edge >= 0 && s.Local+s.Cloud+s.Edge <= 1+rounding) {
			return fmt.Errorf("%s: local (%v), cloud (%v) and edge (%v) must be at least 0, and 1 at most together",
				key, s.Local, s.Cloud, s.Edge)
		}
		table.shares[key] = s
	}
	currentShares.Store(table)
	return nil
}

// GetShares returns the shares in use and for how long they are still valid;
// none if they have expired.
func GetShares() SharesUpdate {
	u := SharesUpdate{Shares: []Shares{}}
	t := currentShares.Load()
	if t == nil || !time.Now().Before(t.expires) {
		return u
	}
	for _, s := range t.shares {
		u.Shares = append(u.Shares, s)
	}
	u.TTL = math.Round(1000*time.Until(t.expires).Seconds()) / 1000
	return u
}

// choice is what the shares decide for a request.
type choice int

const (
	chooseDrop choice = iota
	chooseLocal
	chooseCloud
	chooseEdge
)

// choose draws what to do with a request of a function and QoS class.
func choose(function string, class int64) choice {
	t := currentShares.Load()
	if t == nil || !time.Now().Before(t.expires) {
		return chooseLocal
	}
	s, ok := t.shares[functionClass{function: function, class: class}]
	if !ok {
		s, ok = t.shares[functionClass{function: function, others: true}]
	}
	if !ok {
		return chooseLocal
	}
	x, total := rand.Float64(), s.Local+s.Cloud+s.Edge
	if total >= 1-rounding { // nothing is dropped: x must be below total
		x = min(x*total, math.Nextafter(total, 0))
	}
	switch {
	case x < s.Local:
		return chooseLocal
	case x < s.Local+s.Cloud:
		return chooseCloud
	case x < total:
		return chooseEdge
	default:
		return chooseDrop
	}
}

func (p *ProbabilisticPolicy) OnArrival(r *scheduledRequest) {
	toCloud := r.CanDoOffloading && cloudTargetFor(r.Fun) != nil
	switch choose(r.Fun.Name, r.Class) {
	case chooseDrop:
		dropRequest(r)
		return
	case chooseCloud:
		if toCloud {
			handleCloudOffload(r)
			return
		}
	case chooseEdge:
		if r.CanDoOffloading {
			if peer := edgeTargetFor(r.Fun); peer != nil {
				r.target = targetEdge
				handleOffload(r, peer.APIUrl())
				return
			}
		}
	}
	if p.serveLocally(r) {
		return
	}
	if toCloud && !p.dropOverflow {
		handleCloudOffload(r)
	} else {
		log.Printf("Dropping %s: no room on the node", r)
		dropRequest(r)
	}
}
