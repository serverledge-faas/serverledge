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

// ProbabilisticPolicy decides at random, for every request, whether it stays on
// the node or is offloaded, to the remote area or to a peer in the area of the
// node (see edgeTargetFor), with the shares of its function, and possibly of its
// QoS class, set through the API (see SetShares), e.g. by a controller that
// computes them periodically. The requests that stay are served as by
// DefaultLocalPolicy, with its queue.
//
// If what is chosen for a request is not possible, because there is no room on the
// node or no node to offload to, the fallback decides
// (config.SCHEDULING_PROBABILISTIC_FALLBACK): the request is offloaded to the
// remote area, if there is one (fallbackCloud), or dropped (fallbackDrop), or the
// choice is repeated among the other actions, in proportion to their shares
// (fallbackRedraw). If none of them is left, the request is dropped, unless it is
// for lack of room on the node: then it is offloaded to the remote area, if possible.
//
// A request that must not be offloaded, e.g. because a peer has offloaded it here,
// stays on the node when the choice is to offload it, if there is room for it; with
// fallbackRedraw, it is executed or dropped, in proportion to these two shares.
//
// The class counts only for this choice: the node serves the requests that stay
// in the same way, whatever their class. A function without valid shares keeps
// all its requests: without a controller, only the fallback applies.
type ProbabilisticPolicy struct {
	DefaultLocalPolicy
	fallback string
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
	// TTL is how long the shares are valid (s), or NoExpiration; by default (0)
	// DefaultSharesTTL.
	TTL float64 `json:"ttl"`
}

// DefaultSharesTTL is in seconds.
const DefaultSharesTTL = 180

// NoExpiration, as a TTL, keeps the shares until the next update.
const NoExpiration = -1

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
	forever bool // they do not expire
	expires time.Time
}

func (t *shareTable) valid() bool {
	return t != nil && (t.forever || time.Now().Before(t.expires))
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
	fallbackCloud  = "cloud"
	fallbackDrop   = "drop"
	fallbackRedraw = "redraw"
)

func (p *ProbabilisticPolicy) setFallback(fallback string) error {
	switch fallback {
	case fallbackCloud, fallbackDrop, fallbackRedraw:
		p.fallback = fallback
		return nil
	default:
		return fmt.Errorf("invalid %s: %q (it must be %q, %q or %q)", config.SCHEDULING_PROBABILISTIC_FALLBACK,
			fallback, fallbackCloud, fallbackDrop, fallbackRedraw)
	}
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
	forever := u.TTL == NoExpiration
	if !forever && !(u.TTL > 0 && u.TTL <= longest) { // false for NaN too
		return fmt.Errorf("invalid ttl: %v", u.TTL)
	}
	table := &shareTable{shares: make(map[functionClass]Shares, len(u.Shares)), forever: forever,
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
	if !t.valid() {
		return u
	}
	for _, s := range t.shares {
		u.Shares = append(u.Shares, s)
	}
	if t.forever {
		u.TTL = NoExpiration
		return u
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
	choices            // their number
	chooseNothing = -1 // no choice has a share
)

// odds are the shares by choice; their sum may be less than 1, if some choices
// have been excluded.
type odds [choices]float64

// oddsFor returns the shares in use for a function and QoS class.
func oddsFor(function string, class int64) odds {
	t := currentShares.Load()
	if !t.valid() {
		return odds{chooseLocal: 1}
	}
	s, ok := t.shares[functionClass{function: function, class: class}]
	if !ok {
		s, ok = t.shares[functionClass{function: function, others: true}]
	}
	if !ok {
		return odds{chooseLocal: 1}
	}
	o := odds{chooseLocal: s.Local, chooseCloud: s.Cloud, chooseEdge: s.Edge}
	if rest := 1 - (s.Local + s.Cloud + s.Edge); rest > rounding {
		o[chooseDrop] = rest
	}
	return o
}

// draw chooses at random, in proportion to the shares.
func (o *odds) draw() choice {
	total := 0.0
	for _, share := range o {
		total += share
	}
	x := rand.Float64() * total
	last := choice(chooseNothing)
	for c, share := range o {
		if share > 0 {
			last = choice(c) // also if x is not below the last one, for the rounding
			if x < share {
				break
			}
			x -= share
		}
	}
	return last
}

func (p *ProbabilisticPolicy) OnArrival(r *scheduledRequest) {
	o := oddsFor(r.Fun.Name, r.Class)
	c := o.draw()
	if p.try(r, c) || p.fallBack(r, c, &o) {
		return
	}
	log.Printf("Dropping %s: no room on the node, or no node to offload it to", r)
	dropRequest(r)
}

// fallBack finds something else to do with r, for which c is not possible, or
// returns false.
func (p *ProbabilisticPolicy) fallBack(r *scheduledRequest, c choice, o *odds) bool {
	if p.fallback == fallbackRedraw {
		noRoom := false
		for c != chooseNothing {
			noRoom = noRoom || c == chooseLocal
			o[c] = 0
			c = o.draw()
			if p.try(r, c) {
				return true
			}
		}
		return noRoom && p.try(r, chooseCloud)
	}
	if !r.CanDoOffloading {
		return c != chooseLocal && p.try(r, chooseLocal)
	}
	return p.fallback == fallbackCloud && p.try(r, chooseCloud)
}

// try does what c says with r, or returns false if it is not possible.
func (p *ProbabilisticPolicy) try(r *scheduledRequest, c choice) bool {
	switch c {
	case chooseDrop:
		dropRequest(r)
		return true
	case chooseLocal:
		return p.serveLocally(r)
	case chooseCloud:
		if r.CanDoOffloading && cloudTargetFor(r.Fun) != nil {
			handleCloudOffload(r)
			return true
		}
	case chooseEdge:
		if !r.CanDoOffloading {
			return false
		}
		if peer := edgeTargetFor(r.Fun); peer != nil {
			r.target = targetEdge
			handleOffload(r, peer.APIUrl())
			return true
		}
	}
	return false
}
