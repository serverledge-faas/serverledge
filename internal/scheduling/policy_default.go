package scheduling

import (
	"errors"
	"log"
	"sync"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/instrument"
	"github.com/serverledge-faas/serverledge/internal/node"
)

// DefaultLocalPolicy can be used on single node deployments. Directly executes the function locally, or drops the request if there aren't enough resources.
//
// The embedded mutex serializes arrivals with completions: the scheduler holds
// it while releasing a container and calling OnCompletion (see
// handleCompletion), and OnArrival holds it while deciding. Hence:
//   - an arrival cannot grab a container released by a completion before the
//     queued requests have been served;
//   - an arrival that finds no resources is enqueued before any later
//     completion looks at the queue (no lost wakeup).
//
// Arrivals may still be served immediately when the queue is not empty, if the
// requests at the head of the queue cannot start (e.g., they need more memory).
// No Docker operation runs while the mutex is held.
type DefaultLocalPolicy struct {
	sync.Mutex
	queue queue // protected by the mutex
}

func (p *DefaultLocalPolicy) Init() {
	queueCapacity := config.GetInt(config.SCHEDULER_QUEUE_CAPACITY, 0)
	if queueCapacity > 0 {
		log.Printf("Configured queue with capacity %d\n", queueCapacity)
		p.queue = newFIFOQueue(queueCapacity)
	} else {
		p.queue = nil
	}
}

// OnCompletion serves queued requests, in order, while the one at the head of
// the queue can start. It must be called with the policy mutex held.
func (p *DefaultLocalPolicy) OnCompletion(_ *function.Function, _ *function.ExecutionReport) {
	p.dispatchQueued()
}

// dispatchQueued serves queued requests, in order, while the one at the head
// of the queue can start. It must be called with the policy mutex held.
func (p *DefaultLocalPolicy) dispatchQueued() {
	if p.queue == nil {
		return
	}

	for !p.queue.isEmpty() {
		req := p.queue.front()

		cont, _, err := node.AcquireContainer(req.Fun, true)
		if err == nil {
			p.queue.dequeue()
			if t := req.Timing; t != nil {
				t.Dequeued = instrument.Now()
				t.Acquired, t.Ready = t.Dequeued, t.Dequeued
			}
			log.Printf("[%s] Exec warm from the queue (length=%d)\n", req, p.queue.len())
			execLocally(req, cont, true)
			continue
		}

		if errors.Is(err, node.NoWarmFoundErr) {
			ok, evicted := node.AcquireResourcesEvicting(req.Fun, false)
			if !ok {
				return
			}
			log.Printf("[%s] Cold start from the queue\n", req)
			p.queue.dequeue()
			if t := req.Timing; t != nil {
				t.Dequeued = instrument.Now()
				t.Acquired = t.Dequeued
				t.Evicted = evicted
			}

			// This avoids blocking the thread during the cold
			// start, but also allows us to check for resource
			// availability before dequeueing
			node.NewContainerWithAcquiredResourcesAsync(req.Fun, func(c *container.Container) {
				if t := req.Timing; t != nil {
					t.Ready = instrument.Now()
				}
				execLocally(req, c, false)
			}, func(e error) {
				dropRequest(req)
				// The resources have been released: other queued
				// requests may use them now.
				h := instrument.Lock(p, "policy", "cold_failed_queued")
				p.dispatchQueued()
				h.Unlock()
			})
		} else if errors.Is(err, node.OutOfResourcesErr) {
			return
		} else {
			// other error
			log.Printf("%v", err)
			p.queue.dequeue()
			dropRequest(req)
		}
	}
}

// OnArrival for default policy is executed every time a function is invoked, before invoking the function
func (p *DefaultLocalPolicy) OnArrival(r *scheduledRequest) {
	if !p.serveLocally(r) {
		dropRequest(r) // in this policy there is no offloading
	}
}

// serveLocally executes r on this node, now or later (from the queue). It
// returns false, without any decision on r, if this is not possible: there is
// no room, neither in the queue, or the node cannot run the function.
func (p *DefaultLocalPolicy) serveLocally(r *scheduledRequest) bool {

	if !canRunHere(r.Fun) {
		log.Printf("%s supports %v (sandbox: %q), we are on %v (Firecracker: %t)", r.Fun.Name, r.Fun.SupportedArchs,
			r.Fun.Sandbox, node.LocalNode.Arch, node.LocalNode.Firecracker)
		return false
	}

	h := instrument.Lock(p, "policy", "arrival")
	cont, _, err := node.AcquireContainer(r.Fun, true)
	if err == nil {
		h.Unlock()
		if t := r.Timing; t != nil {
			t.Acquired = instrument.Now()
			t.Ready = t.Acquired
		}
		execLocally(r, cont, true)
		return true
	}

	if errors.Is(err, node.NoWarmFoundErr) {
		if ok, evicted := node.AcquireResourcesEvicting(r.Fun, false); ok {
			// Resources are reserved: create the container without
			// holding the mutex.
			h.Unlock()
			if t := r.Timing; t != nil {
				t.Acquired = instrument.Now()
				t.Evicted = evicted
			}
			p.coldStart(r)
			return true
		}
	} else if !errors.Is(err, node.OutOfResourcesErr) {
		// other error
		h.Unlock()
		log.Printf("%v", err)
		return false
	}

	log.Printf("No enough resources to execute %s. Available res: %s\n", r.Fun, &node.LocalResources)

	// enqueue if possible
	if p.queue != nil && p.queue.enqueue(r) {
		if t := r.Timing; t != nil {
			t.Enqueued = instrument.Now() // before any dequeue: we hold the mutex
		}
		log.Printf("[%s] Added to queue (length=%d)\n", r, p.queue.len())
		h.Unlock()
		return true
	}
	h.Unlock()
	return false
}

// coldStart creates a container for r, whose resources have already been
// acquired, and executes r on it.
func (p *DefaultLocalPolicy) coldStart(r *scheduledRequest) {
	cont, err := node.NewContainerWithAcquiredResources(r.Fun, false, false)
	if err != nil {
		// The resources have been released: queued requests may
		// use them now.
		dropRequest(r)
		h := instrument.Lock(p, "policy", "cold_failed")
		p.dispatchQueued()
		h.Unlock()
		return
	}
	if t := r.Timing; t != nil {
		t.Ready = instrument.Now()
	}
	execLocally(r, cont, false)
}
