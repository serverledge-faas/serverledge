package scheduling

import (
	"errors"
	"log"
	"sync"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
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
			log.Printf("[%s] Exec warm from the queue (length=%d)\n", req, p.queue.len())
			execLocally(req, cont, true)
			continue
		}

		if errors.Is(err, node.NoWarmFoundErr) {
			if !node.AcquireResourcesForNewContainer(req.Fun, false) {
				return
			}
			log.Printf("[%s] Cold start from the queue\n", req)
			p.queue.dequeue()

			// This avoids blocking the thread during the cold
			// start, but also allows us to check for resource
			// availability before dequeueing
			node.NewContainerWithAcquiredResourcesAsync(req.Fun, func(c *container.Container) {
				execLocally(req, c, false)
			}, func(e error) {
				dropRequest(req)
				// The resources have been released: other queued
				// requests may use them now.
				p.Lock()
				p.dispatchQueued()
				p.Unlock()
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

	if !r.Fun.SupportsArch(node.LocalNode.Arch) {
		log.Printf("Dropping: %s supports %v, we are on %v", r.Fun.Name, r.Fun.SupportedArchs, node.LocalNode.Arch)
		// If the current node architecture is not supported by the function's runtime, we can only drop it, since in
		// this policy there is no offloading.
		dropRequest(r)
		return

	}

	p.Lock()
	cont, _, err := node.AcquireContainer(r.Fun, true)
	if err == nil {
		p.Unlock()
		execLocally(r, cont, true)
		return
	}

	if errors.Is(err, node.NoWarmFoundErr) {
		if node.AcquireResourcesForNewContainer(r.Fun, false) {
			// Resources are reserved: create the container without
			// holding the mutex.
			p.Unlock()
			p.coldStart(r)
			return
		}
	} else if !errors.Is(err, node.OutOfResourcesErr) {
		// other error
		p.Unlock()
		log.Printf("%v", err)
		dropRequest(r)
		return
	}

	log.Printf("No enough resources to execute %s. Available res: %s\n", r.Fun, &node.LocalResources)

	// enqueue if possible
	if p.queue != nil && p.queue.enqueue(r) {
		log.Printf("[%s] Added to queue (length=%d)\n", r, p.queue.len())
		p.Unlock()
		return
	}
	p.Unlock()
	dropRequest(r)
}

// coldStart creates a container for r, whose resources have already been
// acquired, and executes r on it.
func (p *DefaultLocalPolicy) coldStart(r *scheduledRequest) {
	cont, err := node.NewContainerWithAcquiredResources(r.Fun, false, false)
	if err != nil {
		// The resources have been released: queued requests may
		// use them now.
		dropRequest(r)
		p.Lock()
		p.dispatchQueued()
		p.Unlock()
		return
	}
	execLocally(r, cont, false)
}
