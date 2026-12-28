package scheduling

import (
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/registration"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/instrument"
	"github.com/serverledge-faas/serverledge/internal/metrics"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/telemetry"

	"go.opentelemetry.io/otel/trace"
)

var requests chan *scheduledRequest
var completions chan *completionNotification

var offloadingClient *http.Client

func Run(p Policy) {
	requests = make(chan *scheduledRequest, 500)
	completions = make(chan *completionNotification, 500)

	node.LocalResources.Init()
	log.Printf("Current resources: %v\n", &node.LocalResources)

	container.InitDockerContainerFactory()

	//janitor periodically remove expired warm container
	node.GetJanitorInstance()

	tr := &http.Transport{
		MaxIdleConns:        2500,
		MaxIdleConnsPerHost: 2500,
		MaxConnsPerHost:     0,
		IdleConnTimeout:     30 * time.Minute,
	}
	offloadingClient = &http.Client{Transport: tr}

	// initialize scheduling policy
	p.Init()

	log.Println("Scheduler started.")

	var r *scheduledRequest
	var c *completionNotification
	for {
		select {
		case r = <-requests: // receive request
			go p.OnArrival(r)
		case c = <-completions:
			handleCompletion(p, c)
		}
	}

}

// handleCompletion releases the container of a completed execution, lets the
// policy react, and updates the metrics.
func handleCompletion(p Policy, c *completionNotification) {
	// This is the only place where a container is released after
	// an execution (successful or not). We use the function the
	// container was acquired for: looking it up again by name could
	// hit etcd, and fails if the function has been deleted meanwhile.
	f := c.fun
	// Policies that implement sync.Locker (e.g., DefaultLocalPolicy) need
	// the release and OnCompletion to be atomic with respect to arrivals.
	if l, ok := p.(sync.Locker); ok {
		h := instrument.Lock(l, "policy", "completion")
		node.HandleCompletion(c.cont, f, c.discard)
		p.OnCompletion(f, &c.report)
		h.Unlock()
	} else {
		node.HandleCompletion(c.cont, f, c.discard)
		p.OnCompletion(f, &c.report)
	}

	if metrics.Enabled && !c.failed {
		metrics.AddCompletedInvocation(f.Name, !c.report.IsWarmStart)
		if !c.offloaded {
			metrics.AddFunctionDurationValue(f.Name, c.report.Duration)
			if !c.report.IsWarmStart {
				metrics.AddFunctionInitTimeValue(f.Name, c.report.InitTime)
			}
		}
		outputSize := len(c.report.Result)
		metrics.AddFunctionOutputSizeValue(f.Name, float64(outputSize))
	}
}

// newScheduledRequest wraps r for the scheduler.
func newScheduledRequest(r *function.Request) *scheduledRequest {
	sr := &scheduledRequest{
		Request:         r,
		ExecutionReport: &function.ExecutionReport{},
		decisionChannel: make(chan schedDecision, 1)}
	if instrument.Enabled() || observing.Load() != nil {
		sr.Timing = &instrument.RequestTiming{Arrival: instrument.Stamp(r.Arrival)}
	}
	return sr
}

// requestDone records how a request ended, in the observations and in the
// event log.
func requestDone(r *scheduledRequest, outcome string, err error) {
	observeCompletion(r, outcome, err)
	if !instrument.Enabled() {
		r.Timing = nil // it was only for the observations: not in the report
		return
	}
	ev := instrument.RequestEvent{T: "request", Ts: instrument.Now(), Request: r.Id(), Function: r.Fun.Name,
		Outcome: outcome, Warm: r.IsWarmStart, Timing: r.Timing}
	if err != nil {
		ev.Error = err.Error()
	}
	instrument.Emit(ev)
}

// outcomeOf names how a request ended, for requestDone.
func outcomeOf(d schedDecision, err error) string {
	switch {
	case d.action == DROP:
		return "dropped"
	case d.action == EXEC_REMOTE:
		return "offloaded"
	case err != nil:
		return "failed"
	default:
		return "executed"
	}
}

// SubmitRequest submits a newly arrived request for scheduling and execution
func SubmitRequest(r *function.Request) (*function.ExecutionReport, error) {
	schedRequest := newScheduledRequest(r)
	observeArrival(schedRequest)
	requests <- schedRequest

	if telemetry.DefaultTracer != nil {
		trace.SpanFromContext(r.Ctx).AddEvent("Scheduling start")
	}

	// wait on channel for scheduling action
	schedDecision, ok := <-schedRequest.decisionChannel
	if !ok {
		return nil, fmt.Errorf("could not schedule the request")
	}
	//log.Printf("[%s] Scheduling decision: %v", r, schedDecision)

	if telemetry.DefaultTracer != nil {
		trace.SpanFromContext(r.Ctx).AddEvent("Scheduling complete")
	}

	var err error
	if schedDecision.action == DROP {
		//log.Printf("[%s] Dropping request", r)
		err = node.OutOfResourcesErr
	} else if schedDecision.action == EXEC_REMOTE {
		//log.Printf("Offloading request")
		err = Offload(schedRequest, schedDecision.remoteHost)
	} else {
		err = Execute(schedDecision.cont, schedRequest, schedDecision.useWarm)
	}
	requestDone(schedRequest, outcomeOf(schedDecision, err), err)
	if schedDecision.action == DROP {
		return nil, err
	}
	return schedRequest.ExecutionReport, err
}

// SubmitAsyncRequest submits a newly arrived async request for scheduling and execution
func SubmitAsyncRequest(r *function.Request) {
	schedRequest := newScheduledRequest(r)
	observeArrival(schedRequest)
	requests <- schedRequest // send async request

	// wait on channel for scheduling action
	schedDecision, ok := <-schedRequest.decisionChannel
	if !ok {
		publishAsyncResponse(r.Id(), function.Response{Success: false})
		return
	}

	var err error
	if schedDecision.action == DROP {
		err = node.OutOfResourcesErr
	} else if schedDecision.action == EXEC_REMOTE {
		//log.Printf("Offloading request\n")
		err = OffloadAsync(r, schedDecision.remoteHost)
	} else {
		err = Execute(schedDecision.cont, schedRequest, schedDecision.useWarm)
	}
	requestDone(schedRequest, outcomeOf(schedDecision, err), err)
	if schedDecision.action == DROP {
		publishAsyncResponse(r.Id(), function.Response{Success: false})
	} else if schedDecision.action == EXEC_REMOTE {
		if err != nil {
			publishAsyncResponse(r.Id(), function.Response{Success: false})
		}
	} else {
		if err != nil {
			publishAsyncResponse(r.Id(), function.Response{Success: false})
			return
		}
		publishAsyncResponse(r.Id(), function.Response{Success: true, ExecutionReport: *schedRequest.ExecutionReport})
	}
}

func dropRequest(r *scheduledRequest) {
	r.decisionChannel <- schedDecision{action: DROP}
}

func execLocally(r *scheduledRequest, c *container.Container, warmStart bool) {
	decision := schedDecision{action: EXEC_LOCAL, cont: c, useWarm: warmStart}
	r.decisionChannel <- decision
}

func handleOffload(r *scheduledRequest, serverHost string) {
	r.CanDoOffloading = false // the next server can't offload this request
	r.decisionChannel <- schedDecision{
		action:     EXEC_REMOTE,
		cont:       nil,
		remoteHost: serverHost,
	}
}

// canRunHere reports whether this node supports what f needs.
func canRunHere(f *function.Function) bool {
	return f.CanRunOn(node.LocalNode.Arch, node.LocalNode.Firecracker)
}

// cloudTargetFor returns the node (or load balancer) of the remote area that
// requests of f can be offloaded to, or nil.
func cloudTargetFor(f *function.Function) *registration.NodeRegistration {
	target := registration.GetRemoteOffloadingTarget()
	if target == nil || !(target.IsLoadBalancer || f.CanRunOn(target.Arch, target.Firecracker)) {
		return nil
	}
	return target
}

func handleCloudOffload(r *scheduledRequest) {
	target := cloudTargetFor(r.Fun)
	if target == nil {
		log.Printf("No remote offloading target available for %s; dropping request", r.Fun)
		dropRequest(r)
		return
	}
	r.target = targetCloud
	handleOffload(r, target.APIUrl())
}
