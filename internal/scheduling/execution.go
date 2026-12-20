package scheduling

import (
	"fmt"
	"log"
	"time"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/executor"
	"github.com/serverledge-faas/serverledge/internal/instrument"
	"github.com/serverledge-faas/serverledge/internal/node"
)

const HANDLER_DIR = "/app"

// Execute serves a request on the specified container.
func Execute(cont *container.Container, r *scheduledRequest, isWarm bool) error {

	log.Printf("[%s] Executing on container: %v", r.Fun, cont.ID)

	var req executor.InvocationRequest
	if r.Fun.Runtime == container.CUSTOM_RUNTIME {
		req = executor.InvocationRequest{
			Params:       r.Params,
			ReturnOutput: r.ReturnOutput,
		}
	} else {
		cmd := container.RuntimeToInfo[r.Fun.Runtime].InvocationCmd
		req = executor.InvocationRequest{
			Command:      cmd,
			Params:       r.Params,
			Handler:      r.Fun.Handler,
			HandlerDir:   HANDLER_DIR,
			ReturnOutput: r.ReturnOutput,
		}
	}

	t0 := time.Now()
	initTime := t0.Sub(r.Arrival).Seconds()

	response, invocationWait, err := container.Execute(cont, &req)
	if t := r.Timing; t != nil {
		t.ExecStart = instrument.Stamp(t0)
		t.ExecEnd = instrument.Now()
		t.Container = cont.ID
		if !isWarm {
			t.Creation = cont.Creation
		}
	}

	if err != nil {
		logs, errLog := container.GetLog(cont.ID)
		if errLog == nil {
			fmt.Println(logs)
		} else {
			fmt.Printf("Failed to get log: %v\n", errLog)
		}

		// The executor could not be reached or misbehaved: the container
		// is likely broken, so the scheduler discards it.
		completions <- &completionNotification{fun: r.Fun, offloaded: r.offloaded, cont: cont, failed: true, discard: true}
		return fmt.Errorf("[%s] Execution failed on container %v: %v ", r, cont.ID, err)
	}

	if !response.Success {
		// The function failed, but the container is healthy: notify scheduler
		completions <- &completionNotification{fun: r.Fun, offloaded: r.offloaded, cont: cont, failed: true}
		return fmt.Errorf("[%s] Function execution failed %v", r, cont.ID)
	}

	r.Result = response.Result
	r.Output = response.Output
	r.IsWarmStart = isWarm
	r.Duration = time.Now().Sub(t0).Seconds() - invocationWait.Seconds()
	r.ResponseTime = time.Now().Sub(r.Arrival).Seconds()
	// initializing containers may require invocation retries, adding // latency
	r.InitTime = initTime + invocationWait.Seconds()
	r.ExecutionArea = node.LocalNode.Area
	r.ExecutionNode = node.LocalNode.Key

	// notify scheduler, which releases the container
	completions <- &completionNotification{fun: r.Fun, offloaded: r.offloaded, report: *r.ExecutionReport, cont: cont, failed: false}

	return nil
}
