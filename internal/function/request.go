package function

import (
	"context"
	"fmt"
	"time"

	"github.com/serverledge-faas/serverledge/internal/instrument"
)

// Request represents a single function invocation, with a ReqId, reference to the Function, parameters and metrics data
type Request struct {
	Ctx     context.Context
	Fun     *Function
	Params  map[string]interface{}
	Arrival time.Time
	RequestQoS
	CanDoOffloading bool
	Async           bool
	ReturnOutput    bool
}

type RequestQoS struct {
	Class    int64
	MaxRespT float64
}

type ExecutionReport struct {
	Result         string
	ResponseTime   float64 // time waited by the user to get the output: completion time - arrival time
	IsWarmStart    bool
	InitTime       float64 // time spent sleeping before initializing container
	QueueingTime   float64 // time spent waiting in the queue
	OffloadLatency float64 // time spent offloading the request
	Duration       float64 // execution (service) time
	Output         string
	ExecutionArea  string
	ExecutionNode  string
	// Timing follows the request through the node, if instrumentation is
	// on (see package instrument).
	Timing *instrument.RequestTiming `json:",omitempty"`
}

type Response struct {
	Success bool
	ExecutionReport
}

type AsyncResponse struct {
	ReqId string
}

func (r *Request) Id() string {
	return r.Ctx.Value("ReqId").(string)
}

func (r *Request) String() string {
	return fmt.Sprintf("[%s] Rq-%s", r.Fun.Name, r.Id())
}
