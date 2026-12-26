package scheduling

import (
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
)

// scheduledRequest represents a Request within the scheduling subsystem
type scheduledRequest struct {
	*function.Request
	*function.ExecutionReport
	offloaded       bool
	target          string // where it is offloaded: targetCloud, targetEdge or, if not known, empty
	decisionChannel chan schedDecision
}

type completionNotification struct {
	failed    bool
	fun       *function.Function // the function the container was acquired for
	offloaded bool
	report    function.ExecutionReport
	cont      *container.Container
	discard   bool // the container must not be reused (e.g., it is broken)
}

// schedDecision wraps a action made by the scheduler.
// Possible decisions are 1) drop, 2) execute locally or 3) execute on a remote
// Node (offloading).
type schedDecision struct {
	action     action
	cont       *container.Container
	remoteHost string
	useWarm    bool
}

type action int64

const (
	DROP        action = 0
	EXEC_LOCAL         = 1
	EXEC_REMOTE        = 2
)
