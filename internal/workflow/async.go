package workflow

import (
	"log"

	"github.com/serverledge-faas/serverledge/utils"
)

// PublishAsyncInvocationResponse saves the response to an asynchronous request. If
// that is not possible (e.g., the result is too large), the request is reported as failed.
func PublishAsyncInvocationResponse(reqId string, response InvocationResponse) {
	err := utils.SaveAsyncResult(reqId, response)
	if err == nil {
		return
	}
	log.Printf("[%s] Could not save the response: %v\n", reqId, err)

	if err = utils.SaveAsyncResult(reqId, InvocationResponse{Success: false}); err != nil {
		log.Printf("[%s] Could not report the failure: %v\n", reqId, err)
	}
}
