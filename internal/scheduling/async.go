package scheduling

import (
	"fmt"
	"log"

	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/utils"
)

// publishAsyncResponse saves the response to an asynchronous request. If that is
// not possible (e.g., the result is too large), the request is reported as failed.
func publishAsyncResponse(reqId string, response function.Response) {
	err := utils.SaveAsyncResult(reqId, response)
	if err == nil {
		return
	}
	log.Printf("[%s] Could not save the response: %v\n", reqId, err)

	failure := function.Response{Success: false}
	failure.Output = fmt.Sprintf("Could not save the response: %v", err)
	if err = utils.SaveAsyncResult(reqId, failure); err != nil {
		log.Printf("[%s] Could not report the failure: %v\n", reqId, err)
	}
}
