package test

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/cli"
	"github.com/serverledge-faas/serverledge/internal/client"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/workflow"
	"github.com/serverledge-faas/serverledge/utils"
	"github.com/spf13/cast"
)

// TestContainerPool executes repeatedly different functions (**not compositions**) to verify the container pool
func TestContainerPool(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}
	// creating inc and double functions
	pyFuncs := []string{"inc", "double"}
	for _, name := range pyFuncs {
		fn, err := InitializePyFunction(name, "handler", function.NewSignature().
			AddInput("n", function.Int{}).
			AddOutput("n", function.Int{}).
			Build())
		utils.AssertNil(t, err)

		createApiIfNotExistsTest(t, fn, HOST, PORT)
	}

	// executing function
	channel := make(chan error)
	const n = 3
	for i := 0; i < n; i++ {
		for _, name := range pyFuncs {
			x := make(map[string]interface{})
			x["n"] = 1
			fnName := name
			go func() {
				time.Sleep(5 * time.Second)
				err := invokeApiTest(fnName, x, HOST, PORT)
				channel <- err
			}()
		}
	}

	// wait for all functions to complete and checking the errors
	for i := 0; i < len(pyFuncs)*n; i++ {
		err := <-channel
		utils.AssertNil(t, err)
	}
	// delete each function
	for _, name := range pyFuncs {
		deleteApiTest(t, name, HOST, PORT)
	}
	//utils.AssertTrueMsg(t, workflow.IsEmptyPartialDataCache(), "partial data cache is not empty")
}

// TestCreateWorkflow tests the compose REST API that creates a new function composition
func TestCreateWorkflow(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}
	fcName := "sequence"
	oldW, found := workflow.Get(fcName)
	if found {
		oldW.Delete()
	}

	fn, err := InitializePyFunction("inc", "handler", function.NewSignature().
		AddInput("n", function.Int{}).
		AddOutput("n", function.Int{}).
		Build())
	utils.AssertNilMsg(t, err, "failed to initialize function")
	wflow, err := CreateSequenceWorkflow(fn, fn, fn)
	wflow.Name = fcName
	utils.AssertNil(t, err)
	err = createWorkflowApiTest(wflow, HOST, PORT)
	if err != nil {
		fmt.Println(err)
		t.Fail()
	}

	// here we do not use REST API
	getFC, b := workflow.Get(fcName)
	utils.AssertTrue(t, b)
	utils.AssertTrueMsg(t, wflow.Equals(getFC), "composition comparison failed")
	err = wflow.Delete()
	utils.AssertNilMsg(t, err, "failed to delete composition")

}

// TestInvokeWorkflow tests the REST API that executes a given function composition
func TestInvokeWorkflow(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}
	fcName := "sequence"
	fn, err := initializeJsFunction("inc", function.NewSignature().
		AddInput("n", function.Int{}).
		AddOutput("n", function.Int{}).
		Build())
	utils.AssertNilMsg(t, err, "failed to initialize function")
	wflow, err := CreateSequenceWorkflow(fn, fn, fn)
	wflow.Name = fcName
	utils.AssertNil(t, err)
	err = createWorkflowApiTest(wflow, HOST, PORT)
	if err != nil {
		fmt.Println(err)
		t.Fail()
	}

	// === this is the test ===
	params := make(map[string]interface{})
	params["n"] = 1
	invokeWorkflowApiTest(t, params, fcName, HOST, PORT, false)

	// here we do not use REST API
	getFC, b := workflow.Get(fcName)
	utils.AssertTrue(t, b)
	utils.AssertTrueMsg(t, wflow.Equals(getFC), "composition comparison failed")
	err = wflow.Delete()
	utils.AssertNilMsg(t, err, "failed to delete composition")

}

// TestInvokeWorkflow tests the REST API that executes a given function composition
func TestInvokeWorkflow_DifferentFunctions(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}
	fcName := "sequence"
	fnJs, err := initializeJsFunction("inc", function.NewSignature().
		AddInput("n", function.Int{}).
		AddOutput("n", function.Int{}).
		Build())
	utils.AssertNilMsg(t, err, "failed to initialize javascript function")
	fnPy, err := InitializePyFunction("double", "handler", function.NewSignature().
		AddInput("n", function.Int{}).
		AddOutput("n", function.Int{}).
		Build())
	utils.AssertNilMsg(t, err, "failed to initialize python function")
	wflow, err := CreateSequenceWorkflow(fnPy, fnJs, fnPy, fnJs)
	wflow.Name = fcName
	utils.AssertNil(t, err)
	err = createWorkflowApiTest(wflow, HOST, PORT)
	if err != nil {
		fmt.Println(err)
		t.Fail()
	}

	// === this is the test ===
	params := make(map[string]interface{})
	params["n"] = 1
	invokeWorkflowApiTest(t, params, fcName, HOST, PORT, false)

	// here we do not use REST API
	getFC, b := workflow.Get(fcName)
	utils.AssertTrue(t, b)
	utils.AssertTrueMsg(t, wflow.Equals(getFC), "composition comparison failed")
	err = wflow.Delete()
	utils.AssertNilMsg(t, err, "failed to delete composition")

}

// TestDeleteWorkflow tests the compose REST API that deletes a function composition
func TestDeleteWorkflow(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}
	fcName := "sequence"
	fn, err := InitializePyFunction("inc", "handler", function.NewSignature().
		AddInput("n", function.Int{}).
		AddOutput("n", function.Int{}).
		Build())
	if err != nil {
		fmt.Printf("inc creation failed: %v\n", err)
		t.Fail()
	}
	db, err := InitializePyFunction("double", "handler", function.NewSignature().
		AddInput("n", function.Int{}).
		AddOutput("n", function.Int{}).
		Build())
	utils.AssertNilMsg(t, err, "failed to initialize function")
	wflow, err := CreateSequenceWorkflow(fn, db, fn)
	wflow.Name = fcName
	utils.AssertNil(t, err)

	err = wflow.Save()
	utils.AssertNil(t, err)

	// the API under test is the following
	deleteWorkflowApiTest(t, fcName, HOST, PORT)

	list, err := workflow.GetAllWorkflows()
	found := false
	for _, w := range list {
		if strings.Compare(w, wflow.Name) == 0 {
			found = true
		}
	}
	utils.AssertFalse(t, found)
}

// TestAsyncInvokeWorkflow tests the REST API that executes a given function composition
func TestAsyncInvokeWorkflow(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}
	fcName := "sequence"

	fn, err := InitializePyFunction("inc", "handler", function.NewSignature().
		AddInput("n", function.Int{}).
		AddOutput("n", function.Int{}).
		Build())
	utils.AssertNilMsg(t, err, "failed to initialize function")
	wflow, err := CreateSequenceWorkflow(fn, fn, fn)
	wflow.Name = fcName
	utils.AssertNil(t, err)
	err = createWorkflowApiTest(wflow, HOST, PORT)
	if err != nil {
		fmt.Println(err)
		t.Fail()
	}

	// === this is the test ===
	params := make(map[string]interface{})
	params["n"] = 1
	invocationResult := invokeWorkflowApiTest(t, params, fcName, HOST, PORT, true)

	reqIdStruct := &function.AsyncResponse{}

	errUnmarshal := json.Unmarshal([]byte(invocationResult), reqIdStruct)
	utils.AssertNil(t, errUnmarshal)

	// wait until the result is available
	i := 0
	for {
		pollResult := pollWorkflowTest(t, reqIdStruct.ReqId, HOST, PORT)

		var response workflow.InvocationResponse
		errUnmarshalExecResult := json.Unmarshal([]byte(pollResult), &response)

		if errUnmarshalExecResult != nil {
			var unmarshalError *json.UnmarshalTypeError
			if errors.As(errUnmarshalExecResult, &unmarshalError) {
				utils.AssertFalseMsg(t, true, errUnmarshalExecResult.Error())
			}
			i++
			time.Sleep(200 * time.Millisecond)
		} else {
			utils.AssertEquals(t, 4, cast.ToInt(response.Result["n"]))
			break
		}
	}

	err = wflow.Delete()
	utils.AssertNilMsg(t, err, "failed to delete composition")
}

// TestConcurrentAsyncInvocations checks that each asynchronous request gets its own
// result, if others arrive while it is running.
func TestConcurrentAsyncInvocations(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}
	fn, err := InitializePyFunction("inc", "handler", function.NewSignature().
		AddInput("n", function.Int{}).
		AddOutput("n", function.Int{}).
		Build())
	utils.AssertNil(t, err)
	defer deleteApiTest(t, fn.Name, HOST, PORT)

	const count = 20
	var ids [count]string
	for n := range ids {
		body, err := json.Marshal(client.InvocationRequest{Params: map[string]interface{}{"n": n}, Async: true})
		utils.AssertNil(t, err)
		resp, err := utils.PostJson(fmt.Sprintf("http://%s:%d/invoke/%s", HOST, PORT, fn.Name), body)
		utils.AssertNil(t, err)
		var req function.AsyncResponse
		utils.AssertNil(t, json.Unmarshal([]byte(utils.GetJsonResponse(resp.Body)), &req))
		ids[n] = req.ReqId
	}

	deadline := time.Now().Add(30 * time.Second)
	for n, id := range ids {
		var r function.Response
		for json.Unmarshal([]byte(pollWorkflowTest(t, id, HOST, PORT)), &r) != nil {
			if time.Now().After(deadline) {
				t.Fatalf("no result for request %d (%s)", n, id)
			}
			time.Sleep(100 * time.Millisecond)
		}
		utils.AssertTrueMsg(t, r.Success, "request failed: "+id)
		utils.AssertEqualsMsg(t, fmt.Sprint(n+1), r.Result, "wrong result for "+id)
	}
}

// TestAsyncResultTooLarge checks that an asynchronous request is reported as failed, if
// its result does not fit in etcd (it used to stop the whole node).
func TestAsyncResultTooLarge(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}
	src := filepath.Join(t.TempDir(), "large.py")
	err := os.WriteFile(src, []byte("def handler(params, context):\n    return 'x' * int(params['n'])\n"), 0644)
	utils.AssertNil(t, err)
	code, err := cli.ReadSourcesAsTar(src)
	utils.AssertNil(t, err)
	fn := &function.Function{
		Name:            "large",
		Runtime:         "python314",
		MemoryMB:        256, // for the large results
		Handler:         "large.handler",
		SupportedArchs:  []string{X86, ARM},
		TarFunctionCode: base64.StdEncoding.EncodeToString(code),
		Signature:       function.NewSignature().AddInput("n", function.Int{}).AddOutput("s", function.Text{}).Build(),
	}
	utils.AssertNil(t, fn.SaveToEtcd())
	defer deleteApiTest(t, fn.Name, HOST, PORT)

	wflow, err := CreateSequenceWorkflow(fn)
	utils.AssertNil(t, err)
	wflow.Name = "large-workflow" // functions and workflows share a cache
	utils.AssertNil(t, createWorkflowApiTest(wflow, HOST, PORT))
	defer deleteWorkflowApiTest(t, wflow.Name, HOST, PORT)

	// the fields that the responses of functions and workflows have in common, and Output
	type response struct {
		Success bool
		Output  string
	}
	invoke := func(path string, n int) response {
		body, err := json.Marshal(client.InvocationRequest{Params: map[string]interface{}{"n": n}, Async: true})
		utils.AssertNil(t, err)
		resp, err := utils.PostJson(fmt.Sprintf("http://%s:%d/%s", HOST, PORT, path), body)
		utils.AssertNil(t, err)
		var req function.AsyncResponse
		utils.AssertNil(t, json.Unmarshal([]byte(utils.GetJsonResponse(resp.Body)), &req))

		for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
			var r response
			if json.Unmarshal([]byte(pollWorkflowTest(t, req.ReqId, HOST, PORT)), &r) == nil {
				return r
			}
		}
		t.Fatalf("no response for %s, with a result of %d bytes", path, n)
		return response{}
	}

	for _, path := range []string{"invoke/large", "workflow/invoke/large-workflow"} {
		utils.AssertTrueMsg(t, invoke(path, 1000).Success, path+": small result")
		// more than what etcd accepts, and more than what its client sends
		for _, n := range []int{1700 << 10, 11 << 20} {
			r := invoke(path, n)
			utils.AssertFalseMsg(t, r.Success, path+": large result")
			if path == "invoke/large" {
				utils.AssertTrueMsg(t, strings.Contains(r.Output, "Could not save"), "no reason: "+r.Output)
			}
		}
		utils.AssertTrueMsg(t, invoke(path, 1000).Success, path+": small result, after the large ones")
	}
}

// TestMismatchingArch tests that the execution fails if the node's architecture doesn't support the function's one
// (and offloading is disabled)
func TestMismatchingArchNoOffload(t *testing.T) {

	name := "double"
	fn, err := InitializePyFunction(name, "handler", function.NewSignature().
		AddInput("input", function.Int{}).
		AddOutput("result", function.Int{}).
		Build())
	utils.AssertNil(t, err)
	currentArch := runtime.GOARCH
	for i, arch := range fn.SupportedArchs {
		if arch == currentArch {
			fn.SupportedArchs = append(fn.SupportedArchs[:i], fn.SupportedArchs[i+1:]...)
		}
	}

	createApiIfNotExistsTest(t, fn, HOST, PORT)

	// executing all functions
	x := make(map[string]interface{})
	x["input"] = 1
	fnName := name

	time.Sleep(50 * time.Millisecond)
	err = invokeApiTestSetOffloading(fnName, x, HOST, PORT, false) // no offloading
	utils.AssertNonNil(t, err)                                     // Expecting an error due to mismatching architecture

	// delete function
	deleteApiTest(t, name, HOST, PORT)
}

// TestCreateParallelWorkflow tests the REST API that creates a new workflow containing only a Parallel state.
func TestCreateParallelWorkflow(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}
	fcName := "parallel_test"
	oldW, found := workflow.Get(fcName)
	if found {
		oldW.Delete()
	}

	fn, err := InitializePyFunction("inc", "handler", function.NewSignature().
		AddInput("n", function.Int{}).
		AddOutput("n", function.Int{}).
		Build())
	utils.AssertNilMsg(t, err, "failed to initialize function")

	branch1 := func() (*workflow.Workflow, error) { return CreateSequenceWorkflow(fn) }
	branch2 := func() (*workflow.Workflow, error) { return CreateSequenceWorkflow(fn, fn) }

	wflow, err := CreateParallelWorkflow(branch1, branch2)
	utils.AssertNil(t, err)
	wflow.Name = fcName

	err = createWorkflowApiTest(wflow, HOST, PORT)
	if err != nil {
		fmt.Println(err)
		t.Fail()
	}

	getFC, b := workflow.Get(fcName)
	utils.AssertTrue(t, b)
	utils.AssertTrueMsg(t, wflow.Equals(getFC), "composition comparison failed")

	err = wflow.Delete()
	utils.AssertNilMsg(t, err, "failed to delete composition")
}

// TestInvokeParallelWorkflow tests the REST API that executes a workflow with a Parallel state
func TestInvokeParallelWorkflow(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}
	fcName := "parallel_test"

	oldW, found := workflow.Get(fcName)
	if found {
		oldW.Delete()
	}

	fn, err := InitializePyFunction("inc", "handler", function.NewSignature().
		AddInput("n", function.Int{}).
		AddOutput("n", function.Int{}).
		Build())
	utils.AssertNilMsg(t, err, "failed to initialize function")

	branch1 := func() (*workflow.Workflow, error) { return CreateSequenceWorkflow(fn) }
	branch2 := func() (*workflow.Workflow, error) { return CreateSequenceWorkflow(fn, fn) }

	wflow, err := CreateParallelWorkflow(branch1, branch2)
	utils.AssertNil(t, err)
	wflow.Name = fcName

	err = createWorkflowApiTest(wflow, HOST, PORT)
	if err != nil {
		fmt.Println(err)
		t.Fail()
	}

	params := make(map[string]interface{})
	params["n"] = 2

	invokeWorkflowApiTest(t, params, fcName, HOST, PORT, false)

	getFC, b := workflow.Get(fcName)
	utils.AssertTrue(t, b)
	utils.AssertTrueMsg(t, wflow.Equals(getFC), "composition comparison failed")

	err = wflow.Delete()
	utils.AssertNilMsg(t, err, "failed to delete composition")
}
