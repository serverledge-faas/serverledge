package scheduling

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/executor"
	"github.com/serverledge-faas/serverledge/internal/node"
)

// S10: the executor address is looked up once, when the container is
// created, and not at every invocation.
func TestExecuteDoesNotLookUpAddress(t *testing.T) {
	// A stub executor on the address returned by the fake factory.
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", executor.DEFAULT_EXECUTOR_PORT))
	if err != nil {
		t.Skipf("executor port not available: %v", err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(executor.InvocationResult{Success: true, Result: "ok"})
	})}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	setupPolicy(t, 512, 0)
	completions = make(chan *completionNotification, 10)
	f := testFunction("f", 128)

	cont, _, err := node.AcquireContainer(f, false) // cold start
	if err != nil {
		t.Fatal(err)
	}
	calls := fakeFactory.IPCalls()
	if cont.IPAddress != "127.0.0.1" {
		t.Fatalf("container address %q, want 127.0.0.1", cont.IPAddress)
	}

	for i := 0; i < 3; i++ {
		r := newTestRequest(f)
		if err := Execute(cont, r, i > 0); err != nil {
			t.Fatalf("execution %d: %v", i, err)
		}
		c := <-completions
		if c.failed || r.Result != "ok" {
			t.Fatalf("execution %d: failed=%v result=%q", i, c.failed, r.Result)
		}
		node.HandleCompletion(cont, f)
		if i < 2 {
			if c2, warm, err := node.AcquireContainer(f, false); err != nil || !warm || c2 != cont {
				t.Fatalf("warm reuse: warm=%v err=%v", warm, err)
			}
		}
	}
	if n := fakeFactory.IPCalls() - calls; n != 0 {
		t.Errorf("%d address lookups during 3 invocations, want 0", n)
	}
}
