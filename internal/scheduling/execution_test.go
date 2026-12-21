package scheduling

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/executor"
	"github.com/serverledge-faas/serverledge/internal/node"
)

// serveExecutor serves handler on the address of the fake containers, until the
// end of the test.
func serveExecutor(t *testing.T, handler http.HandlerFunc) {
	t.Helper()
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", executor.DEFAULT_EXECUTOR_PORT))
	if err != nil {
		t.Skipf("executor port not available: %v", err)
	}
	srv := &http.Server{Handler: handler}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		// All the tests use the same address and HTTP client: without this,
		// the next one may send a request on a connection to this server,
		// and fail with EOF.
		http.DefaultClient.CloseIdleConnections()
	})
}

// S10: the executor address is looked up once, when the container is
// created, and not at every invocation.
func TestExecuteDoesNotLookUpAddress(t *testing.T) {
	// A stub executor on the address returned by the fake factory.
	serveExecutor(t, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(executor.InvocationResult{Success: true, Result: "ok"})
	})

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
		node.HandleCompletion(cont, f, false)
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

// S12: without a reachable executor, an execution fails at once (no retries),
// and the container is discarded.
func TestExecuteFailsFastAndDiscardsBrokenContainer(t *testing.T) {
	addr := fmt.Sprintf("127.0.0.1:%d", executor.DEFAULT_EXECUTOR_PORT)
	if conn, err := net.Dial("tcp", addr); err == nil {
		conn.Close()
		t.Skipf("something listens on %s", addr)
	}
	setupPolicy(t, 512, 0)
	completions = make(chan *completionNotification, 10)
	f := testFunction("f", 128)
	cont, _, err := node.AcquireContainer(f, false)
	if err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	if err := Execute(cont, newTestRequest(f), false); err == nil {
		t.Fatal("execution should fail")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("failure took %v: the request was retried", elapsed)
	}
	if c := <-completions; !c.failed || !c.discard {
		t.Errorf("completion failed=%v discard=%v, want both true", c.failed, c.discard)
	}
}

// S11: a function error (the executor answers Success=false) keeps the
// container.
func TestFunctionErrorKeepsContainer(t *testing.T) {
	serveExecutor(t, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(executor.InvocationResult{Success: false})
	})

	setupPolicy(t, 512, 0)
	completions = make(chan *completionNotification, 10)
	f := testFunction("f", 128)
	cont, _, err := node.AcquireContainer(f, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := Execute(cont, newTestRequest(f), false); err == nil {
		t.Fatal("execution should report the function failure")
	}
	if c := <-completions; !c.failed || c.discard {
		t.Errorf("completion failed=%v discard=%v, want failed only", c.failed, c.discard)
	}
}
