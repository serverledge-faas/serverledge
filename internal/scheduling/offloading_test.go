package scheduling

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/client"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/instrument"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/registration"
)

// fakeCloud is a remote node: it answers with status, or with a report of
// an execution of 0.2 s after a cold start of 0.1 s.
type fakeCloud struct {
	*httptest.Server
	status      atomic.Int64
	served      atomic.Int64
	connections atomic.Int64
	last        atomic.Pointer[client.InvocationRequest]
}

// startCloud starts a fakeCloud of the given architecture and makes it the
// offloading target until the end of the test.
func startCloud(t *testing.T, arch string) *fakeCloud {
	t.Helper()
	c := &fakeCloud{}
	c.status.Store(http.StatusOK)
	c.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req client.InvocationRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		c.last.Store(&req)
		c.served.Add(1)
		if s := int(c.status.Load()); s != http.StatusOK {
			http.Error(w, "no", s)
			return
		}
		_ = json.NewEncoder(w).Encode(function.Response{Success: true, ExecutionReport: function.ExecutionReport{
			Result: "cloud", Duration: 0.2, InitTime: 0.1, ExecutionNode: "cloud",
			Timing: &instrument.RequestTiming{Arrival: 1}}})
	}))
	c.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			c.connections.Add(1)
		}
	}
	c.Start()
	host, port, _ := net.SplitHostPort(c.Listener.Addr().String())
	p, _ := strconv.Atoi(port)
	registration.SetRemoteOffloadingTarget(&registration.NodeRegistration{
		NodeID: node.NodeID{Area: "cloud", Key: "cloud", Arch: arch}, IPAddress: host, APIPort: p})
	offloadingClient = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 100}}
	t.Cleanup(func() {
		registration.SetRemoteOffloadingTarget(nil)
		c.Close()
	})
	return c
}

// An error of the remote node must not leak its connection.
func TestOffloadErrorsReuseTheConnection(t *testing.T) {
	c := startCloud(t, container.X86)
	r := newTestRequest(testFunction("f", 128))
	for _, status := range []int{http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusOK} {
		c.status.Store(int64(status))
		for i := 0; i < 5; i++ {
			err := Offload(r, c.URL)
			if (err == nil) != (status == http.StatusOK) ||
				errors.Is(err, node.OutOfResourcesErr) != (status == http.StatusTooManyRequests) {
				t.Fatalf("status %d: error %v", status, err)
			}
			if err := OffloadAsync(r.Request, c.URL); (err == nil) != (status == http.StatusOK) {
				t.Fatalf("status %d, async: error %v", status, err)
			}
		}
	}
	if n := c.connections.Load(); n != 1 {
		t.Errorf("%d connections for 30 requests in sequence, want 1", n)
	}
}

// The report of an offloaded request is that of the remote node, with the
// timestamps of this one.
func TestOffloadKeepsTiming(t *testing.T) {
	c := startCloud(t, container.X86)
	r := newTestRequest(testFunction("f", 128))
	r.Class = 3
	r.Timing = &instrument.RequestTiming{Arrival: 42}
	if err := Offload(r, c.URL); err != nil {
		t.Fatal(err)
	}
	if r.Timing.Arrival != 42 || r.Result != "cloud" || r.Duration != 0.2 {
		t.Errorf("report %+v, timing %+v", *r.ExecutionReport, *r.Timing)
	}
	if req := c.last.Load(); req.QoSClass != 3 || req.CanDoOffloading {
		t.Errorf("the remote node received %+v", *req)
	}
}

// What matters is whether the remote node, not this one, can run the function.
func TestOffloadChecksRemoteArchitecture(t *testing.T) {
	setupPolicy(t, 512, 0)
	startCloud(t, container.ARM)
	for arch, want := range map[string]action{container.ARM: EXEC_REMOTE, container.X86: DROP} {
		f := testFunction("f", 128)
		f.SupportedArchs = []string{arch}
		r := newTestRequest(f)
		handleCloudOffload(r)
		if d := <-r.decisionChannel; d.action != want {
			t.Errorf("function for %s, remote node arm: action %d, want %d", arch, d.action, want)
		}
	}
}
