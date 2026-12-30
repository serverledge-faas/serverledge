package container

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/instrument"

	"github.com/serverledge-faas/serverledge/internal/function"

	"github.com/serverledge-faas/serverledge/internal/executor"
)

// CreateContainer creates and starts a new container.
func CreateContainer(f *function.Function, forceImagePull bool) (*Container, error) {
	image, err := getImageForFunction(f)
	if err != nil {
		return nil, err
	}
	factory, err := factoryFor(f)
	if err != nil {
		return nil, err
	}
	if forceImagePull {
		err := factory.PullImage(image)
		if err != nil {
			return nil, err
		}
	}
	opts := &ContainerOptions{
		MemoryMB: f.MemoryMB,
		CPUQuota: f.CPUDemand,
	}
	if s, ok := factory.(snapshotter); ok {
		if f.NoSnapshot {
			s.DeleteSnapshots(f.Name) // it may have been excluded on another node
		} else if when := RuntimeToInfo[f.Runtime].Snapshots; when != NoSnapshots {
			opts.Snapshot = &SnapshotOptions{Function: f.Name, Handler: f.Handler, When: when}
		}
	}
	cont, err := newContainer(factory, image, f.TarFunctionCode, opts)
	if err != nil {
		return nil, err
	}
	cont.FunctionVersion = f.Version
	if cont.Creation != nil {
		instrument.Emit(instrument.ContainerEvent{T: "container", Ts: instrument.Now(), Event: "created",
			Container: cont.ID, Function: f.Name, MemoryMB: cont.MemoryMB, Creation: cont.Creation})
	}
	return cont, nil
}

func getImageForFunction(fun *function.Function) (string, error) {
	var image string
	if fun.Runtime == CUSTOM_RUNTIME {
		image = fun.CustomImage
	} else {
		runtime, ok := RuntimeToInfo[fun.Runtime]
		if !ok {
			log.Printf("Unknown runtime: %s\n", fun.Runtime)
			return "", fmt.Errorf("Invalid runtime: %s", fun.Runtime)
		}
		image = runtime.Image
	}
	return image, nil
}

// CreateContainer creates and starts a new container.
func newContainer(cf Factory, image, codeTar string, opts *ContainerOptions) (*Container, error) {
	var timing *instrument.CreationTiming
	if instrument.Enabled() {
		timing = &instrument.CreationTiming{Start: instrument.Now()}
	}
	t0 := time.Now()

	span := instrument.StartOp("create", "")
	contID, err := cf.Create(image, opts)
	createDur := span.EndFor(contID, err)
	if err != nil {
		log.Printf("Failed container creation\n")
		return nil, err
	}

	// If anything fails from now on, remove the container we created.
	cleanup := func(err error) (*Container, error) {
		if errDestroy := cf.Destroy(contID); errDestroy != nil {
			log.Printf("Failed to remove container %s after a failed creation: %v\n", contID, errDestroy)
		}
		return nil, err
	}

	if len(codeTar) > 0 {
		var r io.Reader
		// Decoding codeTar
		decodedCode, _ := base64.StdEncoding.DecodeString(codeTar)
		// Check if decoded src is a url
		u, err := url.ParseRequestURI(string(decodedCode))
		if err == nil && u.Scheme != "" && u.Host != "" {
			// codeTar is an URL; it has to be downloaded
			resp, err := http.Get(string(decodedCode))
			if err != nil {
				log.Printf("Failed to download code %s", decodedCode)
				return cleanup(err)
			}
			defer resp.Body.Close()
			r = resp.Body
		} else {
			// assuming decodedCode is base64 encoded tar
			r = bytes.NewReader(decodedCode)
		}
		span := instrument.StartOp("copy", contID)
		err = cf.CopyToContainer(contID, r, "/app/")
		if timing != nil {
			timing.Copy = span.End(err)
		}
		if err != nil {
			log.Printf("Failed code copy\n")
			return cleanup(err)
		}
	}

	// Starts the container after copying the code in it
	span = instrument.StartOp("start", contID)
	err = cf.Start(contID)
	startDur := span.End(err)
	if err != nil {
		return cleanup(err)
	}

	// The address is assigned when the container starts and does not change
	// afterwards (containers are never restarted): we look it up only once.
	span = instrument.StartOp("inspect", contID)
	ipAddr, err := cf.GetIPAddress(contID)
	inspectDur := span.End(err)
	if err != nil {
		return cleanup(fmt.Errorf("failed to retrieve IP address for container: %v", err))
	}

	// The container is ready when its executor accepts connections.
	span = instrument.StartOp("ready", contID)
	err = waitUntilReady(cf, contID, executorAddress(ipAddr))
	readyDur := span.End(err)
	if err != nil {
		return cleanup(err)
	}

	if s, ok := cf.(snapshotter); ok && opts.Snapshot != nil {
		span = instrument.StartOp("snapshot", contID)
		err = s.TakeSnapshot(contID)
		span.End(err)
		if err != nil {
			return cleanup(err)
		}
	}

	if timing != nil {
		timing.Create = createDur
		timing.StartOp = startDur
		timing.Inspect = inspectDur
		timing.Ready = readyDur
		timing.Total = time.Since(t0).Nanoseconds()
	}

	container := &Container{
		ID:            contID,
		RequestsCount: 0,
		MemoryMB:      opts.MemoryMB,
		CPUDemand:     opts.CPUQuota,
		IPAddress:     ipAddr,
		Creation:      timing,
	}

	return container, nil
}

// ipAddressOf returns the address of the container. It is known for every
// container created by newContainer; otherwise, we look it up (without
// caching it, as concurrent requests may share the container).
func ipAddressOf(cont *Container) (string, error) {
	if cont.IPAddress != "" {
		return cont.IPAddress, nil
	}
	return factoryOf(cont.ID).GetIPAddress(cont.ID)
}

// Execute interacts with the Executor running in the container to invoke the
// function through a HTTP request. The container must be ready (see
// newContainer): the request is sent once, and never retried, as the function
// may have started executing before a failure.
// An error means that the executor could not be reached or misbehaved; a
// failure of the function itself is reported in the result (Success=false).
// The returned duration (time spent waiting for the executor) is always 0, and
// kept for compatibility.
func Execute(cont *Container, req *executor.InvocationRequest) (*executor.InvocationResult, time.Duration, error) {
	ipAddr, err := ipAddressOf(cont)
	if err != nil {
		return nil, 0, fmt.Errorf("Failed to retrieve IP address for container: %v", err)
	}

	postBody, _ := json.Marshal(req)
	client := http.DefaultClient
	if isMicroVM(cont.ID) {
		client = microVMClient
	}
	resp, err := client.Post(fmt.Sprintf("http://%s/invoke", executorAddress(ipAddr)), "application/json", bytes.NewReader(postBody))
	if err != nil {
		return nil, 0, fmt.Errorf("request to executor failed: %v", err)
	}
	defer func(Body io.ReadCloser) {
		err := Body.Close()
		if err != nil {
			log.Printf("Error while closing response body\n")
		}
	}(resp.Body)

	if resp.StatusCode != 200 {
		buffer, err2 := io.ReadAll(resp.Body)
		if err2 != nil {
			return nil, 0, fmt.Errorf("function invocation  %v failed with status %s: - can't get response buffer %v", req, resp.Status, err2)
		}
		return nil, 0, fmt.Errorf("function invocation %v failed with status %s: %s", req, resp.Status, buffer)
	}

	d := json.NewDecoder(resp.Body)
	response := &executor.InvocationResult{}

	err = d.Decode(response)
	if err != nil {
		return nil, 0, fmt.Errorf("Parsing executor response failed: %v", err)
	}
	return response, 0, nil
}

func executorAddress(ipAddr string) string {
	return net.JoinHostPort(ipAddr, strconv.Itoa(executor.DEFAULT_EXECUTOR_PORT))
}

// readinessProbe waits until the executor at the given address is ready.
var readinessProbe = waitForExecutor

// waitUntilReady waits until the executor of a new container is ready. If the
// factory can tell that the container has stopped, it fails immediately.
func waitUntilReady(factory Factory, id ContainerID, addr string) error {
	f, ok := factory.(interface {
		Exited(ContainerID) <-chan struct{}
	})
	if !ok {
		return readinessProbe(addr)
	}
	probe, ready := readinessProbe, make(chan error, 1)
	go func() { ready <- probe(addr) }()
	select {
	case err := <-ready:
		return err
	case <-f.Exited(id):
		output, _ := factory.GetLog(id)
		return fmt.Errorf("%s stopped before being ready: %s", id, output[max(0, len(output)-1000):])
	}
}

// SetReadinessProbe replaces the function used to wait for a new container to
// be ready (e.g., in tests).
func SetReadinessProbe(probe func(addr string) error) {
	readinessProbe = probe
}

// waitForExecutor waits until the executor at addr accepts TCP connections,
// probing it at a fixed short interval. Opening a connection is harmless,
// unlike sending an invocation, so it can be repeated freely.
func waitForExecutor(addr string) error {
	interval := time.Duration(config.GetInt(config.CONTAINER_READINESS_INTERVAL, 5)) * time.Millisecond
	timeout := time.Duration(config.GetInt(config.CONTAINER_READINESS_TIMEOUT, 30)) * time.Second
	dialTimeout := max(interval, 100*time.Millisecond)

	deadline := time.Now().Add(timeout)
	for {
		conn, err := net.DialTimeout("tcp", addr, dialTimeout)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("executor at %s not ready after %v: %v", addr, timeout, err)
		}
		time.Sleep(interval)
	}
}

func Destroy(id ContainerID) error {
	span := instrument.StartOp("remove", id)
	err := factoryOf(id).Destroy(id)
	span.End(err)
	return err
}

func GetLog(id ContainerID) (string, error) {
	return factoryOf(id).GetLog(id)
}
