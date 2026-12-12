package container

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"time"

	"github.com/serverledge-faas/serverledge/internal/function"

	"github.com/serverledge-faas/serverledge/internal/executor"
)

// CreateContainer creates and starts a new container.
func CreateContainer(f *function.Function, forceImagePull bool) (*Container, error) {
	image, err := getImageForFunction(f)
	if err != nil {
		return nil, err
	}
	if forceImagePull {
		err := cf.PullImage(image)
		if err != nil {
			return nil, err
		}
	}
	return newContainer(image, f.TarFunctionCode, &ContainerOptions{
		MemoryMB: f.MemoryMB,
		CPUQuota: f.CPUDemand,
	})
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
func newContainer(image, codeTar string, opts *ContainerOptions) (*Container, error) {
	contID, err := cf.Create(image, opts) // cf = container factory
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
		err = cf.CopyToContainer(contID, r, "/app/")
		if err != nil {
			log.Printf("Failed code copy\n")
			return cleanup(err)
		}
	}

	// Starts the container after copying the code in it
	err = cf.Start(contID)
	if err != nil {
		return cleanup(err)
	}

	// The address is assigned when the container starts and does not change
	// afterwards (containers are never restarted): we look it up only once.
	ipAddr, err := cf.GetIPAddress(contID)
	if err != nil {
		return cleanup(fmt.Errorf("failed to retrieve IP address for container: %v", err))
	}

	container := &Container{
		ID:            contID,
		RequestsCount: 0,
		MemoryMB:      opts.MemoryMB,
		CPUDemand:     opts.CPUQuota,
		IPAddress:     ipAddr,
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
	return cf.GetIPAddress(cont.ID)
}

// Execute interacts with the Executor running in the container to invoke the
// function through a HTTP request.
func Execute(cont *Container, req *executor.InvocationRequest) (*executor.InvocationResult, time.Duration, error) {
	ipAddr, err := ipAddressOf(cont)
	if err != nil {
		return nil, 0, fmt.Errorf("Failed to retrieve IP address for container: %v", err)
	}

	postBody, _ := json.Marshal(req)
	postBodyB := bytes.NewBuffer(postBody) // this buffer will be erased after send
	resp, waitDuration, err := sendPostRequestWithRetries(fmt.Sprintf("http://%s:%d/invoke", ipAddr,
		executor.DEFAULT_EXECUTOR_PORT), postBodyB)
	if err != nil {
		if resp != nil {
			buffer, err2 := io.ReadAll(resp.Body)
			if err2 != nil {
				return nil, waitDuration, fmt.Errorf("request to executor failed: %v - can't get response buffer: %v", err, err2)
			}
			return nil, waitDuration, fmt.Errorf("request to executor failed: %v - response: %s", err, buffer)
		}
		return nil, waitDuration, fmt.Errorf("request to executor failed: %v", err)
	}

	if resp.StatusCode != 200 {
		buffer, err2 := io.ReadAll(resp.Body)
		if err2 != nil {
			return nil, waitDuration, fmt.Errorf("function invocation  %v failed with status %s: - can't get response buffer %v", req, resp.Status, err2)
		}
		return nil, waitDuration, fmt.Errorf("function invocation %v failed with status %s: %s", req, resp.Status, buffer)
	}
	defer func(Body io.ReadCloser) {
		err := Body.Close()
		if err != nil {
			log.Printf("Error while closing response body\n")
		}
	}(resp.Body)

	d := json.NewDecoder(resp.Body)
	response := &executor.InvocationResult{}

	err = d.Decode(response)
	if err != nil {
		return nil, waitDuration, fmt.Errorf("Parsing executor response failed: %v", err)
	}
	return response, waitDuration, nil
}

func GetMemoryMB(id ContainerID) (int64, error) {
	return cf.GetMemoryMB(id)
}

func Destroy(id ContainerID) error {
	return cf.Destroy(id)
}

func GetLog(id ContainerID) (string, error) {
	return cf.GetLog(id)
}

func sendPostRequestWithRetries(url string, body *bytes.Buffer) (*http.Response, time.Duration, error) {
	const TIMEOUT_MILLIS = 30000
	const MAX_BACKOFF_MILLIS = 1000
	var backoffMillis = 50
	var totalWaitMillis = 0
	var attempts = 1

	var err error

	for totalWaitMillis < TIMEOUT_MILLIS {
		resp, err := http.Post(url, "application/json", body)
		if err == nil {
			return resp, time.Duration(totalWaitMillis * int(time.Millisecond)), err
		} else if attempts > 3 {
			// It is common to have a failure after a cold start, so
			// we avoid logging failures on the first attempt(s)
			log.Printf("Warning: Retrying POST to executor (attempts: %d): %v\n", attempts, err)
		}

		time.Sleep(time.Duration(backoffMillis * int(time.Millisecond)))
		totalWaitMillis += backoffMillis
		attempts += 1

		if backoffMillis < MAX_BACKOFF_MILLIS {
			backoffMillis = minInt(backoffMillis*2, MAX_BACKOFF_MILLIS)
		}
	}

	return nil, time.Duration(totalWaitMillis * int(time.Millisecond)), fmt.Errorf("exceeded max number of retries: %v", err)
}

func minInt(a, b int) int {
	if a <= b {
		return a
	} else {
		return b
	}
}
