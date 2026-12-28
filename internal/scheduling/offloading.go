package scheduling

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"time"

	"github.com/serverledge-faas/serverledge/internal/client"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/registration"
)

// Offloading choice caching
var offloadingCache = make(map[string]*registration.NodeRegistration)
var cacheExpiration = make(map[string]time.Time)
var CacheValidity = 60 * time.Second
var NoSuitableNode = errors.New("no node supporting the function's runtime found")
var NoNeighbors = errors.New("the list of neighbors is empty")

func pickEdgeNodeForOffloading(r *scheduledRequest) (url string, err error) {
	// check cache first
	cached, ok := offloadingCache[r.Fun.Name]
	if ok && time.Now().Before(cacheExpiration[r.Fun.Name]) {
		return cached.APIUrl(), nil
	}

	// select best node
	nearestNeighbors := registration.GetNearestNeighbors()
	if nearestNeighbors == nil {
		return "", NoNeighbors
	}

	neighborStatus := registration.GetFullNeighborInfo()

	var bestNode *registration.NodeRegistration
	maxMem := int64(0)

	for _, nodeReg := range nearestNeighbors {
		status, ok := neighborStatus[nodeReg.Key]
		if !ok {
			continue
		}
		if r.Fun.CanRunOn(nodeReg.Arch, nodeReg.Firecracker) && status.AvailableMemory > maxMem {
			maxMem = status.AvailableMemory
			bestNode = &nodeReg
		}
	}

	if bestNode != nil {
		cacheValidityInt := config.GetInt(config.OFFLOADING_CACHE_VALIDITY, 60)
		CacheValidity = time.Duration(cacheValidityInt) * time.Second
		offloadingCache[r.Fun.Name] = bestNode
		cacheExpiration[r.Fun.Name] = time.Now().Add(CacheValidity)
		return bestNode.APIUrl(), nil
	}

	return "", NoSuitableNode
}

// Values of scheduledRequest.target.
const (
	targetCloud = "cloud" // the remote area
	targetEdge  = "edge"  // a peer in the area of this node
)

// edgeTargetFor returns the peer that a request of f is offloaded to, or nil if
// there is none: one of the nearest that can run f and has enough memory, free
// or used by idle containers only. It is drawn at random, with probabilities
// proportional to that memory, so that the requests of many nodes, which know
// the status of their peers with some delay, do not all go to the same one.
func edgeTargetFor(f *function.Function) *registration.NodeRegistration {
	peers, status := registration.GetNearestNeighbors(), registration.GetFullNeighborInfo()
	available := func(p *registration.NodeRegistration) float64 {
		s, ok := status[p.Key]
		if !ok || !f.CanRunOn(p.Arch, p.Firecracker) || s.AvailableMemory < f.MemoryMB {
			return 0
		}
		return float64(s.AvailableMemory)
	}
	total := 0.0
	for i := range peers {
		total += available(&peers[i])
	}
	x := rand.Float64() * total
	var target *registration.NodeRegistration
	for i := range peers {
		if m := available(&peers[i]); m > 0 {
			target = &peers[i]
			if x < m {
				break
			}
			x -= m
		}
	}
	return target
}

func Offload(r *scheduledRequest, serverUrl string) error {
	// Prepare request
	request := client.InvocationRequest{Params: r.Params, QoSClass: r.Class, QoSMaxRespT: r.MaxRespT, ReturnOutput: r.ReturnOutput}
	invocationBody, err := json.Marshal(request)
	if err != nil {
		log.Print(err)
		return err
	}
	sendingTime := time.Now() // used to compute latency later on
	resp, err := offloadingClient.Post(serverUrl+"/invoke/"+r.Fun.Name, "application/json",
		bytes.NewBuffer(invocationBody))
	if err != nil {
		log.Print(err)
		return err
	}
	defer closeBody(resp)
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode == http.StatusTooManyRequests {
			return node.OutOfResourcesErr
		}
		return fmt.Errorf("Remote returned: %v", resp.StatusCode)
	}

	var response function.Response
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if err = json.Unmarshal(body, &response); err != nil {
		return err
	}
	now := time.Now()

	originalArrivalTime := r.Arrival
	if r.Timing != nil {
		response.ExecutionReport.Timing = r.Timing // that of this node, not of the remote one
	}
	r.ExecutionReport = &response.ExecutionReport // switching execution report
	r.ResponseTime = now.Sub(originalArrivalTime).Seconds()
	r.OffloadLatency = now.Sub(sendingTime).Seconds() - r.Duration - r.InitTime
	r.offloaded = true

	return nil
}

// closeBody reads what is left of a response and closes it, so that its
// connection can be used again, also after an error.
func closeBody(resp *http.Response) {
	_, _ = io.Copy(io.Discard, resp.Body)
	if err := resp.Body.Close(); err != nil {
		log.Printf("Error while closing offload response body: %v\n", err)
	}
}

func OffloadAsync(r *function.Request, serverUrl string) error {
	// Prepare request
	request := client.InvocationRequest{Params: r.Params,
		QoSClass:    r.Class,
		QoSMaxRespT: r.MaxRespT,
		Async:       true}
	invocationBody, err := json.Marshal(request)
	if err != nil {
		log.Print(err)
		return err
	}
	resp, err := offloadingClient.Post(serverUrl+"/invoke/"+r.Fun.Name, "application/json",
		bytes.NewBuffer(invocationBody))

	if err != nil {
		log.Print(err)
		return err
	}
	defer closeBody(resp)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("Remote returned: %v", resp.StatusCode)
	}

	// there is nothing to wait for
	return nil
}
