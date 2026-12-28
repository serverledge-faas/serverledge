package scheduling

import (
	"testing"

	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/registration"
)

// Functions for Firecracker only go to the nodes that support it.
func TestFirecrackerPlacement(t *testing.T) {
	f := testFunction("f", 128)
	f.SupportedArchs = []string{container.X86, container.ARM}
	f.Sandbox = function.SandboxFirecracker

	old := node.LocalNode
	t.Cleanup(func() {
		node.LocalNode = old
		registration.SetNeighbors(nil, nil)
		registration.SetRemoteOffloadingTarget(nil)
	})
	node.LocalNode.Arch = container.X86
	peer := registration.NodeRegistration{NodeID: node.NodeID{Area: "edge", Key: "a", Arch: container.X86}}
	for _, supported := range []bool{false, true} {
		node.LocalNode.Firecracker, peer.Firecracker = supported, supported
		registration.SetNeighbors([]registration.NodeRegistration{peer},
			map[string]*registration.StatusInformation{"a": {AvailableMemory: 1000}})
		cloud := peer
		registration.SetRemoteOffloadingTarget(&cloud)

		if canRunHere(f) != supported {
			t.Errorf("Firecracker on this node: %t, but canRunHere returns %t", supported, !supported)
		}
		if got := edgeTargetFor(f) != nil; got != supported {
			t.Errorf("Firecracker on the peer: %t, but it is a target: %t", supported, got)
		}
		if got := cloudTargetFor(f) != nil; got != supported {
			t.Errorf("Firecracker in the cloud: %t, but it is a target: %t", supported, got)
		}
	}

	// a load balancer finds a suitable node by itself
	registration.SetRemoteOffloadingTarget(&registration.NodeRegistration{IsLoadBalancer: true})
	if cloudTargetFor(f) == nil {
		t.Error("the load balancer is not a target")
	}
}
