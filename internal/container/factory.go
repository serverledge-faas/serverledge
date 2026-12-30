package container

import (
	"fmt"
	"io"

	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/instrument"
)

// A Factory to create and manage container.
type Factory interface {
	Create(string, *ContainerOptions) (ContainerID, error)
	CopyToContainer(ContainerID, io.Reader, string) error
	Start(ContainerID) error
	Destroy(ContainerID) error
	HasImage(string) bool
	PullImage(string) error
	GetIPAddress(ContainerID) (string, error)
	GetLog(id ContainerID) (string, error)
	GetImageArchitectures(string) ([]string, error)
}

// ContainerOptions contains options for container creation.
type ContainerOptions struct {
	Cmd      []string
	Env      []string
	MemoryMB int64
	CPUQuota float64
	Snapshot *SnapshotOptions // nil if the function must not use snapshots
}

// SnapshotOptions is what a snapshotter needs to know of the function.
type SnapshotOptions struct {
	Function string // name
	Handler  string
	When     SnapshotSupport // not NoSnapshots
}

// A snapshotter is a Factory that can take snapshots of its containers. New
// containers of the same function are then started from them (by Start).
type snapshotter interface {
	// TakeSnapshot takes a snapshot of a container that is ready and has not
	// received any request, if useful. An error means that the container
	// cannot be used any more.
	TakeSnapshot(ContainerID) error
	// DeleteSnapshots deletes the snapshots of a function.
	DeleteSnapshots(function string)
}

// DeleteSnapshots deletes the snapshots of a function on this node, if any.
func DeleteSnapshots(function string) {
	if s, ok := fcFactory.(snapshotter); ok {
		s.DeleteSnapshots(function)
	}
}

type ContainerID = string

type Container struct {
	ID             ContainerID
	RequestsCount  int16
	ExpirationTime int64
	MemoryMB       int64   // memory limit set at creation
	CPUDemand      float64 // CPU demand of the function at creation
	IPAddress      string  // address of the executor, set when the container starts
	// FunctionVersion is the Version of the function definition the
	// container was created from (its code).
	FunctionVersion int64
	// Discard is set when the container must be removed instead of
	// becoming idle (e.g., it is broken).
	Discard bool
	// Creation: how long the creation took, if instrumentation was on.
	Creation *instrument.CreationTiming
}

// cf is the container factory for the node
var cf Factory

func GetFactory() Factory {
	return cf
}

// SetFactory replaces the container factory of the node (e.g., with a fake
// one in tests).
func SetFactory(f Factory) {
	cf = f
}

// fcFactory is the factory for functions that run in Firecracker microVMs, or
// nil if this node does not support them.
var fcFactory Factory

// SetFirecrackerFactory replaces the factory for microVMs (e.g., in tests).
func SetFirecrackerFactory(f Factory) {
	fcFactory = f
}

// factoryFor returns the factory for the containers of a function.
func factoryFor(f *function.Function) (Factory, error) {
	if !f.NeedsFirecracker() {
		return cf, nil
	}
	if fcFactory == nil {
		return nil, fmt.Errorf("function %s needs Firecracker, which is not enabled on this node", f.Name)
	}
	return fcFactory, nil
}

// factoryOf returns the factory that created a container.
func factoryOf(id ContainerID) Factory {
	if fcFactory != nil && isMicroVM(id) {
		return fcFactory
	}
	return cf
}
