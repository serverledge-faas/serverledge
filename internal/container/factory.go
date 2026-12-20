package container

import (
	"io"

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
	GetMemoryMB(id ContainerID) (int64, error)
	GetLog(id ContainerID) (string, error)
	GetImageArchitectures(string) ([]string, error)
}

// ContainerOptions contains options for container creation.
type ContainerOptions struct {
	Cmd      []string
	Env      []string
	MemoryMB int64
	CPUQuota float64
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
