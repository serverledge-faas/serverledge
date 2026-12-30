package container

// RuntimeInfo contains information about a supported function runtime env.
type RuntimeInfo struct {
	Image                string
	InvocationCmd        []string
	ConcurrencySupported bool
	Architectures        []string
	Snapshots            SnapshotSupport
}

// SnapshotSupport tells if, and when, a snapshot can be taken of a microVM with
// a given runtime.
type SnapshotSupport int

const (
	// NoSnapshots is for runtimes whose instances, if restored from the same
	// snapshot, may generate the same random numbers, even for cryptography
	// (e.g., OpenSSL keeps the state of its generator in the process).
	NoSnapshots SnapshotSupport = iota
	// SnapshotWhenReady is for runtimes that take the random numbers for
	// cryptography from the kernel, which are always different.
	SnapshotWhenReady
	// SnapshotAfterLoad is for runtimes whose executor can load a function
	// without running it, and then initializes the random number generators at
	// the first invocation (see docs/executor.md).
	SnapshotAfterLoad
)

const CUSTOM_RUNTIME = "custom"
const X86 = "amd64"
const ARM = "arm64"

var refreshedImages = map[string]bool{}

var RuntimeToInfo = map[string]RuntimeInfo{
	"python314":        {"grussorusso/serverledge-python314", []string{"python", "/entrypoint.py"}, true, []string{X86, ARM}, SnapshotAfterLoad},
	"nodejs17ng":       {"grussorusso/serverledge-nodejs17ng", []string{}, false, []string{X86, ARM}, NoSnapshots},
	"go125":            {"grussorusso/serverledge-go125", []string{"/entrypoint.sh"}, true, []string{X86, ARM}, SnapshotWhenReady},
	"python312ml":      {"grussorusso/serverledge-python312ml", []string{"python", "/entrypoint.py"}, true, []string{X86, ARM}, NoSnapshots},
	"python314sklearn": {"grussorusso/serverledge-python314sklearn", []string{"python", "/entrypoint.py"}, true, []string{X86, ARM}, SnapshotAfterLoad},
	"python314torch":   {"grussorusso/serverledge-python314torch", []string{"python", "/entrypoint.py"}, true, []string{X86, ARM}, SnapshotAfterLoad},
}

// CustomRuntimeToInfo Map to keep track of architectures compatible with each custom runtime image associated with a function registered
// by users
var CustomRuntimeToInfo = map[string]RuntimeInfo{}
