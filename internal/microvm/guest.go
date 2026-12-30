// Package microvm defines what the node and the init program of its microVMs
// (cmd/microvm-init) have to agree on.
package microvm

const (
	// GuestDir is a directory added to the root filesystem of the microVMs. It
	// contains the init program, its configuration, and an empty directory
	// where a writable filesystem is mounted.
	GuestDir   = "/.serverledge"
	InitPath   = GuestDir + "/init"
	ConfigPath = GuestDir + "/config.json"
	RWDir      = GuestDir + "/rw"

	// CodeDevice is the disk with the code of the function, if any. It has no
	// filesystem: its content is a tar archive, followed by zeros.
	CodeDevice = "/dev/vdb"
	// CodeDir is where the code is extracted.
	CodeDir = "/app"

	// DNSVariable is the kernel parameter with the comma-separated addresses of
	// the name servers. The kernel passes the parameters it does not know to
	// init, as environment variables.
	DNSVariable = "SERVERLEDGE_DNS"

	// IdentityPort is the vsock port where init waits for an Identity: one line
	// of JSON, to which it answers with a line that contains IdentityOK or an
	// error.
	IdentityPort = 1024
	IdentityOK   = "OK"
)

// Identity is what distinguishes a microVM from the others restored from the
// same snapshot.
type Identity struct {
	Time     int64 // Unix time in nanoseconds: the clock stops in a snapshot
	Address  string
	Netmask  string
	Gateway  string
	MAC      string
	Hostname string
	DNS      string // see DNSVariable
}

// GuestConfig is how to run the container image a root filesystem was made from.
type GuestConfig struct {
	Cmd        []string // entrypoint and arguments
	Env        []string
	WorkingDir string
	User       string // user[:group], names or numbers; empty for root
}
