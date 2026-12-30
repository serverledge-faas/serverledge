package function

import (
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/spf13/viper"
	"go.etcd.io/etcd/server/v3/embed"
)

// The code of all the functions together exceeds the maximum size of a message
// from etcd (10 MB), though that of each does not.
func TestListLargeFunctions(t *testing.T) {
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogOutputs = []string{"/dev/null"}
	cfg.MaxRequestBytes = 4 * 1024 * 1024
	anyPort := []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.ListenClientUrls, cfg.ListenPeerUrls = anyPort, anyPort
	etcd, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer etcd.Close()
	select {
	case <-etcd.Server.ReadyNotify():
	case <-time.After(30 * time.Second):
		t.Fatal("etcd did not start")
	}
	viper.Set(config.ETCD_ADDRESS, etcd.Clients[0].Addr().String())

	const n = 6
	code := strings.Repeat("x", 2*1024*1024)
	for i := range n {
		f := Function{Name: fmt.Sprintf("f%d", i), MemoryMB: int64(128 * (i + 1)), TarFunctionCode: code}
		if err := f.SaveToEtcd(); err != nil {
			t.Fatal(err)
		}
	}

	names, err := GetAll()
	if err != nil || len(names) != n || names[0] != "f0" {
		t.Errorf("names %v, error %v", names, err)
	}
	details, err := GetAllDescriptions()
	if err != nil || len(details) != n {
		t.Fatalf("%d functions, error %v", len(details), err)
	}
	for i, d := range details {
		if d.Name != fmt.Sprintf("f%d", i) || d.MemoryMB != int64(128*(i+1)) {
			t.Errorf("function %d: %+v", i, d)
		}
	}
}

func TestEqualsSandbox(t *testing.T) {
	unset, docker, firecracker := &Function{Name: "f"}, &Function{Name: "f", Sandbox: SandboxDocker}, &Function{Name: "f", Sandbox: SandboxFirecracker}
	if !unset.Equals(docker) {
		t.Error("Docker is not the default sandbox")
	}
	if unset.Equals(firecracker) {
		t.Error("functions with different sandboxes are equal")
	}
}

func TestEqualsNoSnapshot(t *testing.T) {
	if (&Function{Name: "f"}).Equals(&Function{Name: "f", NoSnapshot: true}) {
		t.Error("excluding a function from snapshots does not change it")
	}
}
