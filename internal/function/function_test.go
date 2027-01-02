package function

import (
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/cache"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/spf13/viper"
	"go.etcd.io/etcd/server/v3/embed"
)

// The tests share an etcd server, as the client is never replaced. They must
// delete their functions.
func TestMain(m *testing.M) {
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
	dir, err := os.MkdirTemp("", "function-test-")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)
	cfg := embed.NewConfig()
	cfg.Dir = filepath.Join(dir, "etcd")
	cfg.LogOutputs = []string{"/dev/null"}
	cfg.MaxRequestBytes = 4 * 1024 * 1024
	anyPort := []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.ListenClientUrls, cfg.ListenPeerUrls = anyPort, anyPort
	etcd, err := embed.StartEtcd(cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer etcd.Close()
	select {
	case <-etcd.Server.ReadyNotify():
	case <-time.After(30 * time.Second):
		log.Fatal("etcd did not start")
	}
	viper.Set(config.ETCD_ADDRESS, etcd.Clients[0].Addr().String())
	viper.Set(config.BLOBSTORE_CACHE_DIR, filepath.Join(dir, "blobs"))
	cache.Size = 100
	return m.Run()
}

// The code of all the functions together exceeds the maximum size of a message
// from etcd (10 MB), though that of each does not. The records include the code,
// as before the blob store existed.
func TestListLargeFunctions(t *testing.T) {
	const n = 6
	code := strings.Repeat("x", 2*1024*1024)
	for i := range n {
		f := Function{Name: fmt.Sprintf("f%d", i), MemoryMB: int64(128 * (i + 1)), TarFunctionCode: code}
		putRecord(t, &f)
		defer f.Delete()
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
