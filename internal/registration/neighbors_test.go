package registration

import (
	"encoding/json"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/hexablock/vivaldi"
	"github.com/serverledge-faas/serverledge/internal/node"
)

func setupNeighbors(t *testing.T, n int) {
	t.Helper()
	conf := vivaldi.DefaultConfig()
	conf.Dimensionality = 3
	var err error
	if VivaldiClient, err = vivaldi.NewClient(conf); err != nil {
		t.Fatal(err)
	}
	neighbors, neighborInfo, nearestNeighbors = map[string]NodeRegistration{}, map[string]*StatusInformation{}, nil
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("n%d", i)
		c := vivaldi.NewCoordinate(conf)
		c.Vec[0] = float64(n-i) / 100 // the last is the nearest
		neighbors[key] = NodeRegistration{NodeID: node.NodeID{Area: "edge", Key: key}, IPAddress: "127.0.0.1"}
		neighborInfo[key] = &StatusInformation{Coordinates: *c}
	}
	t.Cleanup(func() { neighbors, neighborInfo, nearestNeighbors = nil, nil, nil })
}

func TestNearestNeighbors(t *testing.T) {
	for _, c := range []struct {
		n, count int
		want     []string
	}{
		{0, 2, []string{}}, {1, 2, []string{"n0"}}, {2, 2, []string{"n1", "n0"}}, {5, 2, []string{"n4", "n3"}},
		{5, 3, []string{"n4", "n3", "n2"}}, {5, 0, []string{}}, {5, -1, []string{}},
	} {
		setupNeighbors(t, c.n)
		computeNearestNeighbors(c.count)
		got := []string{}
		for _, r := range GetNearestNeighbors() {
			got = append(got, r.Key)
		}
		if fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Errorf("%d neighbors: the nearest %d are %q, want %q", c.n, c.count, got, c.want)
		}
	}
}

// peer answers a status request with answer, or never if it is nil.
func peer(t *testing.T, answer []byte) *NodeRegistration {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	go func() {
		buffer := make([]byte, 16)
		_, addr, err := conn.ReadFromUDP(buffer)
		if err == nil && answer != nil {
			_, _ = conn.WriteToUDP(answer, addr)
		}
	}()
	return &NodeRegistration{IPAddress: "127.0.0.1", UDPPort: conn.LocalAddr().(*net.UDPAddr).Port}
}

func TestStatusOfManyFunctions(t *testing.T) {
	warm := map[string]int{}
	for i := 0; i < 200; i++ {
		warm[fmt.Sprintf("function-%d", i)] = i
	}
	answer, _ := json.Marshal(StatusInformation{AvailableWarmContainers: warm, AvailableMemory: 512})
	info, _ := statusInfoRequest(peer(t, answer))
	if info == nil || info.AvailableMemory != 512 || len(info.AvailableWarmContainers) != 200 {
		t.Errorf("status: %+v", info)
	}
}

// A peer that does not answer must not stop the monitoring.
func TestStatusOfASilentPeer(t *testing.T) {
	done := make(chan *StatusInformation, 1)
	go func() {
		info, _ := statusInfoRequest(peer(t, nil))
		done <- info
	}()
	select {
	case info := <-done:
		if info != nil {
			t.Errorf("status: %+v", info)
		}
	case <-time.After(5 * time.Second):
		t.Error("still waiting")
	}
}
