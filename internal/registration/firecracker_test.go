package registration

import "testing"

func TestParseFirecrackerCapability(t *testing.T) {
	for payload, want := range map[string]bool{
		"10.0.0.1;1323;9876;amd64":             false, // also from nodes with a previous version
		"10.0.0.1;1323;9876;amd64;firecracker": true,
		"10.0.0.1;1323;9876;amd64;other":       false,
	} {
		r, err := parseEtcdRegisteredNode("edge", "n", []byte(payload))
		if err != nil || r.Firecracker != want || r.Arch != "amd64" {
			t.Errorf("%s: got %+v (%v), want Firecracker: %t", payload, r, err, want)
		}
	}
}
