package container

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/docker/docker/client"
)

// The name of an image can be a prefix of another one, e.g.,
// serverledge-python314 and serverledge-python314torch.
func TestHasImageIgnoresLongerNames(t *testing.T) {
	const present = "user/python314torch"
	docker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/images/json"):
			_, _ = w.Write([]byte(`[{"Id":"sha256:1","RepoTags":["` + present + `:latest"]}]`))
		case strings.HasSuffix(r.URL.Path, "/images/"+present+"/json"):
			_, _ = w.Write([]byte(`{"Id":"sha256:1"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"No such image"}`))
		}
	}))
	defer docker.Close()

	cli, err := client.NewClientWithOpts(client.WithHost("tcp://"+docker.Listener.Addr().String()), client.WithVersion("1.44"))
	if err != nil {
		t.Fatal(err)
	}
	factory := &DockerFactory{cli, context.Background()}
	if !factory.HasImage(present) {
		t.Errorf("%s not found", present)
	}
	if factory.HasImage("user/python314") {
		t.Errorf("user/python314 found, but only %s is present", present)
	}
}
