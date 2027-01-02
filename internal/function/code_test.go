package function

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/blobstore"
	"github.com/serverledge-faas/serverledge/internal/cache"
	"github.com/serverledge-faas/serverledge/utils"
)

func encode(code string) string { return base64.StdEncoding.EncodeToString([]byte(code)) }

// putRecord writes the function to etcd as it is, like the versions of
// Serverledge without the blob store.
func putRecord(t *testing.T, f *Function) {
	t.Helper()
	payload, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	cli, err := utils.GetEtcdClient()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cli.Put(context.Background(), f.getEtcdKey(), string(payload)); err != nil {
		t.Fatal(err)
	}
}

func save(t *testing.T, name, code string, version int64) {
	t.Helper()
	f := &Function{Name: name, TarFunctionCode: encode(code), Version: version}
	if err := f.SaveToEtcd(); err != nil {
		t.Fatal(err)
	}
	if f.TarFunctionCode != encode(code) || f.Code != nil {
		t.Errorf("the function has been modified: %+v", f)
	}
}

// fromEtcd reads the definition as another node would.
func fromEtcd(t *testing.T, name string) *Function {
	t.Helper()
	cache.GetCacheInstance().Delete(name)
	f, ok := GetFunction(name)
	if !ok {
		t.Fatalf("%s not found", name)
	}
	return f
}

func readCode(t *testing.T, f *Function) string {
	t.Helper()
	r, err := f.OpenCode()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	code, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(code)
}

func storedCode(t *testing.T, name string) []string {
	t.Helper()
	storage, err := getCodeStorage()
	if err != nil {
		t.Fatal(err)
	}
	keys, err := storage.store.List(context.Background(), codePrefix(name))
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(keys)
	return keys
}

func TestCodeIsNotInTheRecord(t *testing.T) {
	code := strings.Repeat("0123456789", 300000) // in base64 it would not fit in etcd
	save(t, "f", code, 1)
	defer (&Function{Name: "f"}).Delete()
	f := fromEtcd(t, "f")
	if f.TarFunctionCode != "" || f.Code == nil || f.Code.Size != int64(len(code)) {
		t.Errorf("wrong record: %d bytes of code, %+v", len(f.TarFunctionCode), f.Code)
	}
	if readCode(t, f) != code {
		t.Error("wrong code")
	}
	if !f.Equals(&Function{Name: "f", TarFunctionCode: encode(code)}) || f.Equals(&Function{Name: "f", TarFunctionCode: encode("x")}) {
		t.Error("the comparison of functions ignores where the code is")
	}
}

func TestOldCodeIsDeleted(t *testing.T) {
	save(t, "f", "one", 1)
	old := fromEtcd(t, "f")
	save(t, "f/", "another function", 1)
	save(t, "f", "two", 2)
	if code := readCode(t, old); code != "one" { // other nodes may still need it
		t.Errorf("code %q", code)
	}
	save(t, "f", "three", 3)
	if keys := storedCode(t, "f"); !slices.Equal(keys, []string{"code/f/2", "code/f/3"}) {
		t.Errorf("keys %v", keys)
	}
	if code := readCode(t, fromEtcd(t, "f")); code != "three" {
		t.Errorf("code %q", code)
	}

	for _, name := range []string{"f", "f/"} {
		if err := (&Function{Name: name}).Delete(); err != nil {
			t.Fatal(err)
		}
		if keys := storedCode(t, name); len(keys) > 0 {
			t.Errorf("keys %v", keys)
		}
	}
}

// The clock of the node that updates the function is behind that of the one that created it.
func TestUpdateWithLowerVersion(t *testing.T) {
	save(t, "f", "one", 100)
	save(t, "f", "two", 50)
	defer (&Function{Name: "f"}).Delete()
	if code := readCode(t, fromEtcd(t, "f")); code != "two" {
		t.Errorf("code %q", code)
	}
}

// The code of the definition in the cache of a node is deleted by another one:
// after a failure, the node reads the new definition.
func TestDeletedCode(t *testing.T) {
	save(t, "f", "never used", 1)
	defer (&Function{Name: "f"}).Delete()
	f, _ := GetFunction("f")
	storage, _ := getCodeStorage()
	if err := storage.store.Delete(context.Background(), f.Code.Key); err != nil {
		t.Fatal(err)
	}
	putRecord(t, &Function{Name: "f", TarFunctionCode: encode("new")})
	if _, err := f.OpenCode(); !errors.Is(err, blobstore.ErrNotFound) {
		t.Errorf("error %v", err)
	}
	if f, _ = GetFunction("f"); readCode(t, f) != "new" {
		t.Error("the old definition is still in the cache")
	}
}

func TestCodeInTheRecord(t *testing.T) {
	putRecord(t, &Function{Name: "old", TarFunctionCode: encode("code")})
	defer (&Function{Name: "old"}).Delete()
	if code := readCode(t, fromEtcd(t, "old")); code != "code" {
		t.Errorf("code %q", code)
	}
}

func TestCodeFromURL(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/f.tar" {
			http.NotFound(w, r)
			return
		}
		io.WriteString(w, "code")
	}))
	defer server.Close()

	save(t, "f", server.URL+"/f.tar", 1)
	defer (&Function{Name: "f"}).Delete()
	if code := readCode(t, fromEtcd(t, "f")); code != "code" {
		t.Errorf("code %q", code)
	}
	if keys := storedCode(t, "f"); len(keys) > 0 {
		t.Errorf("keys %v", keys)
	}
	if _, err := (&Function{Name: "g", TarFunctionCode: encode(server.URL + "/g.tar")}).OpenCode(); err == nil {
		t.Error("an error page has been used as code")
	}
}

func TestNoCode(t *testing.T) {
	if r, err := (&Function{Name: "custom"}).OpenCode(); r != nil || err != nil {
		t.Errorf("code %v, error %v", r, err)
	}
}

func TestRejectedCode(t *testing.T) {
	large := &Function{Name: "f", TarFunctionCode: encode(strings.Repeat("x", 5*1024*1024))}
	if err := large.SaveToEtcd(); !errors.Is(err, blobstore.ErrTooLarge) {
		t.Errorf("error %v", err)
	}
	if err := (&Function{Name: "f", TarFunctionCode: "not base64!"}).SaveToEtcd(); !errors.Is(err, ErrInvalidCode) {
		t.Errorf("error %v", err)
	}
	if _, ok := GetFunction("f"); ok {
		t.Error("the function has been registered")
	}
}
