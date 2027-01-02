package blobstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/spf13/viper"
	"go.etcd.io/etcd/server/v3/embed"
)

func testStore(t *testing.T, s Store, size int) {
	ctx := context.Background()
	put := func(key string, data []byte) {
		t.Helper()
		if err := s.Put(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
	}
	list := func(want ...string) {
		t.Helper()
		keys, err := s.List(ctx, "test/a/")
		slices.Sort(keys)
		if err != nil || !slices.Equal(keys, want) {
			t.Errorf("keys %v, error %v", keys, err)
		}
	}
	data := bytes.Repeat([]byte{0, 1, 2, 255}, size/4)
	put("test/a/1", data)
	put("test/a/2", []byte("x"))
	put("test/ab/1", []byte("y"))
	list("test/a/1", "test/a/2")

	r, err := s.Get(ctx, "test/a/1")
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	r.Close()
	if err != nil || !bytes.Equal(got, data) {
		t.Errorf("read %d bytes, error %v", len(got), err)
	}

	for _, key := range []string{"test/a/1", "test/a/1", "test/a/2", "test/ab/1"} { // one is deleted twice
		if err := s.Delete(ctx, key); err != nil {
			t.Error(err)
		}
	}
	list()
	if _, err := s.Get(ctx, "test/a/1"); !errors.Is(err, ErrNotFound) {
		t.Errorf("error %v", err)
	}
}

func TestEtcd(t *testing.T) {
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogOutputs = []string{"/dev/null"}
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

	testStore(t, etcdStore{}, 1400*1024)
	// beyond the limits of etcd, of its gRPC server, and of our client
	for _, mb := range []int{2, 5, 20} {
		err := etcdStore{}.Put(context.Background(), "large", bytes.NewReader(make([]byte, mb<<20)), int64(mb<<20))
		if !errors.Is(err, ErrTooLarge) {
			t.Errorf("%d MB: error %v", mb, err)
		}
	}
}

// TestS3 needs a server, and the credentials in AWS_ACCESS_KEY_ID and
// AWS_SECRET_ACCESS_KEY.
func TestS3(t *testing.T) {
	endpoint, bucket := os.Getenv("SERVERLEDGE_TEST_S3_ENDPOINT"), os.Getenv("SERVERLEDGE_TEST_S3_BUCKET")
	if endpoint == "" || bucket == "" {
		t.Skip("SERVERLEDGE_TEST_S3_ENDPOINT and SERVERLEDGE_TEST_S3_BUCKET are not set")
	}
	defer viper.Reset()
	viper.Set(config.BLOBSTORE_TYPE, TypeS3)
	viper.Set(config.BLOBSTORE_S3_ENDPOINT, endpoint)
	viper.Set(config.BLOBSTORE_S3_BUCKET, bucket)
	viper.Set(config.BLOBSTORE_S3_REGION, os.Getenv("SERVERLEDGE_TEST_S3_REGION"))
	s, err := New()
	if err != nil {
		t.Fatal(err)
	}
	testStore(t, s, 1<<20)
	testStore(t, s, 40<<20) // in many parts

	viper.Set(config.BLOBSTORE_S3_BUCKET, bucket+"-missing")
	if s, err = New(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(context.Background(), "x"); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("missing bucket: error %v", err)
	}
}

func TestInvalidConfiguration(t *testing.T) {
	defer viper.Reset()
	for _, c := range []map[string]string{
		{config.BLOBSTORE_TYPE: "ftp"},
		{config.BLOBSTORE_TYPE: TypeS3},
		{config.BLOBSTORE_TYPE: TypeS3, config.BLOBSTORE_S3_ENDPOINT: "127.0.0.1:9000", config.BLOBSTORE_S3_BUCKET: "b"},
		{config.BLOBSTORE_TYPE: TypeS3, config.BLOBSTORE_S3_ENDPOINT: "http://127.0.0.1:9000"},
	} {
		viper.Reset()
		for k, v := range c {
			viper.Set(k, v)
		}
		if _, err := New(); err == nil {
			t.Errorf("accepted: %v", c)
		}
	}
}

func newTestCache(t *testing.T) *Cache {
	return &Cache{dir: t.TempDir(), maxBytes: 250}
}

func hashOf(data string) string {
	sum := sha256.Sum256([]byte(data))
	return hex.EncodeToString(sum[:])
}

func open(c *Cache, data string, fetches *atomic.Int32) (string, error) {
	r, err := c.Open(hashOf(data), int64(len(data)), func(context.Context) (io.ReadCloser, error) {
		fetches.Add(1)
		time.Sleep(20 * time.Millisecond)
		return io.NopCloser(strings.NewReader(data)), nil
	})
	if err != nil {
		return "", err
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	return string(got), err
}

func TestCacheFetchesOnce(t *testing.T) {
	c := newTestCache(t)
	var fetches atomic.Int32
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if got, err := open(c, "data", &fetches); got != "data" || err != nil {
				t.Errorf("got %q, error %v", got, err)
			}
		}()
	}
	wg.Wait()
	if n := fetches.Load(); n != 1 {
		t.Errorf("%d fetches", n)
	}

	// a truncated file is replaced
	if err := os.WriteFile(filepath.Join(c.dir, hashOf("data")), []byte("da"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := open(c, "data", &fetches); got != "data" || err != nil || fetches.Load() != 2 {
		t.Errorf("got %q, error %v, %d fetches", got, err, fetches.Load())
	}
}

func TestCacheRejectsWrongData(t *testing.T) {
	c := newTestCache(t)
	_, err := c.Open(hashOf("data"), 4, func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("atad")), nil
	})
	if err == nil {
		t.Error("corrupted blob accepted")
	}
	if files, _ := os.ReadDir(c.dir); len(files) > 0 {
		t.Errorf("files left: %v", files)
	}
}

func TestCacheEviction(t *testing.T) {
	c := newTestCache(t) // for two of these blobs
	var fetches atomic.Int32
	blobs := make([]string, 4)
	for i := range blobs {
		blobs[i] = strings.Repeat(string(rune('a'+i)), 100)
	}
	age := func(blob string, d time.Duration) {
		then := time.Now().Add(-d)
		if err := os.Chtimes(filepath.Join(c.dir, hashOf(blob)), then, then); err != nil {
			t.Fatal(err)
		}
	}
	cached := func(want ...string) {
		t.Helper()
		for _, b := range blobs {
			_, err := os.Stat(filepath.Join(c.dir, hashOf(b)))
			if (err == nil) != slices.Contains(want, b) {
				t.Errorf("blob %c: %v", b[0], err)
			}
		}
	}
	open(c, blobs[0], &fetches)
	open(c, blobs[1], &fetches)
	age(blobs[0], 2*time.Hour)
	age(blobs[1], time.Hour)
	open(c, blobs[0], &fetches) // now blob 1 is the least recently used
	open(c, blobs[2], &fetches)
	cached(blobs[0], blobs[2])
	open(c, blobs[3], &fetches) // the others have just been used
	cached(blobs[0], blobs[2], blobs[3])
}
