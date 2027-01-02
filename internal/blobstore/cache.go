package blobstore

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"golang.org/x/sync/singleflight"
)

const (
	defaultCacheMB = 1024
	fetchTimeout   = 5 * time.Minute
	// Files used more recently than this are never evicted: a container may be
	// about to read them.
	evictionMinAge = time.Minute
)

// Cache keeps blobs on the disk of the node, in files named after their SHA-256.
type Cache struct {
	dir      string
	maxBytes int64
	fetches  singleflight.Group
	evicting sync.Mutex
}

// NewCache creates the directory of the cache, if needed.
func NewCache() (*Cache, error) {
	dir := config.GetString(config.BLOBSTORE_CACHE_DIR, "")
	if dir == "" {
		cacheDir, err := os.UserCacheDir()
		if err != nil {
			cacheDir = "/var/cache"
		}
		dir = filepath.Join(cacheDir, "serverledge", "blobs")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("cannot create %s: %w", config.BLOBSTORE_CACHE_DIR, err)
	}
	return &Cache{dir: dir, maxBytes: int64(config.GetInt(config.BLOBSTORE_CACHE_MAX_SIZE, defaultCacheMB)) << 20}, nil
}

// Open returns the blob with the given SHA-256 and size. If it is not in the
// cache, fetch gets it: only once, if there are concurrent calls.
func (c *Cache) Open(hash string, size int64, fetch func(context.Context) (io.ReadCloser, error)) (io.ReadCloser, error) {
	path := filepath.Join(c.dir, hash)
	if f := openCached(path, size); f != nil {
		return f, nil
	}
	_, err, _ := c.fetches.Do(hash, func() (any, error) {
		if f := openCached(path, size); f != nil { // fetched in the meantime
			return nil, f.Close()
		}
		if err := c.fetch(path, hash, size, fetch); err != nil {
			return nil, err
		}
		c.evict()
		return nil, nil
	})
	if err != nil {
		return nil, err
	}
	return os.Open(path)
}

// openCached returns nil if the file is missing, or truncated (e.g., by a crash
// of the system).
func openCached(path string, size int64) *os.File {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	if info, err := f.Stat(); err != nil || info.Size() != size {
		f.Close()
		return nil
	}
	now := time.Now()
	_ = os.Chtimes(path, now, now) // for the eviction
	return f
}

func (c *Cache) fetch(path, hash string, size int64, fetch func(context.Context) (io.ReadCloser, error)) error {
	ctx, cancel := context.WithTimeout(context.Background(), fetchTimeout)
	defer cancel()
	r, err := fetch(ctx)
	if err != nil {
		return err
	}
	defer r.Close()

	// Other nodes on this host may share the directory: the file must appear
	// only when it is complete.
	tmp, err := os.CreateTemp(c.dir, "tmp-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // fails if it has been renamed
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), r)
	if errClose := tmp.Close(); err == nil {
		err = errClose
	}
	if err != nil {
		return fmt.Errorf("could not fetch blob: %w", err)
	}
	if sum := hex.EncodeToString(h.Sum(nil)); sum != hash || n != size {
		return fmt.Errorf("corrupted blob: %d bytes with SHA-256 %s, instead of %d with %s", n, sum, size, hash)
	}
	return os.Rename(tmp.Name(), path)
}

// evict removes the least recently used files, if the cache is too large.
func (c *Cache) evict() {
	c.evicting.Lock()
	defer c.evicting.Unlock()
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		log.Printf("Could not read the cache of blobs: %v", err)
		return
	}
	var files []os.FileInfo
	var total int64
	for _, e := range entries {
		if info, err := e.Info(); err == nil && info.Mode().IsRegular() {
			files = append(files, info)
			total += info.Size()
		}
	}
	slices.SortFunc(files, func(a, b os.FileInfo) int { return cmp.Compare(a.ModTime().UnixNano(), b.ModTime().UnixNano()) })
	for _, f := range files {
		if total <= c.maxBytes || time.Since(f.ModTime()) < evictionMinAge {
			return
		}
		if err := os.Remove(filepath.Join(c.dir, f.Name())); err != nil {
			log.Printf("Could not evict a blob: %v", err)
			continue
		}
		total -= f.Size()
	}
}
