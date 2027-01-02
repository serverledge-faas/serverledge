package function

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/blobstore"
	"github.com/serverledge-faas/serverledge/internal/cache"
)

// ErrInvalidCode means that TarFunctionCode is not encoded as expected.
var ErrInvalidCode = errors.New("invalid function code")

// Maximum duration of the operations on the blob store to save or delete a function.
const codeStoreTimeout = 5 * time.Minute

// CodeRef identifies the code of a function in the blob store.
type CodeRef struct {
	Key    string
	SHA256 string
	Size   int64
}

type codeStorage struct {
	store blobstore.Store
	cache *blobstore.Cache // on this node
}

var getCodeStorage = sync.OnceValues(func() (*codeStorage, error) {
	store, err := blobstore.New()
	if err != nil {
		return nil, err
	}
	c, err := blobstore.NewCache()
	if err != nil {
		return nil, err
	}
	return &codeStorage{store, c}, nil
})

// InitCodeStorage checks the configuration of the storage for the code.
func InitCodeStorage() error {
	_, err := getCodeStorage()
	return err
}

// codePrefix is common to the keys of all the versions of the code of a function.
// The code is not shared by functions, even if it is the same: each of them can
// be deleted without looking at the others.
func codePrefix(funcName string) string {
	return fmt.Sprintf("code/%s/", url.PathEscape(funcName))
}

// decodeCode returns the content of TarFunctionCode: a tar archive, or the URL of one.
func decodeCode(tarFunctionCode string) (code []byte, isURL bool, err error) {
	code, err = base64.StdEncoding.DecodeString(tarFunctionCode)
	if err != nil {
		return nil, false, fmt.Errorf("%w: %v", ErrInvalidCode, err)
	}
	u, err := url.ParseRequestURI(string(code))
	return code, err == nil && u.Scheme != "" && u.Host != "", nil
}

// storeCode moves the code from TarFunctionCode to the blob store, unless it is
// the URL of an archive.
func (f *Function) storeCode(ctx context.Context) error {
	if f.TarFunctionCode == "" {
		return nil
	}
	code, isURL, err := decodeCode(f.TarFunctionCode)
	if err != nil {
		return err
	}
	if isURL {
		f.Code = nil
		return nil
	}
	storage, err := getCodeStorage()
	if err != nil {
		return err
	}
	sum := sha256.Sum256(code)
	ref := &CodeRef{
		Key:    codePrefix(f.Name) + strconv.FormatInt(f.Version, 10),
		SHA256: hex.EncodeToString(sum[:]),
		Size:   int64(len(code)),
	}
	if err := storage.store.Put(ctx, ref.Key, bytes.NewReader(code), ref.Size); err != nil {
		return fmt.Errorf("could not store the code of %s: %w", f.Name, err)
	}
	f.Code, f.TarFunctionCode = ref, ""
	return nil
}

// deleteCode deletes the code of the versions of a function for which the
// condition is true. Failures are only logged: what is left is deleted with the
// next versions, or with the function.
func deleteCode(ctx context.Context, funcName string, condition func(version int64) bool) {
	storage, err := getCodeStorage()
	if err != nil {
		log.Printf("Could not delete the old code of %s: %v", funcName, err)
		return
	}
	prefix := codePrefix(funcName)
	keys, err := storage.store.List(ctx, prefix)
	if err != nil {
		log.Printf("Could not list the code of %s: %v", funcName, err)
		return
	}
	for _, key := range keys {
		version, err := strconv.ParseInt(strings.TrimPrefix(key, prefix), 10, 64)
		if err != nil || !condition(version) {
			continue
		}
		if err := storage.store.Delete(ctx, key); err != nil {
			log.Printf("Could not delete the old code of %s: %v", funcName, err)
		}
	}
}

// OpenCode returns the code of the function, as a tar archive, or nil if it has
// none (custom runtimes).
func (f *Function) OpenCode() (io.ReadCloser, error) {
	if f.Code != nil {
		storage, err := getCodeStorage()
		if err != nil {
			return nil, err
		}
		r, err := storage.cache.Open(f.Code.SHA256, f.Code.Size, func(ctx context.Context) (io.ReadCloser, error) {
			return storage.store.Get(ctx, f.Code.Key)
		})
		if errors.Is(err, blobstore.ErrNotFound) {
			// The function has been updated or deleted on another node: the next
			// request must read its new definition.
			cache.GetCacheInstance().Delete(f.Name)
		}
		if err != nil {
			return nil, fmt.Errorf("could not get the code of %s: %w", f.Name, err)
		}
		return r, nil
	}
	if f.TarFunctionCode == "" {
		return nil, nil
	}

	// a URL, or the code of a function registered before the blob store existed
	code, isURL, err := decodeCode(f.TarFunctionCode)
	if err != nil {
		return nil, err
	}
	if !isURL {
		return io.NopCloser(bytes.NewReader(code)), nil
	}
	resp, err := http.Get(string(code))
	if err != nil {
		return nil, fmt.Errorf("could not download the code of %s: %w", f.Name, err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("could not download the code of %s from %s: %s", f.Name, code, resp.Status)
	}
	return resp.Body, nil
}

// codeID is the same for two functions if they have the same code, wherever it is.
func (f *Function) codeID() string {
	if f.Code != nil {
		return f.Code.SHA256
	}
	if code, isURL, err := decodeCode(f.TarFunctionCode); err == nil && !isURL && len(code) > 0 {
		sum := sha256.Sum256(code)
		return hex.EncodeToString(sum[:])
	}
	return f.TarFunctionCode
}
