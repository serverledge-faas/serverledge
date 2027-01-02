// Package blobstore stores data that should not be in the records of etcd,
// because of its size: for now, the code of the functions.
package blobstore

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/serverledge-faas/serverledge/internal/config"
)

// Values of blobstore.type.
const (
	TypeEtcd = "etcd"
	TypeS3   = "s3"
)

var (
	ErrNotFound = errors.New("blob not found")
	// ErrTooLarge means that the store will never accept a blob of that size.
	ErrTooLarge = errors.New("blob too large")
)

// Store is shared by all the nodes. Blobs are not modified once stored: new
// data gets a new key.
type Store interface {
	// Put stores the given number of bytes, read from r.
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	// Get returns ErrNotFound if there is no such blob.
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	// Delete does nothing if there is no such blob.
	Delete(ctx context.Context, key string) error
	// List returns the keys that start with the prefix.
	List(ctx context.Context, prefix string) ([]string, error)
}

// New returns the store chosen in the configuration. It does not connect to it.
func New() (Store, error) {
	switch t := config.GetString(config.BLOBSTORE_TYPE, TypeEtcd); t {
	case TypeEtcd:
		return etcdStore{}, nil
	case TypeS3:
		return newS3Store()
	default:
		return nil, fmt.Errorf("invalid %s: %q", config.BLOBSTORE_TYPE, t)
	}
}
