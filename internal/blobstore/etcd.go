package blobstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/utils"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const etcdPrefix = "/blob/"

// etcdStore needs no other service, but etcd limits the size of the blobs (by
// default, to 1.5 MB).
type etcdStore struct{}

func (etcdStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if int64(len(data)) != size {
		return fmt.Errorf("blob %s: %d bytes instead of %d", key, len(data), size)
	}
	cli, err := utils.GetEtcdClient()
	if err != nil {
		return err
	}
	_, err = cli.Put(ctx, etcdPrefix+key, string(data))
	if isTooLarge(err) {
		return fmt.Errorf("%w: etcd does not accept %d bytes; increase its --max-request-bytes, or set %s to %q",
			ErrTooLarge, size, config.BLOBSTORE_TYPE, TypeS3)
	}
	return checkEtcd(err)
}

func (etcdStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	cli, err := utils.GetEtcdClient()
	if err != nil {
		return nil, err
	}
	resp, err := cli.Get(ctx, etcdPrefix+key)
	if err != nil {
		return nil, checkEtcd(err)
	}
	if len(resp.Kvs) == 0 {
		return nil, fmt.Errorf("%w in etcd: %s", ErrNotFound, key)
	}
	return io.NopCloser(bytes.NewReader(resp.Kvs[0].Value)), nil
}

func (etcdStore) Delete(ctx context.Context, key string) error {
	cli, err := utils.GetEtcdClient()
	if err != nil {
		return err
	}
	_, err = cli.Delete(ctx, etcdPrefix+key)
	return checkEtcd(err)
}

func (etcdStore) List(ctx context.Context, prefix string) ([]string, error) {
	cli, err := utils.GetEtcdClient()
	if err != nil {
		return nil, err
	}
	resp, err := cli.Get(ctx, etcdPrefix+prefix, clientv3.WithPrefix(), clientv3.WithKeysOnly())
	if err != nil {
		return nil, checkEtcd(err)
	}
	keys := make([]string, len(resp.Kvs))
	for i, kv := range resp.Kvs {
		keys[i] = strings.TrimPrefix(string(kv.Key), etcdPrefix)
	}
	return keys, nil
}

func checkEtcd(err error) error {
	if err != nil {
		utils.TriggerEtcdReconnection()
	}
	return err
}

// isTooLarge recognizes the limit of etcd on the requests, and those of gRPC
// on the messages, which apply first to much larger blobs.
func isTooLarge(err error) bool {
	var etcdErr rpctypes.EtcdError
	if errors.As(err, &etcdErr) {
		return errors.Is(err, rpctypes.ErrRequestTooLarge) // others have the same code, e.g., no space left
	}
	return status.Code(err) == codes.ResourceExhausted
}
