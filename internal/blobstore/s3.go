package blobstore

import (
	"context"
	"fmt"
	"io"
	"net/url"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/serverledge-faas/serverledge/internal/config"
)

// s3Store works with any server compatible with S3. The bucket must exist.
type s3Store struct {
	client minio.Core
	bucket string
}

func newS3Store() (*s3Store, error) {
	endpoint := config.GetString(config.BLOBSTORE_S3_ENDPOINT, "")
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("invalid %s: %q (example: http://127.0.0.1:9000)", config.BLOBSTORE_S3_ENDPOINT, endpoint)
	}
	bucket := config.GetString(config.BLOBSTORE_S3_BUCKET, "")
	if bucket == "" {
		return nil, fmt.Errorf("%s is not set", config.BLOBSTORE_S3_BUCKET)
	}

	creds := credentials.NewEnvAWS()
	if accessKey := config.GetString(config.BLOBSTORE_S3_ACCESS_KEY, ""); accessKey != "" {
		creds = credentials.NewStaticV4(accessKey, config.GetString(config.BLOBSTORE_S3_SECRET_KEY, ""), "")
	}
	client, err := minio.NewCore(u.Host, &minio.Options{
		Creds:      creds,
		Secure:     u.Scheme == "https",
		Region:     config.GetString(config.BLOBSTORE_S3_REGION, ""),
		MaxRetries: 3,
	})
	if err != nil {
		return nil, fmt.Errorf("invalid configuration of S3: %w", err)
	}
	return &s3Store{client: *client, bucket: bucket}, nil
}

func (s *s3Store) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	_, err := s.client.Client.PutObject(ctx, s.bucket, key, r, size, minio.PutObjectOptions{})
	return s.wrap(err, key)
}

func (s *s3Store) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	r, _, _, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, s.wrap(err, key)
	}
	return r, nil
}

func (s *s3Store) Delete(ctx context.Context, key string) error {
	return s.wrap(s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{}), key)
}

func (s *s3Store) List(ctx context.Context, prefix string) ([]string, error) {
	ctx, cancel := context.WithCancel(ctx) // stops the listing, if we return early
	defer cancel()
	var keys []string
	for obj := range s.client.Client.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if obj.Err != nil {
			return nil, s.wrap(obj.Err, prefix)
		}
		keys = append(keys, obj.Key)
	}
	return keys, nil
}

func (s *s3Store) wrap(err error, key string) error {
	if err == nil {
		return nil
	}
	switch minio.ToErrorResponse(err).Code {
	case minio.NoSuchKey:
		return fmt.Errorf("%w in S3: %s/%s", ErrNotFound, s.bucket, key)
	case minio.EntityTooLarge:
		return fmt.Errorf("%w for S3: %s/%s", ErrTooLarge, s.bucket, key)
	}
	return fmt.Errorf("S3, %s/%s: %w", s.bucket, key, err)
}
