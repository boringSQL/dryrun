package history

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
)

var errObjectTooLarge = errors.New("object too large")

// FetchObject reads a single gs://bucket/key or s3://bucket/key object,
// rejecting bodies larger than maxBytes while reading.
func FetchObject(ctx context.Context, rawURL string, opts S3Options, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		return nil, fmt.Errorf("fetch object %q: maxBytes must be positive", rawURL)
	}
	u, key, err := parseObjectURL(rawURL)
	if err != nil {
		return nil, err
	}
	switch u.Scheme {
	case "gs":
		r, err := newGCSReader(ctx, u.Bucket)
		if err != nil {
			return nil, err
		}
		r.maxBytes = maxBytes
		return r.get(ctx, key)
	case "s3":
		r, err := newS3Reader(ctx, u.Bucket, opts)
		if err != nil {
			return nil, err
		}
		r.maxBytes = maxBytes
		return r.get(ctx, key)
	}
	return nil, fmt.Errorf("unsupported object URL scheme %q; supported: gs://, s3://", u.Scheme)
}

func parseObjectURL(raw string) (ObjectURL, string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return ObjectURL{}, "", fmt.Errorf("bad object URL %q: %w", raw, err)
	}
	if u.Scheme != "gs" && u.Scheme != "s3" {
		return ObjectURL{}, "", fmt.Errorf("unsupported object URL scheme %q; supported: gs://, s3://", u.Scheme)
	}
	if u.Host == "" {
		return ObjectURL{}, "", fmt.Errorf("object URL %q has no bucket", raw)
	}
	if strings.Contains(u.Host, ":") {
		return ObjectURL{}, "", fmt.Errorf("object URL %q: a bucket takes no port", raw)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return ObjectURL{}, "", fmt.Errorf("object URL %q: only %s://bucket/key is supported", raw, u.Scheme)
	}
	key := strings.TrimPrefix(u.Path, "/")
	if key == "" || strings.HasSuffix(key, "/") {
		return ObjectURL{}, "", fmt.Errorf("object URL %q must name an object, not a bucket or prefix", raw)
	}
	return ObjectURL{Scheme: u.Scheme, Bucket: u.Host}, key, nil
}

// readAtMost returns the whole reader unless it exceeds maxBytes.
func readAtMost(r io.Reader, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		return io.ReadAll(r)
	}
	b, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > maxBytes {
		return nil, errObjectTooLarge
	}
	return b, nil
}
