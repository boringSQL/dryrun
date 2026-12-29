package history

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

func TestParseObjectURLForFetch(t *testing.T) {
	valid := []struct {
		raw, scheme, bucket, key string
	}{
		{"gs://bucket/path/data-masking-policy.yml", "gs", "bucket", "path/data-masking-policy.yml"},
		{"s3://bucket/a.yml", "s3", "bucket", "a.yml"},
	}
	for _, tc := range valid {
		u, key, err := parseObjectURL(tc.raw)
		if err != nil {
			t.Errorf("parseObjectURL(%q): %v", tc.raw, err)
			continue
		}
		if u.Scheme != tc.scheme || u.Bucket != tc.bucket || key != tc.key {
			t.Errorf("parseObjectURL(%q) = %s %q %q", tc.raw, u.Scheme, u.Bucket, key)
		}
	}

	invalid := []struct {
		raw  string
		want string
	}{
		{"gs://bucket", "must name an object"},
		{"gs://bucket/", "must name an object"},
		{"gs://bucket/prefix/", "must name an object"},
		{"gs://bucket:443/key", "takes no port"},
		{"gs://bucket/key?x=1", "only gs://bucket/key"},
		{"gs://bucket/key#frag", "only gs://bucket/key"},
		{"gs://user@bucket/key", "only gs://bucket/key"},
		{"https://example.com/key", "unsupported object URL scheme"},
		{"file:///tmp/policy.yml", "unsupported object URL scheme"},
		{"gs:///key", "has no bucket"},
	}
	for _, tc := range invalid {
		_, _, err := parseObjectURL(tc.raw)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("parseObjectURL(%q) err = %v, want %q", tc.raw, err, tc.want)
		}
	}
}

func TestFetchObjectGCS(t *testing.T) {
	ctx := context.Background()
	payload := []byte("version: 1\n")
	f, srv := newFakeGCS(t, map[string][]byte{
		"a/policy.yml": payload,
		"a/big.yml":    bytes.Repeat([]byte("x"), 33),
		"a/exact.yml":  bytes.Repeat([]byte("y"), 32),
	})
	t.Setenv("STORAGE_EMULATOR_HOST", srv.URL)

	got, err := FetchObject(ctx, "gs://b/a/policy.yml", S3Options{}, 1024)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("fetch = %q, %v; want payload", got, err)
	}

	// maxBytes is inclusive: exactly maxBytes is allowed, one more is rejected.
	if got, err := FetchObject(ctx, "gs://b/a/exact.yml", S3Options{}, 32); err != nil || len(got) != 32 {
		t.Fatalf("fetch exact = %d bytes, %v; want 32", len(got), err)
	}
	_, err = FetchObject(ctx, "gs://b/a/big.yml", S3Options{}, 32)
	if !errors.Is(err, errObjectTooLarge) || !strings.Contains(err.Error(), "exceeds 32 bytes") {
		t.Fatalf("fetch oversized err = %v, want errObjectTooLarge with limit", err)
	}

	_, err = FetchObject(ctx, "gs://b/a/missing.yml", S3Options{}, 1024)
	if !errors.Is(err, errObjectNotFound) || !strings.Contains(err.Error(), "gs://b/a/missing.yml") {
		t.Fatalf("fetch missing err = %v, want errObjectNotFound naming the object", err)
	}
	if len(f.otherPaths) != 0 {
		t.Errorf("calls outside objects.get: %v", f.otherPaths)
	}
}

func TestFetchObjectS3(t *testing.T) {
	ctx := context.Background()
	payload := []byte("version: 1\n")
	_, srv := newFakeS3(t, map[string][]byte{
		"a/policy.yml": payload,
		"a/big.yml":    bytes.Repeat([]byte("x"), 33),
	})
	isolateAWS(t)
	opts := S3Options{Endpoint: srv.URL, PathStyle: true}

	got, err := FetchObject(ctx, "s3://b/a/policy.yml", opts, 1024)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("fetch = %q, %v; want payload", got, err)
	}

	_, err = FetchObject(ctx, "s3://b/a/big.yml", opts, 32)
	if !errors.Is(err, errObjectTooLarge) || !strings.Contains(err.Error(), "exceeds 32 bytes") {
		t.Fatalf("fetch oversized err = %v, want errObjectTooLarge with limit", err)
	}

	_, err = FetchObject(ctx, "s3://b/a/missing.yml", opts, 1024)
	if !errors.Is(err, errObjectNotFound) || !strings.Contains(err.Error(), "s3://b/a/missing.yml") {
		t.Fatalf("fetch missing err = %v, want errObjectNotFound naming the object", err)
	}
}

func TestFetchObjectRejectsBadInput(t *testing.T) {
	ctx := context.Background()
	if _, err := FetchObject(ctx, "gs://b/key", S3Options{}, 0); err == nil || !strings.Contains(err.Error(), "maxBytes must be positive") {
		t.Errorf("maxBytes=0 err = %v, want positive-maxBytes error", err)
	}
	if _, err := FetchObject(ctx, "https://example.com/key", S3Options{}, 1024); err == nil || !strings.Contains(err.Error(), "supported: gs://, s3://") {
		t.Errorf("https err = %v, want unsupported-scheme error", err)
	}
}
