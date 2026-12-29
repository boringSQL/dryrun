package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/boringsql/dryrun/internal/history"
)

const remotePolicyYAML = `version: 1
databases:
  dev:
    columns:
      public.users.email: { expr: "x", tags: [pii] }
`

// fakePolicyGCS serves the one GCS objects.get call FetchObject makes.
func fakePolicyGCS(t *testing.T, objects map[string][]byte) *httptest.Server {
	t.Helper()
	const prefix = "/storage/v1/b/bucket/o/"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.EscapedPath(), prefix) || r.URL.Query().Get("alt") != "media" {
			http.Error(w, `{"error":{"message":"unexpected call"}}`, http.StatusBadRequest)
			return
		}
		name, err := url.PathUnescape(strings.TrimPrefix(r.URL.EscapedPath(), prefix))
		if err != nil {
			http.Error(w, `{"error":{"message":"bad escape"}}`, http.StatusBadRequest)
			return
		}
		raw, ok := objects[name]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"message":"No such object"}}`))
			return
		}
		_, _ = w.Write(raw)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestBuildMaskerRemoteURI(t *testing.T) {
	resetFlags(t)
	srv := fakePolicyGCS(t, map[string][]byte{"policy.yml": []byte(remotePolicyYAML)})
	t.Setenv("STORAGE_EMULATOR_HOST", srv.URL)
	t.Setenv("DRYRUN_OFFLINE", "")
	dir := writeTOML(t, t.TempDir(), `
[profiles.dev]
db_url = "postgres://dev/x"
masks_file = "gs://bucket/policy.yml"
`)
	withCWD(t, dir)
	flagProfile = "dev"

	m, err := buildMasker(context.Background(), history.SnapshotKey{ProjectID: "demo", DatabaseID: "dev"})
	if err != nil {
		t.Fatalf("buildMasker: %v", err)
	}
	if !m.IsSensitive("public", "users", "email") {
		t.Error("remote policy should mark public.users.email sensitive")
	}
}

func TestBuildMaskerRemoteCLIOverridesProfile(t *testing.T) {
	resetFlags(t)
	srv := fakePolicyGCS(t, map[string][]byte{
		"cli.yml": []byte(`version: 1
databases:
  dev:
    columns:
      users.cli_col: { expr: "x", tags: [pii] }
`),
	})
	t.Setenv("STORAGE_EMULATOR_HOST", srv.URL)
	t.Setenv("DRYRUN_OFFLINE", "")
	dir := t.TempDir()
	writeMasks(t, dir, "profile-masks.yml", `version: 1
databases:
  dev:
    columns:
      users.profile_col: { expr: "x", tags: [pii] }
`)
	writeTOML(t, dir, `
[profiles.dev]
db_url = "postgres://dev/x"
masks_file = "profile-masks.yml"
`)
	withCWD(t, dir)
	flagProfile = "dev"
	flagMasksFile = "gs://bucket/cli.yml"

	m, err := buildMasker(context.Background(), history.SnapshotKey{ProjectID: "demo", DatabaseID: "dev"})
	if err != nil {
		t.Fatalf("buildMasker: %v", err)
	}
	if !m.IsSensitive("public", "users", "cli_col") {
		t.Error("remote --masks-file should win: cli_col is not masked")
	}
	if m.IsSensitive("public", "users", "profile_col") {
		t.Error("profile masks_file should have been overridden")
	}
}

func TestBuildMaskerRemoteErrors(t *testing.T) {
	resetFlags(t)
	srv := fakePolicyGCS(t, map[string][]byte{"policy.yml": []byte(remotePolicyYAML)})
	t.Setenv("STORAGE_EMULATOR_HOST", srv.URL)
	t.Setenv("DRYRUN_OFFLINE", "")

	cases := []struct {
		name, masksFile, databaseID, want string
	}{
		{
			name:       "missing object fails hard without require_masks",
			masksFile:  "gs://bucket/missing.yml",
			databaseID: "dev",
			want:       "object not found",
		},
		{
			name:       "unsupported scheme",
			masksFile:  "https://example.com/policy.yml",
			databaseID: "dev",
			want:       "supported: gs://, s3://",
		},
		{
			name:       "database_id must match exactly",
			masksFile:  "gs://bucket/policy.yml",
			databaseID: "other",
			want:       `no entry for database_id "other"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := writeTOML(t, t.TempDir(), `
[profiles.dev]
db_url = "postgres://dev/x"
masks_file = "`+tc.masksFile+`"
`)
			withCWD(t, dir)
			flagProfile = "dev"
			_, err := buildMasker(context.Background(), history.SnapshotKey{ProjectID: "demo", DatabaseID: history.DatabaseId(tc.databaseID)})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}
