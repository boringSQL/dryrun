package main

import (
	"context"
	"strings"
	"testing"
)

func TestOfflineMode(t *testing.T) {
	check := func(t *testing.T, want bool) {
		t.Helper()
		off, err := offlineMode()
		if err != nil {
			t.Fatal(err)
		}
		if off != want {
			t.Fatalf("offlineMode() = %t, want %t", off, want)
		}
	}

	t.Run("env", func(t *testing.T) {
		t.Setenv("DRYRUN_OFFLINE", "1")
		check(t, true)
	})

	t.Run("typo env stays offline=false", func(t *testing.T) {
		withConfigFile(t, "[project]\nid = \"x\"\n")
		t.Setenv("DRYRUN_OFFLINE", "flase")
		check(t, false)
	})

	t.Run("falsy env", func(t *testing.T) {
		withConfigFile(t, "offline = false\n")
		t.Setenv("DRYRUN_OFFLINE", "0")
		check(t, false)
	})

	t.Run("falsy env does not override config", func(t *testing.T) {
		withConfigFile(t, "offline = true\n")
		t.Setenv("DRYRUN_OFFLINE", "0")
		check(t, true)
	})

	t.Run("config", func(t *testing.T) {
		withConfigFile(t, "offline = true\n")
		t.Setenv("DRYRUN_OFFLINE", "")
		check(t, true)
		if !configUpdateCheckOff() {
			t.Fatal("configUpdateCheckOff() = false with offline = true")
		}
	})

	t.Run("unreadable config fails closed", func(t *testing.T) {
		withConfigFile(t, "offline = [\n")
		t.Setenv("DRYRUN_OFFLINE", "")
		if _, err := offlineMode(); err == nil {
			t.Fatal("offlineMode() err = nil, want config error")
		}
		if !configUpdateCheckOff() {
			t.Fatal("configUpdateCheckOff() = false with unreadable config")
		}
	})

	t.Run("update check off from env", func(t *testing.T) {
		t.Setenv("CI", "")
		t.Setenv("DRYRUN_NO_UPDATE_CHECK", "")
		t.Setenv("DRYRUN_OFFLINE", "1")
		if !envUpdateCheckOff() {
			t.Fatal("envUpdateCheckOff() = false with DRYRUN_OFFLINE=1")
		}
	})
}

func TestOfflineRefusesRemoteStores(t *testing.T) {
	offlineClouds(t)
	withBucketRemote(t, "type = \"oci\"\nref = \"ghcr.io/org/dryrun\"\n")
	t.Setenv("DRYRUN_OFFLINE", "1")
	ctx := context.Background()
	for _, tc := range []struct {
		name, path, oci, remote, want string
	}{
		{name: "oci flag", oci: "ghcr.io/org/dryrun", want: "OCI registry"},
		{name: "bucket path", path: "gs://snaps/us", want: "remote snapshot store"},
		{name: "configured remote", remote: "prod", want: "OCI registry"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := resolveSyncStore(ctx, tc.path, tc.oci, tc.remote, false)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "offline mode") {
				t.Fatalf("err = %v, want %q offline refusal", err, tc.want)
			}
		})
	}

	t.Run("config offline", func(t *testing.T) {
		withConfigFile(t, "offline = true\n\n[[remote]]\nname = \"prod\"\ntype = \"oci\"\nref = \"ghcr.io/org/dryrun\"\n")
		t.Setenv("DRYRUN_OFFLINE", "")
		_, err := resolveSyncStore(ctx, "", "", "prod", false)
		if err == nil || !strings.Contains(err.Error(), "OCI registry") || !strings.Contains(err.Error(), "offline mode") {
			t.Fatalf("err = %v, want OCI offline refusal", err)
		}
	})
}

func TestOfflineAllowsLocalStore(t *testing.T) {
	t.Setenv("DRYRUN_OFFLINE", "1")
	s, err := resolveSyncStore(context.Background(), t.TempDir(), "", "", false)
	if err != nil || s == nil {
		t.Fatalf("local store = %v, %v", s, err)
	}
}
