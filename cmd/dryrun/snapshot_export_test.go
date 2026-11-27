package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/boringsql/stuntdb/facts"

	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/internal/schema"
)

func ptr[T any](v T) *T { return &v }

const exportSchemaRef = "sha256:source-schema"

var exportAt = time.Date(2026, 11, 22, 9, 0, 0, 0, time.UTC)

func exportFixture(t *testing.T) (string, *history.Store, history.SnapshotKey) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "dryrun.toml"), []byte("[project]\nid = \"p\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	flagConfig, flagProfile = "", ""
	t.Cleanup(func() { flagConfig, flagProfile = "", "" })

	store := testStoreAt(t, dir)
	return filepath.Join(dir, "history.db"), store, resolveSnapshotKey()
}

func mustPutPlanner(t *testing.T, store *history.Store, key history.SnapshotKey, p *schema.PlannerStatsSnapshot) {
	t.Helper()
	if _, err := store.PutPlanner(context.Background(), key, p); err != nil {
		t.Fatal(err)
	}
}

func mustPutQueryStats(t *testing.T, store *history.Store, key history.SnapshotKey, q *schema.QueryStatsSnapshot) {
	t.Helper()
	if _, err := store.PutQueryStats(context.Background(), key, q); err != nil {
		t.Fatal(err)
	}
}

func exportPlanner(at time.Time, rows float64, hash string) *schema.PlannerStatsSnapshot {
	return &schema.PlannerStatsSnapshot{
		SchemaRefHash: exportSchemaRef,
		ContentHash:   hash,
		PgVersion:     "PostgreSQL 18.1",
		Timestamp:     at,
		Tables: []schema.TableSizingEntry{{
			Table:  schema.QualifiedName{Schema: "public", Name: "orders"},
			Sizing: schema.TableSizing{Reltuples: rows, Relpages: 100},
		}},
		Columns: []schema.ColumnStatsEntry{{
			Table:  schema.QualifiedName{Schema: "public", Name: "orders"},
			Column: "id",
			Stats:  schema.ColumnStats{NullFrac: ptr(0.0), AvgWidth: ptr(8), NDistinct: ptr(-1.0)},
		}},
		GUCs: []schema.GucSetting{
			{Name: "work_mem", Setting: "4096"},
			{Name: "random_page_cost", Setting: "1.1"},
		},
	}
}

func exportQueryStats(node string) *schema.QueryStatsSnapshot {
	zero := int64(0)
	qid := int64(1)
	if node != "primary" {
		qid = 2
	}
	reset := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	return &schema.QueryStatsSnapshot{
		CaptureRuleVersion: schema.CaptureRuleVersion,
		ToplevelOnly:       true,
		RowCap:             500,
		RawRows:            1,
		InfoBefore:         &schema.QueryStatsInfo{StatsReset: reset},
		InfoAfter:          &schema.QueryStatsInfo{StatsReset: reset},
		Node:               schema.NodeIdentity{Source: node, Timestamp: exportAt},
		Queries: []schema.QueryStatsEntry{{
			Fingerprint: "sha1:abc",
			Canonical:   "SELECT * FROM orders WHERE id = $1",
			Calls:       5,
			Members: []schema.QueryStatsMember{{
				QueryID: qid, Calls: 5,
				SharedBlksHit: ptr(int64(10)), SharedBlksRead: ptr(int64(1)),
				SharedBlksDirtied: &zero, SharedBlksWritten: &zero,
				TempBlksRead: &zero, TempBlksWritten: &zero,
			}},
		}},
	}
}

func runExport(t *testing.T, historyPath string, args ...string) error {
	t.Helper()
	cmd := snapshotExportCmd(&historyPath)
	cmd.SetArgs(args)
	return cmd.Execute()
}

func TestSnapshotExport_WritesFactsAndWorkload(t *testing.T) {
	historyPath, store, key := exportFixture(t)
	mustPutPlanner(t, store, key, exportPlanner(exportAt, 1000, "planner-a"))
	mustPutQueryStats(t, store, key, exportQueryStats("primary"))

	factsDir := filepath.Join(t.TempDir(), "prod.facts")
	if err := runExport(t, historyPath, "--facts", factsDir); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"meta.json", "stats.sql", "settings.json", "workload.json"} {
		if _, err := os.Stat(filepath.Join(factsDir, name)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(factsDir, "schema.sql")); !os.IsNotExist(err) {
		t.Error("schema.sql was exported")
	}

	written, err := facts.Open(factsDir)
	if err != nil {
		t.Fatal(err)
	}
	if written.Meta.Masked != "no" {
		t.Errorf("masked = %q", written.Meta.Masked)
	}
	joined := strings.Join(written.Meta.Omitted, "\n")
	if !strings.Contains(joined, "schema: not exported") {
		t.Errorf("omitted = %v", written.Meta.Omitted)
	}

	var workload struct {
		SchemaVersion string `json:"schema_version"`
		Clusters      []struct {
			Canonical string `json:"canonical"`
		} `json:"clusters"`
	}
	if err := json.Unmarshal(written.Workload, &workload); err != nil {
		t.Fatal(err)
	}
	if workload.SchemaVersion != "1" || len(workload.Clusters) != 1 ||
		workload.Clusters[0].Canonical != "SELECT * FROM orders WHERE id = $1" {
		t.Errorf("workload = %+v", workload)
	}
}

func TestSnapshotExport_AtSelectsTheOlderStatisticsCapture(t *testing.T) {
	historyPath, store, key := exportFixture(t)
	mustPutPlanner(t, store, key, exportPlanner(exportAt, 1000, "planner-older"))
	mustPutPlanner(t, store, key, exportPlanner(exportAt.Add(time.Hour), 2000, "planner-newer"))

	factsDir := filepath.Join(t.TempDir(), "older.facts")
	if err := runExport(t, historyPath, "--facts", factsDir, "--at", "latest~1"); err != nil {
		t.Fatal(err)
	}
	stats, err := os.ReadFile(filepath.Join(factsDir, "stats.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(stats), "'reltuples', 1000::real") {
		t.Errorf("--at latest~1 did not select the older capture:\n%s", stats)
	}
}

func TestSnapshotExport_RefusesANonStatisticsRef(t *testing.T) {
	historyPath, store, key := exportFixture(t)
	mustPutPlanner(t, store, key, exportPlanner(exportAt, 1000, "planner-a"))
	query := exportQueryStats("primary")
	mustPutQueryStats(t, store, key, query)

	err := runExport(t, historyPath, "--facts", filepath.Join(t.TempDir(), "x.facts"), "--at", query.ContentHash[:8])
	if err == nil || !strings.Contains(err.Error(), "needs a statistics capture") {
		t.Errorf("error = %v", err)
	}
}

func TestSnapshotExport_RequiresNodeWhenWorkloadsDiffer(t *testing.T) {
	historyPath, store, key := exportFixture(t)
	mustPutPlanner(t, store, key, exportPlanner(exportAt, 1000, "planner-a"))
	mustPutQueryStats(t, store, key, exportQueryStats("primary"))
	mustPutQueryStats(t, store, key, exportQueryStats("replica"))

	dir := t.TempDir()
	err := runExport(t, historyPath, "--facts", filepath.Join(dir, "ambiguous.facts"))
	if err == nil || !strings.Contains(err.Error(), "pass --node") {
		t.Errorf("error = %v", err)
	}
	if err := runExport(t, historyPath, "--facts", filepath.Join(dir, "replica.facts"), "--node", "replica"); err != nil {
		t.Fatal(err)
	}
	err = runExport(t, historyPath, "--facts", filepath.Join(dir, "missing.facts"), "--node", "missing")
	if err == nil || !strings.Contains(err.Error(), "no query statistics for node") {
		t.Errorf("error = %v", err)
	}
}
