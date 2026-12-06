package history

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/boringsql/dryrun/pkg/snapshot"
)

func summaryFixture(kind, node, hash, schemaRef string, taken, source time.Time) *snapshot.StreamSummary {
	ss := &snapshot.StreamSummary{
		Kind:        kind,
		Node:        node,
		SchemaRef:   schemaRef,
		ContentHash: hash,
		TakenAt:     taken,
		SourceAt:    source,
		Version:     snapshot.SummaryVersion,
		ComputedAt:  taken,
	}
	switch kind {
	case KindSchema.String():
		ss.Schema = &snapshot.SchemaSummary{}
	case KindPlanner.String():
		ss.Planner = &snapshot.PlannerSummary{}
	case KindActivity.String():
		ss.Activity = &snapshot.ActivitySummary{}
	case KindQuery.String():
		ss.Query = &snapshot.QuerySummary{}
	}
	return ss
}

func putSummary(t *testing.T, store *Store, k SnapshotKey, ss *snapshot.StreamSummary) {
	t.Helper()
	if err := store.PutSummaries(context.Background(), k, []*snapshot.StreamSummary{ss}); err != nil {
		t.Fatalf("put summary: %v", err)
	}
}

func listSummaries(t *testing.T, store *Store, k SnapshotKey) []*snapshot.StreamSummary {
	t.Helper()
	got, err := store.ListSummaries(context.Background(), k, TimeRange{})
	if err != nil {
		t.Fatalf("list summaries: %v", err)
	}
	return got
}

func countSummaries(t *testing.T, store *Store, k SnapshotKey) int {
	t.Helper()
	var n int
	if err := store.db.QueryRow(
		`SELECT COUNT(*) FROM stream_summaries WHERE project_id = ? AND database_id = ?`,
		string(k.ProjectID), string(k.DatabaseID)).Scan(&n); err != nil {
		t.Fatalf("count summaries: %v", err)
	}
	return n
}

func TestPutSummariesUpsertsAndGuardsVersions(t *testing.T) {
	store := testStore(t)
	k := key("acme", "primary")
	base := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)

	ss := summaryFixture(KindPlanner.String(), "", "pl-1", "sref", base, base)
	ss.Planner.More = 1
	putSummary(t, store, k, ss)
	if got := listSummaries(t, store, k); len(got) != 1 || got[0].Planner.More != 1 {
		t.Fatalf("first put: %+v", got)
	}

	updated := *ss
	planner := *ss.Planner
	planner.More = 2
	updated.Planner = &planner
	updated.ComputedAt = base.Add(time.Minute)
	putSummary(t, store, k, &updated)
	if got := listSummaries(t, store, k); len(got) != 1 || got[0].Planner.More != 2 {
		t.Fatalf("same-source update: %+v", got)
	}

	olderSource := updated
	olderSource.SourceAt = base.Add(-time.Hour)
	putSummary(t, store, k, &olderSource)
	if got := listSummaries(t, store, k); len(got) != 1 || got[0].Planner.More != 2 {
		t.Fatalf("older source downgraded summary: %+v", got)
	}

	future := updated
	future.Version = snapshot.SummaryVersion + 1
	planner.More = 3
	future.Planner = &planner
	putSummary(t, store, k, &future)

	downgrade := updated
	planner.More = 4
	downgrade.Planner = &planner
	downgrade.SourceAt = base.Add(time.Hour)
	putSummary(t, store, k, &downgrade)
	if got := listSummaries(t, store, k); len(got) != 1 ||
		got[0].Version != snapshot.SummaryVersion+1 || got[0].Planner.More != 3 {
		t.Fatalf("older version downgraded newer summary: %+v", got)
	}
}

func TestPutSummariesUsesHistoryTimestamps(t *testing.T) {
	store := testStore(t)
	k := key("acme", "primary")
	zone := time.FixedZone("offset", 5*3600+1800)
	taken := time.Date(2026, 11, 2, 8, 30, 0, 987654321, zone)
	source := taken.Add(-time.Minute)
	ss := summaryFixture(KindPlanner.String(), "", "pl-time", "sref", taken, source)
	ss.ComputedAt = taken.Add(time.Second)
	putSummary(t, store, k, ss)

	var gotTaken, gotSource, gotWritten string
	if err := store.db.QueryRow(
		`SELECT taken_at, source_at, computed_at FROM stream_summaries
		  WHERE project_id = ? AND database_id = ?`,
		string(k.ProjectID), string(k.DatabaseID),
	).Scan(&gotTaken, &gotSource, &gotWritten); err != nil {
		t.Fatal(err)
	}
	if gotTaken != formatHistoryTS(taken) || gotSource != formatHistoryTS(source) ||
		gotWritten != formatHistoryTS(ss.ComputedAt) {
		t.Fatalf("stored timestamps = %q/%q/%q", gotTaken, gotSource, gotWritten)
	}

	from := taken.Truncate(time.Second)
	got, err := store.ListSummaries(context.Background(), k, TimeRange{From: &from})
	if err != nil || len(got) != 1 {
		t.Fatalf("range from stored second: %d summaries, %v", len(got), err)
	}
}

func TestSummaryKeyRejectsNullProject(t *testing.T) {
	store := testStore(t)
	_, err := store.db.Exec(`
		INSERT INTO stream_summaries
		    (project_id, database_id, kind, node_label, schema_ref_hash, content_hash,
		     taken_at, source_at, summary_version, computed_at, summary_json)
		VALUES (NULL, 'db', 'planner', '', 'sref', 'hash', '2026-01-01T00:00:00Z',
		        '2026-01-01T00:00:00Z', 1, '2026-01-01T00:00:00Z', '{}')`)
	if err == nil {
		t.Fatal("NULL project_id must violate NOT NULL")
	}
}

func TestListSummariesSkipsCorruptRows(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	k := key("acme", "primary")
	base := time.Now().UTC().Truncate(time.Second)

	putSummary(t, store, k, summaryFixture(KindPlanner.String(), "", "pl-good", "sref", base, base))
	if _, err := store.db.ExecContext(ctx, `
		INSERT INTO stream_summaries
		    (project_id, database_id, kind, node_label, schema_ref_hash, content_hash,
		     taken_at, source_at, summary_version, computed_at, summary_json)
		VALUES (?, ?, 'planner', '', 'sref', 'pl-bad', ?, ?, 1, ?, '{not json')`,
		string(k.ProjectID), string(k.DatabaseID), formatHistoryTS(base),
		formatHistoryTS(base), formatHistoryTS(base)); err != nil {
		t.Fatal(err)
	}

	got, err := store.ListSummaries(ctx, k, TimeRange{})
	if err != nil {
		t.Fatalf("corrupt row failed the list: %v", err)
	}
	if len(got) != 1 || got[0].ContentHash != "pl-good" {
		t.Fatalf("surviving summaries = %+v", got)
	}
}

func TestDeleteActivitySummaryOnlyOwnedRow(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	k := key("acme", "primary")
	base := time.Now().UTC().Truncate(time.Second)

	a := activityFixture("sref", "act-twin", "primary", false)
	a.Node.Timestamp = base
	if _, err := store.PutActivity(ctx, k, a); err != nil {
		t.Fatal(err)
	}
	a.Node.Timestamp = base.Add(time.Minute)
	if _, err := store.PutActivity(ctx, k, a); err != nil {
		t.Fatal(err)
	}

	putSummary(t, store, k, summaryFixture(KindActivity.String(), "primary", "act-twin",
		"sref", base.Add(time.Minute), base.Add(time.Minute)))

	rows, err := store.List(ctx, k, ActivityKind("primary"), TimeRange{})
	if err != nil || len(rows) != 2 {
		t.Fatalf("activity rows: %d, %v", len(rows), err)
	}
	if _, err := store.DeleteSnapshot(ctx, k, rows[1]); err != nil {
		t.Fatalf("delete older activity twin: %v", err)
	}
	if n := countSummaries(t, store, k); n != 1 {
		t.Fatalf("older twin deletion removed canonical summary: %d left", n)
	}

	if _, err := store.DeleteSnapshot(ctx, k, rows[0]); err != nil {
		t.Fatalf("delete canonical activity: %v", err)
	}
	if n := countSummaries(t, store, k); n != 0 {
		t.Fatalf("canonical deletion left summary: %d", n)
	}

	// Re-capturing the same payload must not resurrect the deleted cache row.
	a.Node.Timestamp = base
	if _, err := store.PutActivity(ctx, k, a); err != nil {
		t.Fatal(err)
	}
	if n := countSummaries(t, store, k); n != 0 {
		t.Fatalf("re-capture resurrected summary: %d", n)
	}
}

func TestDeleteSchemaSummaryTwinAware(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	k := key("acme", "primary")
	base := time.Now().UTC().Truncate(time.Second)

	seedSchema(t, store, k, "schema-a", base)
	seedSchema(t, store, k, "schema-b", base.Add(time.Minute))
	seedSchema(t, store, k, "schema-a", base.Add(2*time.Minute))

	p := plannerFixture("schema-a", "pl-a", "appdb")
	p.Timestamp = base.Add(2 * time.Minute)
	if _, err := store.PutPlanner(ctx, k, p); err != nil {
		t.Fatal(err)
	}
	putSummary(t, store, k, summaryFixture(KindSchema.String(), "", "schema-a",
		"schema-a", base.Add(2*time.Minute), base.Add(2*time.Minute)))
	putSummary(t, store, k, summaryFixture(KindPlanner.String(), "", "pl-a",
		"schema-a", p.Timestamp, p.Timestamp))

	rows, err := store.ListSchema(ctx, k, TimeRange{})
	if err != nil || len(rows) != 3 {
		t.Fatalf("schema rows: %d, %v", len(rows), err)
	}
	if _, err := store.DeleteSchemaSnapshot(ctx, k, rows[2]); err != nil {
		t.Fatalf("delete older schema twin: %v", err)
	}
	if n := countSummaries(t, store, k); n != 2 {
		t.Fatalf("older twin deletion removed surviving summaries: %d left", n)
	}

	if _, err := store.DeleteSchemaSnapshot(ctx, k, rows[0]); err != nil {
		t.Fatalf("delete final schema twin: %v", err)
	}
	if n := countSummaries(t, store, k); n != 0 {
		t.Fatalf("final twin deletion left summaries: %d", n)
	}
}

func TestDeleteSchemaSummaryUsesReturnedHash(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	k := key("acme", "primary")
	base := time.Now().UTC().Truncate(time.Second)

	seedSchema(t, store, k, "solo-schema", base)
	putSummary(t, store, k, summaryFixture(KindSchema.String(), "", "solo-schema",
		"solo-schema", base, base))
	rows, err := store.ListSchema(ctx, k, TimeRange{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("schema rows: %d, %v", len(rows), err)
	}
	if _, err := store.DeleteSchemaSnapshot(ctx, k, SnapshotSummary{ID: rows[0].ID}); err != nil {
		t.Fatal(err)
	}
	if n := countSummaries(t, store, k); n != 0 {
		t.Fatalf("ID-only deletion left summary: %d", n)
	}
}

func TestPutSchemaRefreshInvalidatesSummary(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	k := key("acme", "primary")

	snap := testSnapshot("refresh-hash", "appdb")
	snap.DependenciesHash = "dep-1"
	if _, err := store.PutSchema(ctx, k, snap); err != nil {
		t.Fatal(err)
	}
	putSummary(t, store, k, summaryFixture(KindSchema.String(), "", "refresh-hash",
		"refresh-hash", snap.Timestamp, snap.Timestamp))

	changed := *snap
	changed.DependenciesHash = "dep-2"
	if _, err := store.PutSchema(ctx, k, &changed); err != nil {
		t.Fatal(err)
	}
	if n := countSummaries(t, store, k); n != 0 {
		t.Fatalf("same-hash refresh left stale summary: %d", n)
	}
}

func TestPruneRemovesOrphanSummaries(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	k := key("acme", "primary")
	now := time.Now().UTC().Truncate(time.Second)

	a := activityFixture("sref", "act-live", "primary", false)
	a.Node.Timestamp = now
	if _, err := store.PutActivity(ctx, k, a); err != nil {
		t.Fatal(err)
	}
	putSummary(t, store, k, summaryFixture(KindActivity.String(), "primary", "act-live",
		"sref", now, now))
	putSummary(t, store, k, summaryFixture(KindPlanner.String(), "", "pl-orphan",
		"sref", now, now))

	if _, err := store.Prune(ctx, k, PruneOptions{
		Cutoff:      now.Add(-time.Hour),
		KeepSchemas: 1,
		KeepPlanner: 1,
	}); err != nil {
		t.Fatal(err)
	}
	got := listSummaries(t, store, k)
	if len(got) != 1 || got[0].ContentHash != "act-live" {
		t.Fatalf("summaries after prune = %+v", got)
	}
}

func TestOpenRecreatesSummaryTableWithoutVersionBump(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.db")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if v := userVersion(t, store); v != HistorySchemaVersion {
		t.Fatalf("user_version = %d, want %d", v, HistorySchemaVersion)
	}
	if _, err := store.db.Exec(`DROP TABLE stream_summaries`); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if v := userVersion(t, reopened); v != HistorySchemaVersion {
		t.Fatalf("reopen user_version = %d, want %d", v, HistorySchemaVersion)
	}
	putSummary(t, reopened, key("acme", "primary"),
		summaryFixture(KindPlanner.String(), "", "pl-after-reopen", "sref",
			time.Now().UTC().Truncate(time.Second), time.Now().UTC().Truncate(time.Second)))
}
