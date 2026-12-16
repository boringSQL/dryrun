package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/internal/schema"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newSummarizeFixture(t *testing.T) (*history.Store, history.SnapshotKey, time.Time) {
	t.Helper()
	return openSQLite(t), syncKey("acme", "primary"), time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
}

func putCaptures(t *testing.T, store *history.Store, k history.SnapshotKey, snaps ...history.StoredSnapshot) {
	t.Helper()
	for _, s := range snaps {
		_, err := store.Put(context.Background(), k, s)
		must(t, err)
	}
}

// planner captures one hour apart
func planners(t1 time.Time, hashes ...string) []history.StoredSnapshot {
	out := make([]history.StoredSnapshot, len(hashes))
	for i, h := range hashes {
		out[i] = history.WrapPlanner(syncTestPlanner("sh-1", h, "appdb", t1.Add(time.Duration(i)*time.Hour)))
	}
	return out
}

func schemaSnap(hash string, at time.Time, deps string, tables ...schema.Table) *schema.SchemaSnapshot {
	return &schema.SchemaSnapshot{PgVersion: "PostgreSQL 17.0", Database: "appdb", Timestamp: at,
		ContentHash: hash, DependenciesHash: deps, Tables: tables}
}

// query captures one hour apart on one label, each answered by its own server
func querySeries(t1 time.Time, starts ...time.Time) []history.StoredSnapshot {
	out := make([]history.StoredSnapshot, len(starts))
	for i := range starts {
		q := syncTestQueryStats("sh-1", fmt.Sprintf("q-%d", i), "primary", t1.Add(time.Duration(i)*time.Hour))
		q.Node.PostmasterStartTime = &starts[i]
		out[i] = history.WrapQueryStats(q)
	}
	return out
}

func summaryOf(t *testing.T, store *history.Store, k history.SnapshotKey, tag history.SnapshotKindTag, node, hash string) *snapshot.StreamSummary {
	t.Helper()
	list, err := store.ListSummaries(context.Background(), k, history.TimeRange{})
	must(t, err)
	for _, ss := range list {
		if ss.Kind == tag.String() && ss.Node == node && ss.ContentHash == hash {
			return ss
		}
	}
	return nil
}

// a store that can also be corrupted through a second connection
func openCorruptible(t *testing.T) (*history.Store, *sql.DB, history.SnapshotKey, time.Time) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "history.db")
	store, err := history.Open(path)
	must(t, err)
	t.Cleanup(func() { store.Close() })
	raw, err := sql.Open("sqlite", path)
	must(t, err)
	t.Cleanup(func() { raw.Close() })
	return store, raw, syncKey("acme", "primary"), time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
}

func captureWarnings(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

type cancelWriter struct{ cancel func() }

func (w cancelWriter) Write(p []byte) (int, error) { w.cancel(); return len(p), nil }

func TestSummarizePlannerChain(t *testing.T) {
	store, k, t1 := newSummarizeFixture(t)
	putCaptures(t, store, k, planners(t1, "pl-1", "pl-2")...)

	var report bytes.Buffer
	res, err := runSummarize(context.Background(), store, k, summarizeOptions{}, &report)
	must(t, err)
	if got := res[history.KindPlanner]; got.Computed != 2 || got.UpToDate != 0 {
		t.Fatalf("planner counts = %+v", got)
	}
	if got := summaryOf(t, store, k, history.KindPlanner, "", "pl-2"); got == nil || got.Planner.FromHash != "pl-1" {
		t.Errorf("pl-2 = %+v, want pl-1 as baseline", got)
	}
	if !strings.Contains(report.String(), "planner:  2 computed, 0 up to date") {
		t.Errorf("report = %q", report.String())
	}

	// a second run changes nothing; --refresh recomputes
	res, err = runSummarize(context.Background(), store, k, summarizeOptions{}, io.Discard)
	must(t, err)
	if got := res[history.KindPlanner]; got.Computed != 0 || got.UpToDate != 2 {
		t.Errorf("rerun counts = %+v, want both up to date", got)
	}
	res, err = runSummarize(context.Background(), store, k, summarizeOptions{Refresh: true}, io.Discard)
	must(t, err)
	if got := res[history.KindPlanner]; got.Computed != 2 {
		t.Errorf("--refresh counts = %+v, want both recomputed", got)
	}
}

func TestSummarizeSince(t *testing.T) {
	store, raw, k, t1 := openCorruptible(t)
	putCaptures(t, store, k, planners(t1, "pl-1", "pl-2", "pl-3")...)
	// pl-1 is corrupt, but it sits outside the window and is nobody's baseline
	_, err := raw.Exec(`UPDATE planner_stats SET payload_json = '{' WHERE content_hash = 'pl-1'`)
	must(t, err)

	logs := captureWarnings(t)
	cut := t1.Add(90 * time.Minute)
	res, err := runSummarize(context.Background(), store, k, summarizeOptions{Since: &cut}, io.Discard)
	must(t, err)
	if got := res[history.KindPlanner]; got.Computed != 1 || got.UpToDate != 0 {
		t.Errorf("counts = %+v, want only the row inside the window", got)
	}
	if summaryOf(t, store, k, history.KindPlanner, "", "pl-1") != nil {
		t.Error("a row before --since must not be written")
	}
	if got := summaryOf(t, store, k, history.KindPlanner, "", "pl-3"); got == nil || got.Planner.FromHash != "pl-2" {
		t.Errorf("pl-3 = %+v, want the out-of-window pl-2 as baseline", got)
	}
	if logs.Len() != 0 {
		t.Errorf("read a payload outside the window: %q", logs.String())
	}
}

func TestSummarizeSchemaTwins(t *testing.T) {
	ctx := context.Background()
	store, k, t1 := newSummarizeFixture(t)
	users := schema.Table{Schema: "public", Name: "users"}
	putCaptures(t, store, k,
		history.WrapSchema(schemaSnap("s-a", t1, "d1", users)),
		history.WrapSchema(schemaSnap("s-b", t1.Add(time.Hour), "d1", users)),
		history.WrapSchema(schemaSnap("s-a", t1.Add(2*time.Hour), "d1", users)))

	// A -> B -> A: older A is B's baseline but does not own a summary.
	res, err := runSummarize(ctx, store, k, summarizeOptions{}, io.Discard)
	must(t, err)
	if got := res[history.KindSchema]; got.Computed != 2 {
		t.Errorf("schema counts = %+v, want two canonical rows", got)
	}
	if b := summaryOf(t, store, k, history.KindSchema, "", "s-b"); b == nil || b.Schema.FromHash != "s-a" {
		t.Errorf("B = %+v, want the older A as baseline", b)
	}
	canonical := summaryOf(t, store, k, history.KindSchema, "", "s-a")
	if canonical == nil || !canonical.TakenAt.Equal(t1.Add(2*time.Hour)) || canonical.Schema.FromHash != "s-b" {
		t.Fatalf("canonical A = %+v, want the newest twin diffed against B", canonical)
	}

	// deleting the newest twin moves the owner to the surviving row
	rows, err := store.ListSchema(ctx, k, history.TimeRange{})
	must(t, err)
	var newest history.SnapshotSummary
	for _, row := range rows {
		if row.ContentHash == "s-a" && row.Timestamp.Equal(t1.Add(2*time.Hour)) {
			newest = row
		}
	}
	if newest.ID == 0 {
		t.Fatal("newest s-a twin not listed")
	}
	_, err = store.DeleteSnapshot(ctx, k, newest)
	must(t, err)
	_, err = runSummarize(ctx, store, k, summarizeOptions{}, io.Discard)
	must(t, err)
	moved := summaryOf(t, store, k, history.KindSchema, "", "s-a")
	if moved == nil || !moved.TakenAt.Equal(t1) || !moved.Schema.Initial {
		t.Errorf("summary = %+v, want the surviving twin summarised as the first row", moved)
	}
}

func TestSummarizeSchemaRefreshInPlace(t *testing.T) {
	ctx := context.Background()
	store, k, t1 := newSummarizeFixture(t)
	users := schema.Table{Schema: "public", Name: "users"}
	orders := schema.Table{Schema: "public", Name: "orders"}
	putCaptures(t, store, k,
		history.WrapSchema(schemaSnap("s-a", t1, "d1", users)),
		history.WrapSchema(schemaSnap("s-b", t1.Add(time.Hour), "d1", users)))
	_, err := runSummarize(ctx, store, k, summarizeOptions{}, io.Discard)
	must(t, err)

	// the deps hash lets PutSchema rewrite the payload under one hash; the added
	// table is what the next summary has to show
	_, err = store.PutSchema(ctx, k, schemaSnap("s-b", t1.Add(2*time.Hour), "d2", users, orders))
	must(t, err)
	res, err := runSummarize(ctx, store, k, summarizeOptions{}, io.Discard)
	must(t, err)
	if got := res[history.KindSchema]; got.Computed != 1 || got.UpToDate != 1 {
		t.Errorf("schema counts = %+v, want only the refreshed row recomputed", got)
	}
	got := summaryOf(t, store, k, history.KindSchema, "", "s-b")
	if got == nil || got.Schema.Added != 1 || !got.SourceAt.Equal(t1.Add(2*time.Hour)) {
		t.Errorf("refreshed s-b = %+v, want one table added at the new payload time", got)
	}
}

func TestSummarizeQueryPool(t *testing.T) {
	store, k, t1 := newSummarizeFixture(t)
	s1, s2, s3 := t1.Add(-3*time.Hour), t1.Add(-2*time.Hour), t1.Add(-1*time.Hour)
	putCaptures(t, store, k, querySeries(t1, s1, s2, s1, s3)...)
	_, err := runSummarize(context.Background(), store, k, summarizeOptions{}, io.Discard)
	must(t, err)

	// the label alternates servers: a capture pairs with its own server's
	// earlier capture, not with the other server's
	own := summaryOf(t, store, k, history.KindQuery, "primary", "q-2")
	if own == nil || own.Query.Incomparable != "" || !own.Query.OwnBaseline {
		t.Fatalf("q-2 = %+v, want its own server's baseline", own)
	}
	if own.Query.FromHash != "q-0" || own.BaselineHash != "q-0" || own.Query.Window != 2*time.Hour {
		t.Errorf("q-2 baseline = %q/%q window %s, want q-0 over two hours", own.Query.FromHash, own.BaselineHash, own.Query.Window)
	}

	// a server that has never answered before has no baseline: subtract nothing
	refused := summaryOf(t, store, k, history.KindQuery, "primary", "q-3")
	if refused == nil || !strings.Contains(refused.Query.Incomparable, "rotates") || refused.Query.OwnBaseline || refused.BaselineHash != "" {
		t.Errorf("q-3 = %+v, want a rotation refusal", refused)
	}

	// A late own-server capture changes q-2's baseline without changing its predecessor.
	late := syncTestQueryStats("sh-1", "q-late", "primary", t1.Add(30*time.Minute))
	late.Node.PostmasterStartTime = &s1
	putCaptures(t, store, k, history.WrapQueryStats(late))
	res, err := runSummarize(context.Background(), store, k, summarizeOptions{}, io.Discard)
	must(t, err)
	if got := res[history.KindQuery]; got.Computed != 3 || got.UpToDate != 2 {
		t.Errorf("query counts after late capture = %+v, want 3 computed, 2 up to date", got)
	}
	own = summaryOf(t, store, k, history.KindQuery, "primary", "q-2")
	if own == nil || own.BaselineHash != "q-late" || own.Query.FromHash != "q-late" || own.Query.Window != 90*time.Minute {
		t.Errorf("q-2 after late capture = %+v, want q-late as baseline over 90m", own)
	}
}

func TestSummarizeCorruptPayload(t *testing.T) {
	store, raw, k, t1 := openCorruptible(t)
	putCaptures(t, store, k, planners(t1, "pl-1", "pl-2", "pl-3")...)
	_, err := raw.Exec(`UPDATE planner_stats SET payload_json = '{' WHERE content_hash = 'pl-2'`)
	must(t, err)

	logs := captureWarnings(t)
	res, err := runSummarize(context.Background(), store, k, summarizeOptions{}, io.Discard)
	must(t, err)
	if got := res[history.KindPlanner]; got.Computed != 2 {
		t.Errorf("counts = %+v, want the two readable rows", got)
	}
	if got := summaryOf(t, store, k, history.KindPlanner, "", "pl-3"); got == nil || got.Planner.FromHash != "pl-1" {
		t.Errorf("pl-3 = %+v, want the last payload that loaded as baseline", got)
	}
	if !strings.Contains(logs.String(), "could not load capture") {
		t.Errorf("no warning logged, got %q", logs.String())
	}
}

func TestSummarizeCancellation(t *testing.T) {
	store, k, t1 := newSummarizeFixture(t)
	putCaptures(t, store, k, planners(t1, "pl-1", "pl-2", "pl-3", "pl-4", "pl-5", "pl-6")...)

	// cancelling on the first write stops the run instead of warning through it
	logs := captureWarnings(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := runSummarize(ctx, store, k, summarizeOptions{}, cancelWriter{cancel})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	list, err := store.ListSummaries(context.Background(), k, history.TimeRange{})
	must(t, err)
	if len(list) != 0 || logs.Len() != 0 {
		t.Errorf("cancelled run wrote %d summaries and logged %q", len(list), logs.String())
	}
}

func TestEnsureSummariesDropsStaleOnRecomputeFailure(t *testing.T) {
	store, raw, k, t1 := openCorruptible(t)
	putCaptures(t, store, k, planners(t1, "pl-1", "pl-2")...)
	_, err := raw.Exec(`UPDATE planner_stats SET payload_json = '{' WHERE content_hash = 'pl-2'`)
	must(t, err)
	stale := &snapshot.StreamSummary{
		Kind: "planner", ContentHash: "pl-2", TakenAt: t1.Add(time.Hour), SourceAt: t1.Add(time.Hour),
		Version: 1, Planner: &snapshot.PlannerSummary{NoBaseline: true},
	}
	must(t, store.PutSummaries(context.Background(), k, []*snapshot.StreamSummary{stale}))
	rows, err := store.List(context.Background(), k, history.PlannerKind(), history.TimeRange{})
	must(t, err)
	_ = captureWarnings(t)
	sums, err := ensureSummaries(context.Background(), store, k, rows, io.Discard)
	must(t, err)
	if _, ok := sums[summaryKey("planner", "", "pl-2")]; ok {
		t.Error("failed recomputation returned the stale summary")
	}
}

func TestSummariesCacheReadFailure(t *testing.T) {
	ctx := context.Background()
	store, raw, k, t1 := openCorruptible(t)
	putCaptures(t, store, k, planners(t1, "pl-1")...)
	_, err := raw.Exec("DROP TABLE stream_summaries")
	must(t, err)
	if _, err := runSummarize(ctx, store, k, summarizeOptions{}, io.Discard); err == nil {
		t.Error("prewarm hid a summary cache read error")
	}
	rows, err := store.List(ctx, k, history.PlannerKind(), history.TimeRange{})
	must(t, err)
	_ = captureWarnings(t)
	sums, err := ensureSummaries(ctx, store, k, rows, io.Discard)
	must(t, err)
	if len(sums) != 1 {
		t.Fatalf("got %d in-memory summaries, want 1", len(sums))
	}
}

func TestEnsureSummariesReadOnlyFallback(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores file modes")
	}
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "history.db")
	store, err := history.Open(path)
	must(t, err)
	k := syncKey("acme", "primary")
	t1 := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	putCaptures(t, store, k, planners(t1, "pl-1", "pl-2")...)
	store.Close()
	raw, err := sql.Open("sqlite", path)
	must(t, err)
	if _, err := raw.Exec("PRAGMA journal_mode = DELETE"); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	raw.Close()
	if err := os.Chmod(path, 0o444); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o644) })

	ro, err := history.Open(path)
	must(t, err)
	defer ro.Close()
	rows, err := ro.List(ctx, k, history.PlannerKind(), history.TimeRange{})
	must(t, err)
	logs := captureWarnings(t)
	sums, err := ensureSummaries(ctx, ro, k, rows, io.Discard)
	must(t, err)
	if len(sums) != len(rows) {
		t.Fatalf("got %d summaries, want %d in memory", len(sums), len(rows))
	}
	if got := strings.Count(logs.String(), "could not save summaries"); got != 1 {
		t.Errorf("save warning printed %d times, want once: %q", got, logs.String())
	}
	stored, err := ro.ListSummaries(ctx, k, history.TimeRange{})
	must(t, err)
	if len(stored) != 0 {
		t.Errorf("read-only store persisted %d summaries", len(stored))
	}
	if _, err := runSummarize(ctx, ro, k, summarizeOptions{}, io.Discard); err == nil {
		t.Error("prewarm succeeded on a read-only store")
	}
}

func TestEnsureSummariesNewerStoreComputesInMemory(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "history.db")
	store, err := history.Open(path)
	must(t, err)
	k := syncKey("acme", "primary")
	t1 := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	putCaptures(t, store, k, planners(t1, "pl-1")...)
	store.Close()
	raw, err := sql.Open("sqlite", path)
	must(t, err)
	if _, err := raw.Exec("PRAGMA user_version = 999"); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	raw.Close()

	newer, err := history.Open(path)
	must(t, err)
	defer newer.Close()
	if newer.Compat() != history.CompatNewer {
		t.Fatalf("compat = %v, want newer", newer.Compat())
	}
	rows, err := newer.List(ctx, k, history.PlannerKind(), history.TimeRange{})
	must(t, err)
	sums, err := ensureSummaries(ctx, newer, k, rows, io.Discard)
	must(t, err)
	if len(sums) != 1 {
		t.Fatalf("got %d summaries, want 1 in memory", len(sums))
	}
	stored, err := newer.ListSummaries(ctx, k, history.TimeRange{})
	must(t, err)
	if len(stored) != 0 {
		t.Errorf("newer store persisted %d summaries", len(stored))
	}
}

func TestSummarizeFilters(t *testing.T) {
	store, k, t1 := newSummarizeFixture(t)
	putCaptures(t, store, k,
		history.WrapPlanner(syncTestPlanner("sh-1", "pl-1", "appdb", t1)),
		history.WrapActivity(syncTestActivity("sh-1", "ac-a", "a", t1, false)),
		history.WrapActivity(syncTestActivity("sh-1", "ac-b", "b", t1, false)))

	res, err := runSummarize(context.Background(), store, k, summarizeOptions{Node: "a"}, io.Discard)
	must(t, err)
	if a, p := res[history.KindActivity], res[history.KindPlanner]; a.Computed != 1 || p.Computed != 0 {
		t.Errorf("--node a counts = activity %+v planner %+v", a, p)
	}

	res, err = runSummarize(context.Background(), store, k,
		summarizeOptions{Kind: history.KindPlanner, HasKind: true}, io.Discard)
	must(t, err)
	if a, p := res[history.KindActivity], res[history.KindPlanner]; a.Computed != 0 || p.Computed != 1 {
		t.Errorf("--kind planner counts = activity %+v planner %+v", a, p)
	}
}

func TestNeedsSummary(t *testing.T) {
	t1 := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	row := history.SnapshotSummary{Timestamp: t1, PayloadTimestamp: t1}
	current := func() *snapshot.StreamSummary {
		return &snapshot.StreamSummary{TakenAt: t1, SourceAt: t1, Version: snapshot.SummaryVersion}
	}
	if needsSummary(row, current(), "", false) {
		t.Error("a summary of the same row and payload is not current")
	}
	refreshed := row
	refreshed.PayloadTimestamp = t1.Add(time.Hour)
	if !needsSummary(refreshed, current(), "", false) {
		t.Error("a refreshed payload must be recomputed")
	}
	moved, stale, future := current(), current(), current()
	moved.TakenAt = t1.Add(-time.Hour)
	stale.SourceAt = t1.Add(-time.Hour)
	future.Version = snapshot.SummaryVersion + 1
	if !needsSummary(row, moved, "", false) {
		t.Error("a summary of a moved canonical row is not current")
	}
	if !needsSummary(row, stale, "", false) {
		t.Error("a summary of an older payload is not current")
	}
	if needsSummary(row, future, "", true) {
		t.Error("a newer version must be left alone")
	}
}
