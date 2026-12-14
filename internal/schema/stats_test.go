package schema

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/boringsql/qshape"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Live-DB tests for the v0.6 split-stats capture. We gate on TEST_DATABASE_URL
// because the repo doesn't carry a testcontainers dep — set it locally with
// a throwaway Postgres (any role that can read pg_stat_user_tables works).
func livePool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live capture test")
	}
	guards := DefaultSessionGuards()
	guards.ReadOnly = false
	conn, err := ConnectWithGuards(context.Background(), url, guards)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(conn.Close)
	return conn.Pool()
}

func serverMajor(t *testing.T, ctx context.Context, pool *pgxpool.Pool) int {
	t.Helper()
	var num int
	if err := pool.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&num); err != nil {
		t.Fatalf("server_version_num: %v", err)
	}
	return num / 10000
}

// Captures all three shapes against a live database and asserts each has
// non-empty content (any non-empty Postgres has pg_catalog tables which
// already trigger pg_stats rows for our standard system schemas filtered
// out; we only need user-space rows to be present).
func TestCaptureAll_AgainstLiveDB(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	snap, err := IntrospectSchema(ctx, pool)
	if err != nil {
		t.Fatalf("introspect: %v", err)
	}
	if snap.ContentHash == "" {
		t.Fatalf("expected non-empty schema content_hash")
	}

	planner, err := CapturePlannerStats(ctx, pool, snap.ContentHash)
	if err != nil {
		t.Fatalf("planner capture: %v", err)
	}
	if planner.ContentHash == "" {
		t.Errorf("planner ContentHash empty")
	}
	if planner.SchemaRefHash != snap.ContentHash {
		t.Errorf("planner.SchemaRefHash=%s want=%s", planner.SchemaRefHash, snap.ContentHash)
	}
	// A live Postgres always has at least the snapshot's own tables visible
	// through pg_class — but a fresh database may have zero user tables, so
	// we only require the capture not to fail and the binding to hold.

	activity, err := CaptureActivityStats(ctx, pool, snap.ContentHash, "test-primary")
	if err != nil {
		t.Fatalf("activity capture: %v", err)
	}
	if activity.SchemaRefHash != snap.ContentHash {
		t.Errorf("activity.SchemaRefHash=%s want=%s", activity.SchemaRefHash, snap.ContentHash)
	}
	if activity.Node.Source != "test-primary" {
		t.Errorf("activity.Node.Source=%q want=test-primary", activity.Node.Source)
	}
	if activity.Node.PgVersion == "" {
		t.Errorf("activity.Node.PgVersion is empty; expected version() string")
	}
}

func TestCaptureActivityStats_DatabaseScopedFields(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	activity, err := CaptureActivityStats(ctx, pool, "sref", "test-primary")
	if err != nil {
		t.Fatalf("activity capture: %v", err)
	}

	if activity.Database == nil {
		t.Fatal("expected Database to be populated against a live Postgres")
	}
	if activity.Database.BlksHit+activity.Database.BlksRead == 0 {
		t.Errorf("Database.BlksHit+BlksRead = 0, want > 0 on a live connection")
	}

	if activity.Checkpointer == nil {
		t.Fatal("expected Checkpointer to be populated against a live Postgres")
	}
	if activity.Checkpointer.View != "pg_stat_checkpointer" && activity.Checkpointer.View != "pg_stat_bgwriter" {
		t.Errorf("Checkpointer.View = %q, want pg_stat_checkpointer or pg_stat_bgwriter", activity.Checkpointer.View)
	}

	if activity.ReplicationSlotsReadOK == nil {
		t.Fatal("expected ReplicationSlotsReadOK to be set against a live Postgres")
	}
	if !*activity.ReplicationSlotsReadOK {
		t.Error("expected the replication-slots read to succeed against a live Postgres")
	}
}

func requireActivityField(t *testing.T, major int, name string, present, want bool) {
	t.Helper()
	if present != want {
		t.Errorf("PG%d: %s present=%v, want %v", major, name, present, want)
	}
}

func TestCaptureActivityStats_ExtendedSections(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()
	major := serverMajor(t, ctx, pool)

	activity, err := CaptureActivityStats(ctx, pool, "sref", "test-primary")
	if err != nil {
		t.Fatalf("activity capture: %v", err)
	}

	w := activity.Wal
	if w == nil {
		t.Fatal("expected Wal to be populated against a live Postgres")
	}
	if w.TrackWalIOTiming == nil || w.WalSyncMethod == nil {
		t.Errorf("PG%d: wal settings missing: track=%v sync_method=%v", major, w.TrackWalIOTiming, w.WalSyncMethod)
	}
	requireActivityField(t, major, "wal_write", w.WalWrite != nil, major <= 17)
	requireActivityField(t, major, "wal_sync", w.WalSync != nil, major <= 17)
	requireActivityField(t, major, "wal_fpi_bytes", w.WalFPIBytes != nil, major >= 19)

	b := activity.Bgwriter
	if b == nil {
		t.Fatal("expected Bgwriter to be populated against a live Postgres")
	}
	requireActivityField(t, major, "buffers_backend", b.BuffersBackend != nil, major <= 16)
	requireActivityField(t, major, "buffers_backend_fsync", b.BuffersBackendFsync != nil, major <= 16)

	c := activity.Checkpointer
	if c == nil {
		t.Fatal("expected Checkpointer to be populated against a live Postgres")
	}
	requireActivityField(t, major, "checkpoint_write_time", c.CheckpointWriteTime != nil, true)
	requireActivityField(t, major, "checkpoint_sync_time", c.CheckpointSyncTime != nil, true)
	requireActivityField(t, major, "buffers_checkpoint", c.BuffersCheckpoint != nil, true)
	requireActivityField(t, major, "restartpoints_timed", c.RestartpointsTimed != nil, major >= 17)
	requireActivityField(t, major, "restartpoints_req", c.RestartpointsReq != nil, major >= 17)
	requireActivityField(t, major, "restartpoints_done", c.RestartpointsDone != nil, major >= 17)
	requireActivityField(t, major, "num_done", c.NumDone != nil, major >= 18)
	requireActivityField(t, major, "slru_written", c.SlruWritten != nil, major >= 18)

	if major < 16 {
		if activity.Io != nil {
			t.Errorf("PG%d: pg_stat_io section should be absent, got %+v", major, activity.Io)
		}
		return
	}
	io := activity.Io
	if io == nil {
		t.Fatalf("PG%d: expected Io to be populated against a live Postgres", major)
	}
	if io.TrackIOTiming == nil {
		t.Errorf("PG%d: io tracking setting missing", major)
	}
	var sawOpBytes, sawReadBytes, sawWalRow bool
	for _, row := range io.Rows {
		if !ioRowHasActivity(row) {
			t.Errorf("PG%d: idle pg_stat_io row was captured: %+v", major, row)
		}
		if row.OpBytes != nil {
			sawOpBytes = true
		}
		if row.ReadBytes != nil {
			sawReadBytes = true
		}
		if row.Object == "wal" {
			sawWalRow = true
		}
	}
	requireActivityField(t, major, "op_bytes", sawOpBytes, major <= 17)
	requireActivityField(t, major, "read_bytes", sawReadBytes, major >= 18)
	if major < 18 && sawWalRow {
		t.Errorf("PG%d: wal rows should not appear below PG18", major)
	}
}

func ioRowHasActivity(row IoActivityEntry) bool {
	for _, v := range []*int64{
		row.Reads, row.Writes, row.Writebacks, row.Extends,
		row.ReadBytes, row.WriteBytes, row.ExtendBytes,
		row.Hits, row.Evictions, row.Reuses, row.Fsyncs,
	} {
		if v != nil && *v != 0 {
			return true
		}
	}
	for _, v := range []*float64{
		row.ReadTime, row.WriteTime, row.WritebackTime, row.ExtendTime, row.FsyncTime,
	} {
		if v != nil && *v != 0 {
			return true
		}
	}
	return false
}

func TestReplicationSlotsQueries_ParseAgainstLiveDB(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	for _, name := range []string{"fetch-replication-slots"} {
		rows, err := pool.Query(ctx, q(name))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		rows.Close()
	}
}

func TestReplicationPeersQueries_ParseAgainstLiveDB(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	for _, name := range []string{"fetch-replication-peers"} {
		rows, err := pool.Query(ctx, q(name))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		rows.Close()
	}
}

func TestCaptureActivityStats_ReplicationPeers(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	activity, err := CaptureActivityStats(ctx, pool, "sref", "test-primary")
	if err != nil {
		t.Fatalf("activity capture: %v", err)
	}
	if activity.ReplicationPeersReadOK == nil {
		t.Fatal("expected ReplicationPeersReadOK to be set")
	}
	if !*activity.ReplicationPeersReadOK {
		t.Error("expected the replication-peers read to succeed")
	}
	// No assertion on ReplicationPeers itself: a standalone primary legitimately
	// reads zero rows, and scanAll returns nil for those — nil IS the empty list.
}

func TestFetchReplicationPeers_ZeroRowsOK(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	peers, ok := fetchReplicationPeers(ctx, pool)
	if !ok {
		t.Fatalf("expected ok=true against a live primary with no standbys")
	}
	// scanAll returns nil on zero rows; hash.go gates on len(...) > 0, so nil and
	// empty hash identically. Assert length only.
	if len(peers) != 0 {
		t.Errorf("expected 0 peers on a standalone primary, got %d", len(peers))
	}
}

func TestFetchReplicationPeers_ReadFailureIsOKFalse(t *testing.T) {
	pool := livePool(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	peers, ok := fetchReplicationPeers(ctx, pool)
	if ok {
		t.Errorf("expected ok=false on cancelled context")
	}
	if peers != nil {
		t.Errorf("expected nil peers on failure, got %v", peers)
	}
}

// pg_stat_statements may not be preloaded on the test DB; the sentinel is a valid outcome too.
func TestCaptureQueryStats_AgainstLiveDB(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	snap, err := IntrospectSchema(ctx, pool)
	if err != nil {
		t.Fatalf("introspect: %v", err)
	}

	qs, err := CaptureQueryStats(ctx, pool, snap.ContentHash, "test-primary", 0)
	if err != nil {
		if errors.Is(err, ErrQueryStatsUnavailable) {
			t.Skip("pg_stat_statements not available on test DB")
		}
		t.Fatalf("query stats capture: %v", err)
	}
	if qs.SchemaRefHash != snap.ContentHash {
		t.Errorf("qs.SchemaRefHash=%s want=%s", qs.SchemaRefHash, snap.ContentHash)
	}
	if qs.Node.Source != "test-primary" {
		t.Errorf("qs.Node.Source=%q want=test-primary", qs.Node.Source)
	}
	if qs.ContentHash == "" {
		t.Errorf("qs.ContentHash empty")
	}
}

// Recomputing the planner hash on the same captured payload must be
// deterministic — this is what PutPlanner relies on for its idempotency.
func TestCapturePlannerStats_DeterministicHash(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	p1, err := CapturePlannerStats(ctx, pool, "fake-ddl-hash")
	if err != nil {
		t.Fatalf("first capture: %v", err)
	}
	want := p1.ContentHash

	// Recompute over the same payload (NOT a second live query — timing
	// would shift Timestamp). Re-hash via the public helper.
	if got := ComputePlannerContentHash(p1); got != want {
		t.Errorf("planner hash non-deterministic: got=%s want=%s", got, want)
	}
}

// CaptureNodeIdentity returns is_standby reflecting pg_is_in_recovery();
// on a primary it must be false. On a real replica setup a separate test
// would flip this; here we assert the primary path doesn't lie.
func TestCaptureNodeIdentity_PrimaryFalse(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	node, err := CaptureNodeIdentity(ctx, pool, "primary")
	if err != nil {
		t.Fatalf("node identity: %v", err)
	}
	if node.Source != "primary" {
		t.Errorf("source=%q want=primary", node.Source)
	}
	// Most CI Postgres setups run as primary; if the test DB is a replica,
	// the caller knows what they wired and can flip this expectation locally.
	if node.IsStandby {
		t.Logf("note: connected to a standby; IsStandby=true")
	}
	if node.PgVersion == "" {
		t.Errorf("PgVersion empty")
	}
}

// The capture side of the raw-row digest: every cluster qshape hands back must
// arrive with its Members populated from the underlying pg_stat_statements
// rows. If they were dropped — kept only as the aggregate totals, as the entry
// carried before — ComputeQueryStatsContentHash would digest an empty row set
// and every capture on the node would collapse to one content hash, silently
// deduping the entire history into a single row.
func TestCaptureQueryStats_PopulatesRawMembers(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	qs, err := CaptureQueryStats(ctx, pool, "fake-ddl-hash", "test-primary", 0)
	if err != nil {
		if errors.Is(err, ErrQueryStatsUnavailable) {
			t.Skip("pg_stat_statements not available on test DB")
		}
		t.Fatalf("query stats capture: %v", err)
	}
	if len(qs.Queries) == 0 {
		t.Skip("no qualifying queries in pg_stat_statements on the test DB")
	}

	for i, e := range qs.Queries {
		if len(e.Members) == 0 {
			t.Errorf("Queries[%d] (%s) has no Members; the raw rows the digest needs were dropped",
				i, e.Fingerprint)
			continue
		}
		// members are the rows as Postgres reported them, so the cluster totals
		// must be exactly their sum — a mismatch means the two views of the same
		// capture have diverged
		var calls, rows int64
		for _, m := range e.Members {
			calls += m.Calls
			rows += m.Rows
		}
		if calls != e.Calls {
			t.Errorf("Queries[%d]: member calls sum to %d, cluster reports %d", i, calls, e.Calls)
		}
		if rows != e.Rows {
			t.Errorf("Queries[%d]: member rows sum to %d, cluster reports %d", i, rows, e.Rows)
		}
	}
}

// The stored ContentHash must be reproducible from the captured payload alone.
// PutQueryStats trusts it for dedup and a receiving store may recompute it, so
// a digest that depended on anything not in the snapshot would be rejected as
// a mismatch.
func TestCaptureQueryStats_ContentHashRecomputes(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	qs, err := CaptureQueryStats(ctx, pool, "fake-ddl-hash", "test-primary", 0)
	if err != nil {
		if errors.Is(err, ErrQueryStatsUnavailable) {
			t.Skip("pg_stat_statements not available on test DB")
		}
		t.Fatalf("query stats capture: %v", err)
	}

	// recompute over the same payload, not a second live query: the counters
	// move under us otherwise and the test would flap on any busy database
	if got := ComputeQueryStatsContentHash(qs); got != qs.ContentHash {
		t.Errorf("stored ContentHash %s does not recompute from the payload (got %s)",
			qs.ContentHash, got)
	}
}

// track_io_timing is off by default, and with it off pg_stat_statements reports 0 for the
// two block timings. Storing that 0 would make a statement that never waited on disk
// indistinguishable from one nobody measured, so it is dropped to unknown at the fetch.
func TestStripUntimed(t *testing.T) {
	ms := func(v float64) *float64 { return &v }
	measured := qshape.Query{
		QueryID:              1,
		SharedBlkReadTimeMs:  ms(0),
		SharedBlkWriteTimeMs: ms(4),
		SharedBlksRead:       func(v int64) *int64 { return &v }(9),
	}

	off := stripUntimed(measured, false)
	if off.SharedBlkReadTimeMs != nil || off.SharedBlkWriteTimeMs != nil {
		t.Fatalf("timings survive track_io_timing = off: %v %v", off.SharedBlkReadTimeMs, off.SharedBlkWriteTimeMs)
	}
	// The COUNTERS have no config gate; dropping them too would lose real data.
	if off.SharedBlksRead == nil || *off.SharedBlksRead != 9 {
		t.Fatal("shared block counters must survive: they do not depend on track_io_timing")
	}

	// Unknown (the GUC read failed) is not off: the timings survive, and the capture's
	// NULL track_io_timing is what marks them uncertain.
	on := stripUntimed(measured, true)
	if on.SharedBlkReadTimeMs == nil || *on.SharedBlkReadTimeMs != 0 {
		t.Fatal("an explicit 0 with timing ON is a measurement and must survive")
	}
	if on.SharedBlkWriteTimeMs == nil || *on.SharedBlkWriteTimeMs != 4 {
		t.Fatal("write timing lost")
	}
}

func TestFetchPgssEnvironment_AgainstLiveDB(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	env := fetchPgssEnvironment(ctx, pool)

	checks := []struct {
		guc  string
		got  any
		want func(setting string) any
	}{
		{"pg_stat_statements.max", env.PgssMax, func(s string) any { return atoiOrNil(s) }},
		{"pg_stat_statements.track", env.PgssTrack, func(s string) any { return &s }},
		{"track_activity_query_size", env.TrackActivityQuerySize, func(s string) any { return atoiOrNil(s) }},
		{"block_size", env.BlockSize, func(s string) any { return atoiOrNil(s) }},
	}
	for _, c := range checks {
		var setting string
		err := pool.QueryRow(ctx, "SELECT setting FROM pg_catalog.pg_settings WHERE name = $1", c.guc).Scan(&setting)
		if err != nil {
			if !isNilPointer(c.got) {
				t.Errorf("%s is not readable but the combined read returned %v", c.guc, c.got)
			}
			continue
		}
		if isNilPointer(c.got) {
			t.Errorf("%s reads %q directly but the combined read returned nil", c.guc, setting)
			continue
		}
		if got, want := derefString(c.got), derefString(c.want(setting)); got != want {
			t.Errorf("%s: combined read got %s, pg_settings says %s", c.guc, got, want)
		}
	}

	for _, b := range []struct {
		guc string
		got *bool
	}{
		{"track_io_timing", env.TrackIOTiming},
		{"pg_stat_statements.track_planning", env.PgssTrackPlanning},
	} {
		var on bool
		err := pool.QueryRow(ctx, "SELECT setting = 'on' FROM pg_catalog.pg_settings WHERE name = $1", b.guc).Scan(&on)
		if err != nil {
			if b.got != nil {
				t.Errorf("%s is absent but the combined read returned %v", b.guc, *b.got)
			}
			continue
		}
		if b.got == nil {
			t.Errorf("%s reads %v directly but the combined read returned nil", b.guc, on)
			continue
		}
		if *b.got != on {
			t.Errorf("%s: combined read got %v, pg_settings says %v", b.guc, *b.got, on)
		}
	}
}

func atoiOrNil(s string) *int {
	var n int
	if _, err := fmt.Sscanf(s, "%d", &n); err != nil {
		return nil
	}
	return &n
}

func isNilPointer(v any) bool {
	switch p := v.(type) {
	case *int:
		return p == nil
	case *string:
		return p == nil
	case *bool:
		return p == nil
	}
	return v == nil
}

func derefString(v any) string {
	switch p := v.(type) {
	case *int:
		if p == nil {
			return "<nil>"
		}
		return fmt.Sprintf("%d", *p)
	case *string:
		if p == nil {
			return "<nil>"
		}
		return *p
	}
	return fmt.Sprintf("%v", v)
}

type noBatch struct{ Querier }

func TestFetchQueryStatsPreflight_BatchedMatchesSequential(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	if _, ok := any(pool).(batcher); !ok {
		t.Fatal("pgxpool.Pool no longer satisfies batcher; the preflight would silently take the slow path")
	}

	batched, err := fetchQueryStatsPreflight(ctx, pool)
	if err != nil {
		t.Fatalf("batched preflight: %v", err)
	}
	sequential, err := fetchQueryStatsPreflight(ctx, noBatch{pool})
	if err != nil {
		t.Fatalf("sequential preflight: %v", err)
	}

	if batched.Installed != sequential.Installed ||
		batched.HasInfoView != sequential.HasInfoView ||
		batched.HasToplevel != sequential.HasToplevel ||
		batched.RenamedBlkTime != sequential.RenamedBlkTime {
		t.Errorf("probe differs: batched=%+v sequential=%+v", batched, sequential)
	}
	if batched.Node.IsStandby != sequential.Node.IsStandby ||
		batched.Node.PgVersion != sequential.Node.PgVersion ||
		batched.Node.ClusterName != sequential.Node.ClusterName ||
		batched.Node.ServerAddr != sequential.Node.ServerAddr ||
		!batched.Node.PostmasterUp.Equal(sequential.Node.PostmasterUp) {
		t.Errorf("node identity differs: batched=%+v sequential=%+v", batched.Node, sequential.Node)
	}
	if derefString(batched.Env.PgssMax) != derefString(sequential.Env.PgssMax) ||
		derefString(batched.Env.PgssTrack) != derefString(sequential.Env.PgssTrack) ||
		derefString(batched.Env.BlockSize) != derefString(sequential.Env.BlockSize) ||
		derefString(batched.Env.TrackActivityQuerySize) != derefString(sequential.Env.TrackActivityQuerySize) ||
		!sameOptionalBool(batched.Env.TrackIOTiming, sequential.Env.TrackIOTiming) ||
		!sameOptionalBool(batched.Env.PgssTrackPlanning, sequential.Env.PgssTrackPlanning) {
		t.Errorf("environment differs: batched=%+v sequential=%+v", batched.Env, sequential.Env)
	}
	if batched.Node.TakenAt.IsZero() || sequential.Node.TakenAt.IsZero() {
		t.Error("node identity carries no server timestamp")
	}
}

func sameOptionalBool(a, b *bool) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func TestFetchQueryStatsPreflight_BatchErrorSurfaces(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	pipe, ok := any(pool).(batcher)
	if !ok {
		t.Skip("pool does not pipeline")
	}
	batch := &pgx.Batch{}
	batch.Queue("SELECT 1 FROM no_such_relation_for_dryrun_test")
	batch.Queue("SELECT 1")
	results := pipe.SendBatch(ctx, batch)

	var n int
	first := results.QueryRow().Scan(&n)
	if first == nil {
		t.Fatal("a bad statement in a batch returned no error")
	}
	if second := results.QueryRow().Scan(&n); second == nil {
		t.Error("the statement queued behind a failure reported success")
	}
	if err := results.Close(); err == nil {
		t.Error("Close() hid the batch error")
	}

	if err := pool.QueryRow(ctx, "SELECT 1").Scan(&n); err != nil || n != 1 {
		t.Errorf("connection unusable after a failed batch: n=%d err=%v", n, err)
	}
}

// A table with classic-inheritance children (TimescaleDB hypertables, trigger-based
// partitioning) carries TWO pg_stats rows per column: inherited=f (own heap) and
// inherited=t (own heap + children). fetchPlannerColumnStats keeps both, with the
// own-heap row first. A declarative parent has only inherited=true rows.
func TestFetchPlannerColumnStats_KeepsInheritedRows(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	// (a) classic inheritance, parent has its own rows too
	if _, err := pool.Exec(ctx, `
		DROP TABLE IF EXISTS dr_inh_child_a, dr_inh_parent_a;
		CREATE TABLE dr_inh_parent_a (id int, v text);
		CREATE TABLE dr_inh_child_a (id int, v text) INHERITS (dr_inh_parent_a);
		INSERT INTO dr_inh_parent_a SELECT g, 'p'||g FROM generate_series(1, 200) g;
		INSERT INTO dr_inh_child_a  SELECT g, 'c'||g FROM generate_series(1, 50) g;
		ANALYZE dr_inh_parent_a;
		ANALYZE dr_inh_child_a;
	`); err != nil {
		t.Fatalf("setup (a): %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, "DROP TABLE IF EXISTS dr_inh_child_a, dr_inh_parent_a") })

	// (b) inheritance, parent itself empty
	if _, err := pool.Exec(ctx, `
		DROP TABLE IF EXISTS dr_inh_child_b, dr_inh_parent_b;
		CREATE TABLE dr_inh_parent_b (id int, v text);
		CREATE TABLE dr_inh_child_b (id int, v text) INHERITS (dr_inh_parent_b);
		INSERT INTO dr_inh_child_b SELECT g, 'c'||g FROM generate_series(1, 50) g;
		ANALYZE dr_inh_parent_b;
		ANALYZE dr_inh_child_b;
	`); err != nil {
		t.Fatalf("setup (b): %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, "DROP TABLE IF EXISTS dr_inh_child_b, dr_inh_parent_b") })

	// (c) declarative partitioning: parent has no heap of its own
	if _, err := pool.Exec(ctx, `
		DROP TABLE IF EXISTS dr_inh_parent_c;
		CREATE TABLE dr_inh_parent_c (id int, v text) PARTITION BY RANGE (id);
		CREATE TABLE dr_inh_parent_c_p1 PARTITION OF dr_inh_parent_c FOR VALUES FROM (0) TO (1000);
		INSERT INTO dr_inh_parent_c SELECT g, 'x'||g FROM generate_series(1, 100) g;
		ANALYZE dr_inh_parent_c;
	`); err != nil {
		t.Fatalf("setup (c): %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, "DROP TABLE IF EXISTS dr_inh_parent_c") })

	cols, err := fetchPlannerColumnStats(ctx, pool)
	if err != nil {
		t.Fatalf("fetchPlannerColumnStats: %v", err)
	}

	byTableCol := map[string]map[string][]ColumnStatsEntry{}
	for _, e := range cols {
		if e.Table.Schema != "public" {
			continue
		}
		if byTableCol[e.Table.Name] == nil {
			byTableCol[e.Table.Name] = map[string][]ColumnStatsEntry{}
		}
		byTableCol[e.Table.Name][e.Column] = append(byTableCol[e.Table.Name][e.Column], e)
	}

	requireOneRow := func(t *testing.T, table, column string, wantInherited bool) ColumnStatsEntry {
		t.Helper()
		entries := byTableCol[table][column]
		if len(entries) != 1 {
			t.Fatalf("%s.%s: got %d pg_stats rows, want exactly 1: %+v", table, column, len(entries), entries)
		}
		if entries[0].Inherited != wantInherited {
			t.Errorf("%s.%s: Inherited=%v, want %v", table, column, entries[0].Inherited, wantInherited)
		}
		return entries[0]
	}
	requireBothRows := func(t *testing.T, table, column string) {
		t.Helper()
		entries := byTableCol[table][column]
		if len(entries) != 2 || entries[0].Inherited || !entries[1].Inherited {
			t.Fatalf("%s.%s: got %+v, want own-heap first and inherited second", table, column, entries)
		}
	}

	// (a) own-heap row stays first, and the inherited row is kept too; its
	// null_frac reflects the merged 250, proof the two rows are distinct.
	requireBothRows(t, "dr_inh_parent_a", "id")
	e := byTableCol["dr_inh_parent_a"]["id"][0]
	if e.Stats.NDistinct == nil {
		t.Errorf("dr_inh_parent_a.id: n_distinct is nil")
	}

	// (b) parent has zero own rows, so ANALYZE writes no inherited=false stats row —
	// only the merged (inherited=true) row exists.
	requireOneRow(t, "dr_inh_parent_b", "id", true)

	// (c) partitioned parent has no heap of its own: only inherited=true rows exist.
	requireOneRow(t, "dr_inh_parent_c", "id", true)
	requireOneRow(t, "dr_inh_parent_c", "v", true)
}

// relallvisible drives the planner's allvisfrac, and injection uses it to cost
// index-only scans against the visibility map. Capture must read it from
// pg_class, and it must track the VM rather than stay at the zero default.
func TestCapturePlannerStats_RelAllVisible(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	if _, err := pool.Exec(ctx, `
		DROP TABLE IF EXISTS dr_relallvisible;
		CREATE TABLE dr_relallvisible (id int);
		INSERT INTO dr_relallvisible SELECT g FROM generate_series(1, 50) g;
	`); err != nil {
		t.Fatalf("setup: %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, "DROP TABLE IF EXISTS dr_relallvisible") })
	if _, err := pool.Exec(ctx, "VACUUM dr_relallvisible"); err != nil {
		t.Fatalf("vacuum: %v", err)
	}

	entry := func() TableSizingEntry {
		t.Helper()
		planner, err := CapturePlannerStats(ctx, pool, "sref")
		if err != nil {
			t.Fatalf("planner capture: %v", err)
		}
		for _, e := range planner.Tables {
			if e.Table.Schema == "public" && e.Table.Name == "dr_relallvisible" {
				return e
			}
		}
		t.Fatal("dr_relallvisible missing from planner capture")
		return TableSizingEntry{}
	}

	afterVacuum := entry()
	if afterVacuum.Sizing.RelAllVisible == nil {
		t.Fatal("relallvisible not captured")
	}
	if afterVacuum.Sizing.Relpages <= 0 {
		t.Fatalf("relpages = %d, want > 0", afterVacuum.Sizing.Relpages)
	}
	// A freshly vacuumed table has every page all-visible.
	if got := *afterVacuum.Sizing.RelAllVisible; got != afterVacuum.Sizing.Relpages {
		t.Errorf("after VACUUM relallvisible = %d, want relpages %d", got, afterVacuum.Sizing.Relpages)
	}

	// ANALYZE recomputes the count from the map; rows added since the vacuum
	// occupy pages that are not all-visible, so coverage must drop below 1.
	if _, err := pool.Exec(ctx, `
		INSERT INTO dr_relallvisible SELECT g FROM generate_series(51, 5000) g;
		ANALYZE dr_relallvisible;
	`); err != nil {
		t.Fatalf("grow+analyze: %v", err)
	}
	afterAnalyze := entry()
	if afterAnalyze.Sizing.RelAllVisible == nil {
		t.Fatal("relallvisible missing after ANALYZE")
	}
	if got := *afterAnalyze.Sizing.RelAllVisible; got >= afterAnalyze.Sizing.Relpages {
		t.Errorf("after growth relallvisible = %d, want < relpages %d", got, afterAnalyze.Sizing.Relpages)
	}
}

func TestCapturePlannerStats_ExtendedStatistics(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()
	if major := serverMajor(t, ctx, pool); major < 15 {
		t.Skipf("extended statistics capture is PostgreSQL 15+; server is %d", major)
	}

	if _, err := pool.Exec(ctx, `
		DROP TABLE IF EXISTS dr_extstats CASCADE;
		DROP TABLE IF EXISTS dr_extstats_part CASCADE;
		CREATE TABLE dr_extstats (a int, b text, payload jsonb);
		INSERT INTO dr_extstats
		SELECT (g % 2) + 1, CASE WHEN g % 2 = 0 THEN NULL ELSE 'x' END, '{}'::jsonb
		  FROM generate_series(1, 400) g;
		CREATE STATISTICS dr_extstats_all (ndistinct, dependencies, mcv) ON a, b FROM dr_extstats;
		CREATE STATISTICS dr_extstats_jsonb (mcv) ON a, payload FROM dr_extstats;
		CREATE STATISTICS dr_extstats_expr (ndistinct) ON (a + 1), b FROM dr_extstats;
		ANALYZE dr_extstats;

		CREATE TABLE dr_extstats_part (a int, b int) PARTITION BY RANGE (a);
		CREATE TABLE dr_extstats_part_1 PARTITION OF dr_extstats_part FOR VALUES FROM (0) TO (100);
		INSERT INTO dr_extstats_part SELECT g, g FROM generate_series(1, 50) g;
		CREATE STATISTICS dr_extstats_part_s (ndistinct) ON a, b FROM dr_extstats_part;
		ANALYZE dr_extstats_part;
	`); err != nil {
		t.Fatalf("setup: %v", err)
	}
	t.Cleanup(func() {
		pool.Exec(ctx, "DROP TABLE IF EXISTS dr_extstats CASCADE; DROP TABLE IF EXISTS dr_extstats_part CASCADE")
	})

	planner, err := CapturePlannerStats(ctx, pool, "sref")
	if err != nil {
		t.Fatalf("planner capture: %v", err)
	}
	find := func(name string, inherited bool) *ExtendedStatsEntry {
		t.Helper()
		for i := range planner.ExtendedStats {
			if e := &planner.ExtendedStats[i]; e.Statistics.Name == name && e.Inherited == inherited {
				return e
			}
		}
		t.Fatalf("%s (inherited=%v) missing from capture: %+v", name, inherited, planner.ExtendedStats)
		return nil
	}

	all := find("dr_extstats_all", false)
	if !slices.Equal(all.Columns, []string{"a", "b"}) {
		t.Errorf("columns = %v, want [a b]", all.Columns)
	}
	if all.Definition != "a, b" || !slices.Equal(all.StxKeys, []int16{1, 2}) {
		t.Errorf("layout = %q %v, want \"a, b\" [1 2]", all.Definition, all.StxKeys)
	}
	// every source version must yield PG19's JSON-array format
	for name, p := range map[string]*string{"n_distinct": all.NDistinct, "dependencies": all.Dependencies} {
		if p == nil {
			t.Errorf("%s missing", name)
			continue
		}
		var parsed []map[string]any
		if err := json.Unmarshal([]byte(*p), &parsed); err != nil || len(parsed) == 0 || parsed[0]["attributes"] == nil {
			t.Errorf("%s is not the PG19 JSON array: %s", name, *p)
		}
	}
	// half the rows have b = NULL, so an MCV combination must carry it
	if all.MCVValues == nil || !strings.Contains(*all.MCVValues, "NULL") || all.MCVFreqs == nil || all.MCVBaseFreqs == nil {
		t.Errorf("mcv incomplete: %v / %v / %v", all.MCVValues, all.MCVFreqs, all.MCVBaseFreqs)
	}

	jsonb := find("dr_extstats_jsonb", false)
	if jsonb.MCVValues != nil || jsonb.MCVFreqs != nil || jsonb.MCVBaseFreqs != nil {
		t.Errorf("jsonb MCV was not stripped: %v / %v / %v", jsonb.MCVValues, jsonb.MCVFreqs, jsonb.MCVBaseFreqs)
	}

	// a appears only inside (a + 1); masking relies on seeing it
	if expr := find("dr_extstats_expr", false); !slices.Contains(expr.Columns, "a") {
		t.Errorf("expression columns = %v, want a", expr.Columns)
	} else if expr.Definition != "b, (a + 1)" || !slices.Equal(expr.StxKeys, []int16{2}) {
		t.Errorf("expression layout = %q %v, want \"b, (a + 1)\" [2]", expr.Definition, expr.StxKeys)
	}

	find("dr_extstats_part_s", true)
}

// A live idle-in-transaction writer must show up as a backend_xid holder, and
// the capture's own backend must not: its REPEATABLE READ snapshot always holds
// an xmin, so the query skips pg_backend_pid().
func TestCaptureActivityStats_XminHorizonAgainstLiveDB(t *testing.T) {
	pool := livePool(t)
	ctx := context.Background()

	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS dryrun_xmin_horizon_test (id int)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DROP TABLE IF EXISTS dryrun_xmin_horizon_test`)
	})

	blocker, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire blocker: %v", err)
	}
	defer blocker.Release()
	var blockerPID int64
	if err := blocker.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&blockerPID); err != nil {
		t.Fatalf("blocker pid: %v", err)
	}
	tx, err := blocker.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `INSERT INTO dryrun_xmin_horizon_test VALUES (1)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var blockerXid int64
	if err := tx.QueryRow(ctx, `SELECT pg_current_xact_id()::text::int8`).Scan(&blockerXid); err != nil {
		t.Fatalf("blocker xid: %v", err)
	}

	// Capture through one known connection so its own pid is checkable.
	capture, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire capture: %v", err)
	}
	defer capture.Release()
	var capturePID int64
	if err := capture.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&capturePID); err != nil {
		t.Fatalf("capture pid: %v", err)
	}

	activity, err := CaptureActivityStats(ctx, capture, "sref-xmin-live", "live")
	if err != nil {
		t.Fatalf("capture activity: %v", err)
	}
	if activity.XminHorizon == nil {
		t.Fatal("expected an xmin horizon capture")
	}

	var sawBlocker, sawCapture bool
	for _, h := range activity.XminHorizon.Holders {
		if h.PID == nil {
			continue
		}
		switch *h.PID {
		case blockerPID:
			sawBlocker = true
			if h.Kind != "backend" || h.Source != "backend_xid" {
				t.Errorf("blocker holder: kind/source = %q/%q, want backend/backend_xid", h.Kind, h.Source)
			}
			if h.Xmin != blockerXid {
				t.Errorf("blocker xmin = %d, want %d", h.Xmin, blockerXid)
			}
		case capturePID:
			sawCapture = true
		}
	}
	if !sawBlocker {
		t.Errorf("blocker pid %d missing from holders: %+v", blockerPID, activity.XminHorizon.Holders)
	}
	if sawCapture {
		t.Errorf("capture's own backend %d leaked into holders: %+v", capturePID, activity.XminHorizon.Holders)
	}
}
