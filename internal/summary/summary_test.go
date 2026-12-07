package summary

import (
	"testing"
	"time"
	"unicode/utf8"

	"github.com/boringsql/dryrun/pkg/snapshot"
)

func ptrInt(v int64) *int64       { return &v }
func ptrFloat(v float64) *float64 { return &v }
func ptrBool(v bool) *bool        { return &v }

func TestSchema(t *testing.T) {
	if got := Schema(nil, &snapshot.SchemaSnapshot{}); got == nil || !got.Initial {
		t.Fatalf("nil parent = %+v, want initial", got)
	}

	parent := &snapshot.SchemaSnapshot{
		ContentHash: "a",
		Tables: []snapshot.Table{{
			Schema:  "public",
			Name:    "users",
			Columns: []snapshot.Column{{Name: "id", Ordinal: 1, TypeName: "int8"}},
		}},
	}
	cur := &snapshot.SchemaSnapshot{
		ContentHash: "b",
		Tables: []snapshot.Table{
			{
				Schema: "public",
				Name:   "users",
				Columns: []snapshot.Column{
					{Name: "id", Ordinal: 1, TypeName: "int8"},
					{Name: "email", Ordinal: 2, TypeName: "text"},
				},
				Indexes: []snapshot.Index{{Name: "users_email_idx", Columns: []string{"email"}}},
			},
			{Schema: "public", Name: "orders"},
		},
	}
	got := Schema(parent, cur)
	if got == nil || got.Added != 3 || got.FromHash != "a" {
		t.Fatalf("schema summary = %+v", got)
	}
	// two changes on users must not crowd out orders
	if len(got.Objects) != 2 || (got.Objects[0]+"|"+got.Objects[1] != "public.orders|public.users" &&
		got.Objects[0]+"|"+got.Objects[1] != "public.users|public.orders") {
		t.Errorf("objects = %v, want users and orders", got.Objects)
	}
}

func TestPlanner(t *testing.T) {
	if got := Planner(nil, &snapshot.PlannerStatsSnapshot{}); got == nil || !got.NoBaseline {
		t.Fatalf("nil baseline = %+v", got)
	}

	col := func(table, column string, nd, nf *float64) snapshot.ColumnStatsEntry {
		return snapshot.ColumnStatsEntry{
			Table:  snapshot.QualifiedName{Schema: "public", Name: table},
			Column: column,
			Stats:  snapshot.ColumnStats{NDistinct: nd, NullFrac: nf},
		}
	}
	prev := &snapshot.PlannerStatsSnapshot{
		ContentHash: "p1",
		Columns: []snapshot.ColumnStatsEntry{
			col("users", "email", ptrFloat(100), ptrFloat(0)),
			col("users", "id", ptrFloat(10), nil),
		},
		GUCs: []snapshot.GucSetting{{Name: "work_mem", Setting: "4MB"}},
	}
	cur := &snapshot.PlannerStatsSnapshot{
		ContentHash: "p2",
		Columns: []snapshot.ColumnStatsEntry{
			col("users", "email", ptrFloat(150), ptrFloat(0.5)), // +50% and 0→0.5
			col("users", "id", ptrFloat(12), nil),               // exactly 20%
		},
		GUCs: []snapshot.GucSetting{
			{Name: "work_mem", Setting: "8MB"},
			{Name: "application_name", Setting: ""}, // empty is a real setting
		},
	}
	got := Planner(prev, cur)
	if got == nil || got.FromHash != "p1" || got.NoBaseline {
		t.Fatalf("planner summary = %+v", got)
	}
	// the zero-baseline null_frac (nil pct = +Inf) must beat the 50% n_distinct
	if len(got.Drift) != 2 || got.Drift[0].Metric != "null_frac" || got.Drift[0].Pct != nil {
		t.Fatalf("drift = %+v, want the appeared metric first", got.Drift)
	}
	if got.Drift[1].Pct == nil || *got.Drift[1].Pct != 20 {
		t.Errorf("drift[1] = %+v, want the 20%% column at the boundary", got.Drift[1])
	}
	wantGUCs := []snapshot.GUCChange{
		{Name: "application_name", From: "", To: ""},
		{Name: "work_mem", From: "4MB", To: "8MB"},
	}
	if len(got.GUCs) != 2 || got.GUCs[0] != wantGUCs[0] || got.GUCs[1] != wantGUCs[1] {
		t.Errorf("gucs = %+v, want %+v", got.GUCs, wantGUCs)
	}

	// a pre-GUC baseline must not report every current setting as changed
	got = Planner(&snapshot.PlannerStatsSnapshot{ContentHash: "old"}, cur)
	if len(got.GUCs) != 0 || got.GUCMore != 0 {
		t.Errorf("empty baseline gucs = %+v", got.GUCs)
	}
}

func TestActivity(t *testing.T) {
	table := func(name string, live, dead int64) snapshot.TableActivityEntry {
		return snapshot.TableActivityEntry{
			Table:    snapshot.QualifiedName{Schema: "public", Name: name},
			Activity: snapshot.TableActivity{NLiveTup: live, NDeadTup: dead},
		}
	}
	cur := &snapshot.ActivityStatsSnapshot{
		Tables: []snapshot.TableActivityEntry{
			table("dead", 1000, 1000), // 50%
			table("fine", 1800, 200),  // 10%
			table("small", 10, 10),    // below the floor
		},
		ReplicationPeersReadOK: ptrBool(true),
		ReplicationPeers: []snapshot.ReplicationPeerActivity{
			{ReplayLagBytes: ptrInt(2 << 20)},
			{ReplayLagBytes: ptrInt(1 << 20)},
			{ReplayLagBytes: nil}, // unknown must not win
		},
		ReplicationSlotsReadOK: ptrBool(false),
		ReplicationSlots: []snapshot.ReplicationSlotActivity{
			{SlotName: "b", Active: false},
			{SlotName: "a", Active: false},
			{SlotName: "ok", Active: true},
		},
		XminHorizon: &snapshot.XminHorizon{Holders: []snapshot.XminHolder{
			{Age: 10}, {Age: 2_000_000},
		}},
	}
	got := Activity(cur)
	if got.DeadCount != 1 || len(got.DeadTables) != 1 || got.DeadTables[0].Table != "public.dead" {
		t.Errorf("dead = %d %+v", got.DeadCount, got.DeadTables)
	}
	if got.ReplicaLagBytes == nil || *got.ReplicaLagBytes != 2<<20 {
		t.Errorf("lag = %v", got.ReplicaLagBytes)
	}
	if got.InactiveCount != 2 || len(got.InactiveSlots) != 2 || got.InactiveSlots[0] != "a" {
		t.Errorf("slots = %d %+v", got.InactiveCount, got.InactiveSlots)
	}
	if got.XminAge == nil || *got.XminAge != 2_000_000 || !got.XminRead {
		t.Errorf("xmin = %v read=%v", got.XminAge, got.XminRead)
	}
	if got.PeersReadOK == nil || !*got.PeersReadOK || got.SlotsReadOK == nil || *got.SlotsReadOK {
		t.Errorf("provenance = peers %v slots %v", got.PeersReadOK, got.SlotsReadOK)
	}

	// an unread horizon is unknown, not healthy; a failed peer read never reports lag
	unknown := Activity(&snapshot.ActivityStatsSnapshot{
		ReplicationPeersReadOK: ptrBool(false),
		ReplicationPeers:       []snapshot.ReplicationPeerActivity{{ReplayLagBytes: ptrInt(9)}},
	})
	if unknown.XminRead || unknown.XminAge != nil || unknown.ReplicaLagBytes != nil {
		t.Errorf("unknown gauges = %+v", unknown)
	}
}

func TestQuery(t *testing.T) {
	if got := Query(nil, &snapshot.QueryStatsSnapshot{}); got == nil || !got.NoBaseline {
		t.Fatalf("nil baseline = %+v", got)
	}

	base := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	node := snapshot.NodeIdentity{Source: "primary", Timestamp: base}
	cur := node
	cur.Timestamp = base.Add(time.Hour)
	entry := func(fp, canonical string, calls int64, ms float64) snapshot.QueryStatsEntry {
		return snapshot.QueryStatsEntry{
			Fingerprint: fp, Canonical: canonical, Calls: calls, TotalExecTimeMs: ms,
			// members are the only subtractable unit; a shape without them is unknowable
			Members: []snapshot.QueryStatsMember{{QueryID: 1, Calls: calls, TotalExecTimeMs: ms}},
		}
	}
	// uncapped: RawRows below RowCap, or every absent shape would read as evicted
	qs := func(n snapshot.NodeIdentity, entries ...snapshot.QueryStatsEntry) *snapshot.QueryStatsSnapshot {
		return &snapshot.QueryStatsSnapshot{Node: n, RawRows: len(entries) + 1, RowCap: 500, Queries: entries}
	}

	prev := qs(node, entry("grew", "select 1", 10, 100), entry("gone", "select 2", 5, 50))
	next := qs(cur, entry("grew", "select 1", 20, 300), entry("new", "select 3", 1, 500))
	got := Query(prev, next)
	if got == nil || got.New != 1 || got.Gone != 1 || got.Grew != 1 {
		t.Fatalf("query summary = %+v", got)
	}
	if got.TimeDeltaMs != 700 || got.Window != time.Hour {
		t.Errorf("window/total = %v/%v", got.Window, got.TimeDeltaMs)
	}
	if len(got.Top) != 2 || got.Top[0].Fingerprint != "new" {
		t.Errorf("top = %+v, want the new shape first", got.Top)
	}

	// canonical is cut, never mid-rune
	long := ""
	for len([]rune(long)) < 100 {
		long += "é"
	}
	cut := Query(qs(node, entry("q", "", 0, 0)), qs(cur, entry("q", long, 1, 10)))
	if len(cut.Top) != 1 || utf8.RuneCountInString(cut.Top[0].Canonical) != 80 {
		t.Errorf("canonical = %+v", cut.Top)
	}

	// a reset entry never ranks as a top mover
	got = Query(qs(node, entry("q", "select", 10, 100)), qs(cur, entry("q", "select", 5, 900)))
	if got == nil || !got.Reset || got.ResetEntries != 1 || len(got.Top) != 0 {
		t.Errorf("reset summary = %+v", got)
	}

	// different nodes are refused, not subtracted
	other := cur
	other.Source = "replica"
	got = Query(prev, qs(other, next.Queries...))
	if got == nil || got.Incomparable == "" {
		t.Errorf("different nodes = %+v", got)
	}
}
