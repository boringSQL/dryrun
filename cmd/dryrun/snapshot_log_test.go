package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/pkg/diff"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

var logT0 = time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)

func schemaRow(hash string, at time.Duration) history.SnapshotSummary {
	return history.SnapshotSummary{Kind: history.SchemaKind(), ContentHash: hash, Timestamp: logT0.Add(at)}
}

func statsRow(kind history.SnapshotKind, schemaRef string, at time.Duration) history.SnapshotSummary {
	return history.SnapshotSummary{Kind: kind, SchemaRefHash: schemaRef, NodeLabel: kind.NodeLabel, Timestamp: logT0.Add(at)}
}

// Stats must land under the schema version that was live when they were taken.
// The hash alone cannot say that once a schema is reverted (A -> B -> A stores
// A twice), and a pruned twin must not pull its old stats under a later version.
func TestAssignVersions(t *testing.T) {
	// newest first, as ListSchema returns them
	schemas := []history.SnapshotSummary{
		schemaRow("A", 48*time.Hour), // A again after the revert
		schemaRow("B", 24*time.Hour),
		schemaRow("A", 0),
	}
	primary := history.ActivityKind("primary")

	cases := []struct {
		name string
		row  history.SnapshotSummary
		want int // index into schemas, -1 for orphan
	}{
		{"before the revert belongs to the first A", statsRow(primary, "A", time.Hour), 2},
		{"after the revert belongs to the second A", statsRow(primary, "A", 49*time.Hour), 0},
		{"B in between", statsRow(primary, "B", 25*time.Hour), 1},
		{"same second as its schema", statsRow(primary, "B", 24*time.Hour), 1},
		{"a few seconds before its schema is clock skew", statsRow(primary, "A", -30*time.Second), 2},
		{"unknown schema is an orphan", statsRow(primary, "gone", time.Hour), -1},
		{"empty schema_ref is an orphan", statsRow(primary, "", time.Hour), -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			per, orphans := assignVersions(schemas, []history.SnapshotSummary{tc.row})
			got := -1
			for i, rows := range per {
				if len(rows) > 0 {
					got = i
				}
			}
			if got != tc.want || (tc.want == -1) != (len(orphans) == 1) {
				t.Fatalf("assigned to %d (orphans %d), want %d", got, len(orphans), tc.want)
			}
		})
	}

	// prune deleted the first A because the second survives: its stats are
	// hours older than any A left, and must not show up under the later A
	t.Run("stats of a pruned twin are orphans", func(t *testing.T) {
		pruned := schemas[:2]
		per, orphans := assignVersions(pruned, []history.SnapshotSummary{statsRow(primary, "A", time.Hour)})
		if len(per[0]) != 0 || len(orphans) != 1 {
			t.Fatalf("pruned-twin stats landed under %v, orphans %d", per, len(orphans))
		}
	})
}

// capture --all walks the fleet node by node, so one run spreads over minutes;
// hourly captures of a stable schema must still stay apart.
func TestClusterCaptures(t *testing.T) {
	planner := history.PlannerKind()
	q := func(node string, at time.Duration) history.SnapshotSummary {
		return statsRow(history.QueryKind(node), "A", at)
	}
	rows := []history.SnapshotSummary{
		statsRow(planner, "A", 0),
		q("primary", 0),
		q("replica-1", 81*time.Second),
		q("replica-2", 160*time.Second), // chained to replica-1, not to the start
		statsRow(planner, "A", time.Hour),
		q("primary", time.Hour),
	}
	caps := clusterCaptures(rows, nil)
	if len(caps) != 2 {
		t.Fatalf("got %d captures, want 2: %+v", len(caps), caps)
	}
	wantNodes := []captureNode{
		{Name: "primary"},
		{Name: "replica-1", Offset: 81 * time.Second},
		{Name: "replica-2", Offset: 160 * time.Second},
	}
	if len(caps[1].Nodes) != len(wantNodes) {
		t.Fatalf("fleet capture nodes = %+v, want %+v", caps[1].Nodes, wantNodes)
	}
	for i, want := range wantNodes {
		if caps[1].Nodes[i] != want {
			t.Errorf("fleet capture node %d = %+v, want %+v", i, caps[1].Nodes[i], want)
		}
	}
	if !caps[0].At.Equal(logT0.Add(time.Hour)) {
		t.Errorf("captures not newest first: %v", caps[0].At)
	}
	var fleet bytes.Buffer
	renderCaptures(&fleet, caps[1:])
	if got := fleet.String(); !strings.Contains(got, "primary, replica-1 +1m21s, replica-2 +2m40s") {
		t.Errorf("fleet capture renders %q, want offsets from the capture start", got)
	}
	var buf bytes.Buffer
	renderCaptures(&buf, clusterCaptures([]history.SnapshotSummary{statsRow(planner, "A", 0)}, nil))
	if !strings.HasSuffix(buf.String(), "  planner\n") {
		t.Errorf("planner-only capture renders %q", buf.String())
	}
}

// Over budget, a busy table folds to a count, overloads merge, and the cut
// never leaves a table header without its changes. The "N more" count must
// add up and the hint must run as printed, naming this version and its parent.
func TestRenderVersionFolds(t *testing.T) {
	pub := "public"
	table := func(name string) diff.ObjectRef {
		return diff.ObjectRef{Kind: "table", Schema: &pub, Name: name}
	}
	col := func(tbl, name string) diff.Change {
		yes := true
		return diff.Change{Type: diff.ColumnAdded, Object: table(tbl), Column: &diff.ColumnChange{Name: name, Nullable: &yes}}
	}
	fn := func(args string) diff.Change {
		return diff.Change{Type: diff.FunctionAdded, Object: diff.ObjectRef{Kind: "function", Schema: &pub, Name: "f(" + args + ")"}}
	}

	var changes []diff.Change
	for i := range 6 {
		changes = append(changes, col("big", fmt.Sprintf("c%d", i)))
	}
	changes = append(changes, fn("int"), fn("text"))
	for i := range 3 {
		changes = append(changes, diff.Change{Type: diff.TableAdded, Object: table(fmt.Sprintf("t%d", i))})
	}
	// two-child table lands across the cut: its header must not dangle
	changes = append(changes, col("small", "a"), col("small", "b"))

	v := schemaVersion{Row: schemaRow("abcdef0123", 0), Ref: 4, Delta: &diff.SchemaDelta{Changes: changes}}
	var buf bytes.Buffer
	renderVersion(&buf, v, logView{})
	out := buf.String()

	for _, want := range []string{
		"schema abcdef0  (latest~4)",
		"13 changes",
		"6 changes\n",         // big folded
		"+ function f() ×2\n", // overloads merged
		"    … 2 more · dryrun snapshot diff latest~5 latest~4\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	if strings.Contains(out, "~ table small") || strings.Contains(out, "public.") {
		t.Errorf("dangling header or spelled-out public schema:\n%s", out)
	}
}

// -p exists to be grepped: every change must come out whole, with overloads
// told apart by signature and nothing folded, cut or clipped.
func TestRenderVersionPatch(t *testing.T) {
	pub := "public"
	tbl := diff.ObjectRef{Kind: "table", Schema: &pub, Name: "big"}
	yes := true
	var changes []diff.Change
	for i := range 8 {
		changes = append(changes, diff.Change{Type: diff.ColumnAdded, Object: tbl, Column: &diff.ColumnChange{Name: fmt.Sprintf("c%d", i), Nullable: &yes}})
	}
	for _, args := range []string{"int", "text"} {
		changes = append(changes, diff.Change{Type: diff.FunctionAdded, Object: diff.ObjectRef{Kind: "function", Schema: &pub, Name: "f(" + args + ")"}})
	}
	longType := "TABLE(" + strings.Repeat("col bigint, ", 15) + "last text)"
	changes = append(changes, diff.Change{Type: diff.ColumnTypeChanged, Object: tbl,
		Column: &diff.ColumnChange{Name: "wide", FromType: "text", ToType: longType}})

	v := schemaVersion{Row: schemaRow("abcdef0123", 0), Ref: 1, Delta: &diff.SchemaDelta{Changes: changes}}
	var buf bytes.Buffer
	renderVersion(&buf, v, logView{Patch: true})
	out := buf.String()

	for _, want := range []string{"c0 added", "c7 added", "+ function f(int)\n", "+ function f(text)\n", longType} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	if strings.Contains(out, "…") || strings.Contains(out, "×") {
		t.Errorf("-p cut, clipped or merged lines:\n%s", out)
	}
}

// The text log defaults to 20 versions, but -p is for grepping the whole history:
// a silent cap there hides older versions, since grep drops the "older" trailer.
func TestLogLimit(t *testing.T) {
	cases := []struct {
		limit      int
		set, patch bool
		want       int
	}{
		{0, false, false, defaultLogLimit},
		{0, false, true, 0},
		{2, true, true, 2},
	}
	for _, tc := range cases {
		if got := logLimit(tc.limit, tc.set, tc.patch); got != tc.want {
			t.Errorf("logLimit(%d, set=%t, patch=%t) = %d, want %d", tc.limit, tc.set, tc.patch, got, tc.want)
		}
	}
}

func TestRenderCaptureSummaries(t *testing.T) {
	sum := func(kind, node, hash string, body func(*snapshot.StreamSummary)) *snapshot.StreamSummary {
		ss := &snapshot.StreamSummary{Kind: kind, Node: node, ContentHash: hash, TakenAt: logT0, Version: snapshot.SummaryVersion}
		body(ss)
		return ss
	}
	query := func(new, gone int, ms float64) func(*snapshot.StreamSummary) {
		return func(ss *snapshot.StreamSummary) {
			ss.Query = &snapshot.QuerySummary{New: new, Gone: gone, TimeDeltaMs: ms}
		}
	}
	cases := []struct {
		name string
		c    capture
		want string
	}{
		{
			"one node, three streams",
			capture{At: logT0, Nodes: []captureNode{{Name: "primary"}}, Summaries: []*snapshot.StreamSummary{
				sum("planner", "", "", func(ss *snapshot.StreamSummary) {
					ss.Planner = &snapshot.PlannerSummary{Drift: []snapshot.DriftRow{{Object: "public.t.c"}}, More: 1}
				}),
				sum("activity", "primary", "", func(ss *snapshot.StreamSummary) {
					ss.Activity = &snapshot.ActivitySummary{DeadCount: 1, PeersReadOK: ptr(true), SlotsReadOK: ptr(true), XminRead: true}
				}),
				sum("query", "primary", "", query(3, 1, 12400)),
			}},
			"query +3 −1 12.4s; activity 1 dead ≥20%\nplanner 2 stats drift (top public.t.c)",
		},
		{
			"two nodes get a label",
			capture{At: logT0, Nodes: []captureNode{{Name: "primary"}, {Name: "replica"}}, Summaries: []*snapshot.StreamSummary{
				sum("planner", "", "", func(ss *snapshot.StreamSummary) { ss.Planner = &snapshot.PlannerSummary{} }),
				sum("query", "primary", "", query(3, 1, 12400)),
				sum("query", "replica", "", query(5, 0, 840)),
			}},
			"primary: query +3 −1 12.4s\nreplica: query +5 840ms",
		},
		{
			"pool members render once, newest wins",
			capture{At: logT0, Nodes: []captureNode{{Name: "primary"}}, Summaries: []*snapshot.StreamSummary{
				sum("query", "primary", "old", query(1, 0, 900)),
				sum("query", "primary", "new", query(4, 0, 800)),
			}},
			"query +4 800ms",
		},
		{
			"unknown gauges are omitted",
			capture{At: logT0, Nodes: []captureNode{{Name: "primary"}}, Summaries: []*snapshot.StreamSummary{
				sum("activity", "primary", "", func(ss *snapshot.StreamSummary) {
					ss.Activity = &snapshot.ActivitySummary{}
				}),
			}},
			"",
		},
		{
			"markers render",
			capture{At: logT0, Nodes: []captureNode{{Name: "primary"}}, Summaries: []*snapshot.StreamSummary{
				sum("query", "primary", "", func(ss *snapshot.StreamSummary) {
					ss.Query = &snapshot.QuerySummary{New: 3, Gone: 1, TimeDeltaMs: 12400,
						Evicted: 2, TruncatedEntries: 1, Truncated: true,
						CaptureRuleChanged: true, OwnBaseline: true, ServerChanged: "srv2"}
				}),
			}},
			"query +3 −1 12.4s (2 evicted, 1 uncounted, capped, rule change, own baseline, server changed)",
		},
		{
			"a non-current version is not interpreted",
			capture{At: logT0, Nodes: []captureNode{{Name: "primary"}}, Summaries: []*snapshot.StreamSummary{
				sum("planner", "", "", func(ss *snapshot.StreamSummary) {
					ss.Version = snapshot.SummaryVersion + 1
					ss.Planner = &snapshot.PlannerSummary{NoBaseline: true}
				}),
			}},
			fmt.Sprintf("~ summary v%d", snapshot.SummaryVersion+1),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			renderCaptures(&buf, []capture{tc.c})
			lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
			var got []string
			for _, l := range lines[1:] {
				got = append(got, strings.TrimPrefix(l, strings.Repeat(" ", len(captureLead))))
			}
			if strings.Join(got, "\n") != tc.want {
				t.Errorf("summary lines = %q, want %q", strings.Join(got, "\n"), tc.want)
			}
		})
	}
}

// The wiring: buildLog attaches the canonical summary and the trailer follows
// the loaded count.
func TestSummaryDur(t *testing.T) {
	cases := []struct {
		ms   float64
		want string
	}{
		{840, "840ms"},
		{12400, "12.4s"},
		{1271753.68, "21m"},
		{3361942.43, "56m"},
		{3959627.27, "1h05m"},
		{4531149.21, "1h15m"},
	}
	for _, tc := range cases {
		if got := summaryDur(tc.ms); got != tc.want {
			t.Errorf("summaryDur(%v) = %q, want %q", tc.ms, got, tc.want)
		}
	}
}

func TestBuildLogSummaryWiring(t *testing.T) {
	ctx := context.Background()
	store := openSQLite(t)
	k := syncKey("acme", "primary")
	putCaptures(t, store, k,
		history.WrapSchema(syncTestSchema("sh-1", "appdb", logT0)),
		history.WrapQueryStats(syncTestQueryStats("sh-1", "q-1", "primary", logT0)))

	var progress bytes.Buffer
	lg, err := buildLog(ctx, store, k, logFilter{}, &progress)
	must(t, err)
	if progress.Len() != 0 {
		t.Errorf("single summary progress = %q, want silent", progress.String())
	}
	var buf bytes.Buffer
	renderLog(&buf, lg, logView{Captures: true})
	if !strings.Contains(buf.String(), "              query no baseline\n") {
		t.Errorf("log has no computed summary line:\n%s", buf.String())
	}
	if strings.Contains(buf.String(), "run dryrun snapshot summarize") {
		t.Error("removed summary hint was printed")
	}
	if got := summaryOf(t, store, k, history.KindQuery, "primary", "q-1"); got == nil {
		t.Error("computed summary was not cached")
	}
}

func TestBuildLogLimitSummarizesVisibleOnly(t *testing.T) {
	ctx := context.Background()
	store := openSQLite(t)
	k := syncKey("acme", "primary")
	putCaptures(t, store, k,
		history.WrapSchema(syncTestSchema("sh-0", "appdb", logT0)),
		history.WrapQueryStats(syncTestQueryStats("sh-0", "q-0", "primary", logT0)),
		history.WrapSchema(syncTestSchema("sh-1", "appdb", logT0.Add(2*time.Hour))),
		history.WrapQueryStats(syncTestQueryStats("sh-1", "q-1", "primary", logT0.Add(2*time.Hour))))

	lg, err := buildLog(ctx, store, k, logFilter{Limit: 1}, io.Discard)
	must(t, err)
	if len(lg.Versions) != 1 || lg.Versions[0].Row.ContentHash != "sh-1" {
		t.Fatalf("versions = %+v, want only sh-1", lg.Versions)
	}
	if summaryOf(t, store, k, history.KindQuery, "primary", "q-0") != nil {
		t.Error("a hidden version's capture was summarized")
	}
	if got := summaryOf(t, store, k, history.KindQuery, "primary", "q-1"); got == nil || got.BaselineHash != "q-0" {
		t.Errorf("q-1 = %+v, want baseline q-0", got)
	}
}

func TestBuildLogOnelineSkipsSummaries(t *testing.T) {
	ctx := context.Background()
	store := openSQLite(t)
	k := syncKey("acme", "primary")
	putCaptures(t, store, k,
		history.WrapSchema(syncTestSchema("sh-1", "appdb", logT0)),
		history.WrapQueryStats(syncTestQueryStats("sh-1", "q-1", "primary", logT0)))

	lg, err := buildLog(ctx, store, k, logFilter{SkipSummaries: true}, io.Discard)
	must(t, err)
	if len(lg.Versions) != 1 {
		t.Fatalf("versions = %d, want 1", len(lg.Versions))
	}
	var buf bytes.Buffer
	renderOneline(&buf, lg)
	if summaryOf(t, store, k, history.KindQuery, "primary", "q-1") != nil {
		t.Error("--oneline persisted a capture summary")
	}
}

func TestRenderContextVersion(t *testing.T) {
	pub := "public"
	v := schemaVersion{
		Row: schemaRow("abcdef0123", 0), Ref: 2, Lived: 72 * time.Hour, Context: true,
		Delta: &diff.SchemaDelta{Changes: []diff.Change{
			{Type: diff.TableAdded, Object: diff.ObjectRef{Kind: "table", Schema: &pub, Name: "t1"}},
		}},
		Captures: []capture{{At: logT0.Add(time.Hour), Nodes: []captureNode{{Name: "primary"}}}},
	}

	var buf bytes.Buffer
	renderVersion(&buf, v, logView{Captures: true})
	out := buf.String()
	if !strings.Contains(out, "introduced before --since") {
		t.Errorf("context version lacks the marker:\n%s", out)
	}
	if strings.Contains(out, "+ table t1") {
		t.Errorf("context version shows pre-window changes:\n%s", out)
	}
	if !strings.Contains(out, "primary") {
		t.Errorf("context version lost its in-window capture:\n%s", out)
	}

	buf.Reset()
	renderVersion(&buf, v, logView{Captures: true, Patch: true})
	if !strings.Contains(buf.String(), "+ table t1") {
		t.Errorf("--patch suppresses context changes:\n%s", buf.String())
	}
}

func TestBuildLogSinceContext(t *testing.T) {
	ctx := context.Background()
	store := openSQLite(t)
	k := syncKey("acme", "primary")
	putCaptures(t, store, k,
		history.WrapSchema(syncTestSchema("sh-0", "appdb", logT0.Add(-48*time.Hour))),
		history.WrapSchema(syncTestSchema("sh-1", "appdb", logT0)),
		history.WrapSchema(syncTestSchema("sh-2", "appdb", logT0.Add(72*time.Hour))),
		history.WrapQueryStats(syncTestQueryStats("sh-1", "q-1", "primary", logT0.Add(80*time.Hour))))

	since := logT0.Add(24 * time.Hour)
	lg, err := buildLog(ctx, store, k, logFilter{Since: &since}, io.Discard)
	must(t, err)
	if len(lg.Versions) != 2 {
		t.Fatalf("versions = %d, want sh-2 plus context sh-1: %+v", len(lg.Versions), lg.Versions)
	}
	if lg.Versions[0].Context {
		t.Error("sh-2 predates --since in the log; it does not")
	}
	if !lg.Versions[1].Context {
		t.Error("sh-1 kept by its in-window capture is not marked context")
	}
}
