package main

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

func TestKindMatches(t *testing.T) {
	activity := history.ActivityKind("replica-1")
	query := history.QueryKind("replica-1")
	schemaKind := history.SchemaKind()

	cases := []struct {
		name       string
		kind       history.SnapshotKind
		kindFilter string
		nodeFilter string
		want       bool
	}{
		{"no filters", activity, "", "", true},
		{"kind matches", query, "query", "", true},
		{"kind excludes", activity, "query", "", false},
		{"kind is case-insensitive", query, "QUERY", "", true},
		{"node matches", query, "", "replica-1", true},
		{"node excludes", query, "", "replica-2", false},
		{"both", query, "query", "replica-1", true},
		// schema and planner carry no node, so a node filter excludes them
		{"node filter excludes nodeless kinds", schemaKind, "", "replica-1", false},
		{"schema passes its own kind filter", schemaKind, "schema", "", true},
		// a label may contain the separator the kind string uses
		{"label containing a colon", history.QueryKind("db:5432"), "query", "db:5432", true},
		{"unknown kind matches nothing", query, "bogus", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := kindMatches(tc.kind, tc.kindFilter, tc.nodeFilter); got != tc.want {
				t.Errorf("kindMatches(%s, %q, %q) = %t, want %t",
					tc.kind, tc.kindFilter, tc.nodeFilter, got, tc.want)
			}
		})
	}
}

// `capture --all` writes a whole fleet inside one second, and timestamps are
// second-resolution. Without a tiebreak, --limit returns a different slice on
// each run over identical data.
func TestSortAndLimit(t *testing.T) {
	at := time.Date(2026, 8, 21, 9, 0, 0, 0, time.UTC)
	newer := at.Add(time.Hour)
	mk := func(k history.SnapshotKind, hash string, ts time.Time) history.SnapshotSummary {
		return history.SnapshotSummary{Kind: k, ContentHash: hash, Timestamp: ts}
	}

	t.Run("newest first", func(t *testing.T) {
		got, total := sortAndLimit([]history.SnapshotSummary{
			mk(history.SchemaKind(), "old", at),
			mk(history.SchemaKind(), "new", newer),
		}, 0)
		if total != 2 || got[0].ContentHash != "new" {
			t.Errorf("got %+v total=%d", got, total)
		}
	})

	t.Run("same-second ties are deterministic", func(t *testing.T) {
		in := []history.SnapshotSummary{
			mk(history.QueryKind("b"), "h2", at),
			mk(history.ActivityKind("a"), "h1", at),
			mk(history.QueryKind("a"), "h3", at),
		}
		first, _ := sortAndLimit(append([]history.SnapshotSummary(nil), in...), 0)
		// same input in another order must produce the same output order
		second, _ := sortAndLimit([]history.SnapshotSummary{in[2], in[0], in[1]}, 0)
		for i := range first {
			if first[i].ContentHash != second[i].ContentHash {
				t.Fatalf("order depends on input order: %v vs %v", hashes(first), hashes(second))
			}
		}
	})

	t.Run("limit is applied after sorting and reports the total", func(t *testing.T) {
		got, total := sortAndLimit([]history.SnapshotSummary{
			mk(history.SchemaKind(), "old", at),
			mk(history.SchemaKind(), "new", newer),
		}, 1)
		if total != 2 || len(got) != 1 || got[0].ContentHash != "new" {
			t.Errorf("got %v total=%d, want the newest of 2", hashes(got), total)
		}
	})
}

// `list --json` rows must say which stream they are; without kind, a planner
// row and a schema row are indistinguishable and the node alone cannot tell
// activity from query.
func TestListJSONCarriesKind(t *testing.T) {
	cases := []struct {
		kind history.SnapshotKind
		want string
	}{
		{history.SchemaKind(), `"kind":"schema"`},
		{history.PlannerKind(), `"kind":"planner"`},
		{history.ActivityKind("replica"), `"kind":"activity"`},
		{history.QueryKind("replica"), `"kind":"query"`},
	}
	for _, tc := range cases {
		t.Run(tc.kind.String(), func(t *testing.T) {
			s := history.SnapshotSummary{Kind: tc.kind, NodeLabel: tc.kind.NodeLabel, ContentHash: "h"}
			got := string(marshalJSON([]history.SnapshotSummary{s}, false))
			if !strings.Contains(got, tc.want) {
				t.Errorf("json %s lacks %s", got, tc.want)
			}
			if tc.kind.NodeLabel != "" && !strings.Contains(got, `"node_label":"replica"`) {
				t.Errorf("json %s lost the node label", got)
			}
		})
	}
}

func TestListRowsComputesVisibleOnly(t *testing.T) {
	ctx := context.Background()
	store := openSQLite(t)
	k := syncKey("acme", "primary")
	t1 := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	putCaptures(t, store, k, planners(t1, "pl-1", "pl-2", "pl-3")...)

	rows, err := listRows(ctx, store, k, "", "planner", history.TimeRange{}, 1, io.Discard)
	must(t, err)
	if len(rows) != 1 || rows[0].ContentHash != "pl-3" || rows[0].Summary == nil {
		t.Fatalf("rows = %+v, want summarized pl-3", rows)
	}
	if rows[0].Summary.Planner == nil || rows[0].Summary.Planner.FromHash != "pl-2" {
		t.Errorf("summary = %+v, want pl-2 as baseline", rows[0].Summary)
	}
	if summaryOf(t, store, k, history.KindPlanner, "", "pl-2") != nil {
		t.Error("a hidden row was summarized")
	}
	stored, err := store.ListSummaries(ctx, k, history.TimeRange{})
	must(t, err)
	if len(stored) != 1 {
		t.Errorf("stored %d summaries, want only visible pl-3", len(stored))
	}
}

func hashes(in []history.SnapshotSummary) []string {
	out := make([]string, len(in))
	for i, s := range in {
		out[i] = s.ContentHash
	}
	return out
}

// "nothing captured yet" and "your filter matched nothing" send the user to
// different places.
func TestEmptyListMessage(t *testing.T) {
	if got := emptyListMessage("", "", "", ""); !strings.Contains(got, "No snapshots found") {
		t.Errorf("unfiltered message is %q", got)
	}
	got := emptyListMessage("replica-1", "query", "7d", "time_entry")
	for _, want := range []string{"replica-1", "query", "7d", "time_entry"} {
		if !strings.Contains(got, want) {
			t.Errorf("filtered message %q omits %q", got, want)
		}
	}
}

// A single sighting cannot show rotation -- that needs two rows to compare --
// so it must not render as a confident "1".
func TestMembersCell(t *testing.T) {
	cases := []struct {
		name string
		in   history.NodeSummary
		want string
	}{
		{"no evidence", history.NodeSummary{Fingerprinted: 0}, "unknown"},
		{"one sighting", history.NodeSummary{Fingerprinted: 1, Members: 1}, "1?"},
		{"settled on one", history.NodeSummary{Fingerprinted: 9, Members: 1}, "1"},
		{"two, one after another", history.NodeSummary{Fingerprinted: 9, Members: 2}, "2"},
		{"rotating", history.NodeSummary{Fingerprinted: 9, Members: 2, Oscillating: true}, "2 (osc.)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := membersCell(tc.in); got != tc.want {
				t.Errorf("membersCell(%+v) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// --json keeps the flat row and adds the canonical row's summary.
func TestListRowSummary(t *testing.T) {
	at := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	row := history.SnapshotSummary{Kind: history.QueryKind("primary"), NodeLabel: "primary", ContentHash: "q1", Timestamp: at}
	sums := map[string]*snapshot.StreamSummary{
		rowSummaryKey(row): {Kind: "query", Node: "primary", ContentHash: "q1",
			TakenAt: at, Version: snapshot.SummaryVersion, Query: &snapshot.QuerySummary{New: 1}},
	}
	got := summaryFor(sums, row)
	if got == nil || got.Query == nil || got.Query.New != 1 {
		t.Fatalf("summary = %+v, want the row's summary", got)
	}
	older := row
	older.Timestamp = at.Add(-time.Hour)
	if summaryFor(sums, older) != nil {
		t.Error("an older twin must not take the canonical summary")
	}

	b, err := json.Marshal(listRow{SnapshotSummary: row, Summary: got})
	must(t, err)
	for _, want := range []string{`"summary":{`, `"content_hash":"q1"`, `"kind":"query"`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("row json %s omits %s", b, want)
		}
	}
}
