package facts

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/boringsql/dryrun/internal/schema"
)

func validWorkload() *schema.QueryStatsSnapshot {
	reset := time.Date(2026, 11, 22, 9, 0, 0, 0, time.UTC)
	return &schema.QueryStatsSnapshot{
		CaptureRuleVersion: schema.CaptureRuleVersion,
		ToplevelOnly:       true,
		RowCap:             500,
		RawRows:            1,
		InfoBefore:         &schema.QueryStatsInfo{StatsReset: reset},
		InfoAfter:          &schema.QueryStatsInfo{StatsReset: reset},
		Node:               schema.NodeIdentity{Source: "primary"},
		Queries: []schema.QueryStatsEntry{
			{
				Fingerprint: "sha1:abc",
				Canonical:   "SELECT * FROM orders WHERE id = $1",
				Calls:       12,
				Rows:        120,
				Members: []schema.QueryStatsMember{
					{
						QueryID: -42, Calls: 12, Rows: 120,
						SharedBlksHit: ptr(int64(100)), SharedBlksRead: ptr(int64(2)),
						SharedBlksDirtied: ptr(int64(0)), SharedBlksWritten: ptr(int64(0)),
						TempBlksRead: ptr(int64(0)), TempBlksWritten: ptr(int64(0)),
					},
				},
			},
		},
	}
}

func decodeWorkload(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("workload.json is not JSON: %v\n%s", err, data)
	}
	return doc
}

func TestRenderWorkload_UsesQshapeFieldNames(t *testing.T) {
	data, omitted, err := renderWorkload(validWorkload())
	if err != nil {
		t.Fatal(err)
	}
	if len(omitted) != 0 {
		t.Errorf("omitted = %v", omitted)
	}
	doc := decodeWorkload(t, data)
	if doc["schema_version"] != "1" {
		t.Errorf("schema_version = %v", doc["schema_version"])
	}
	clusters := doc["clusters"].([]any)
	if len(clusters) != 1 {
		t.Fatalf("clusters = %d", len(clusters))
	}
	c := clusters[0].(map[string]any)
	if c["fingerprint"] != "sha1:abc" || c["canonical"] != "SELECT * FROM orders WHERE id = $1" {
		t.Errorf("cluster = %v", c)
	}
	if c["total_calls"].(float64) != 12 {
		t.Errorf("total_calls = %v", c["total_calls"])
	}
	m := c["members"].([]any)[0].(map[string]any)
	for _, name := range []string{"shared_blks_hit", "shared_blks_read", "shared_blks_dirtied", "shared_blks_written", "temp_blks_read", "temp_blks_written"} {
		if _, ok := m[name]; !ok {
			t.Errorf("member is missing %s: %v", name, m)
		}
	}
	if _, ok := m["raw"]; !ok {
		t.Errorf("member is missing the raw field qshape writes: %v", m)
	} else if m["raw"] != "" {
		t.Errorf("member carries raw SQL: %v", m)
	}
}

func TestRenderWorkload_HidesRawSQLForUnplannableShapes(t *testing.T) {
	q := validWorkload()
	q.Queries[0].Fingerprint = ""
	q.Queries[0].Canonical = "SELECT * FROM orders WHERE email = 'secret@example.com'"
	data, omitted, err := renderWorkload(q)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "secret@example.com") {
		t.Errorf("raw unparseable SQL escaped:\n%s", data)
	}
	doc := decodeWorkload(t, data)
	c := doc["clusters"].([]any)[0].(map[string]any)
	if c["canonical"] != "" {
		t.Errorf("canonical = %q, want empty", c["canonical"])
	}
	if len(omitted) != 1 || !strings.Contains(omitted[0], "unplannable") {
		t.Errorf("omitted = %v", omitted)
	}
}

func TestRenderWorkload_RefusesCapturesThatCannotRankBlocks(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(*schema.QueryStatsSnapshot)
		want   string
	}{
		{"old capture rule", func(q *schema.QueryStatsSnapshot) { q.CaptureRuleVersion-- }, "row-selection rule"},
		{"nested rows", func(q *schema.QueryStatsSnapshot) { q.ToplevelOnly = false }, "top-level"},
		{"reset inside the fetch", func(q *schema.QueryStatsSnapshot) { q.InfoAfter.StatsReset = q.InfoBefore.StatsReset.Add(time.Second) }, "reset"},
		{"first reset inside the fetch", func(q *schema.QueryStatsSnapshot) { q.InfoBefore.StatsReset = time.Time{} }, "reset"},
		{"incomplete counters", func(q *schema.QueryStatsSnapshot) { q.Queries[0].Members[0].SharedBlksRead = nil }, "block counter"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			q := validWorkload()
			tt.mutate(q)
			_, _, err := renderWorkload(q)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestRenderWorkload_NotesWhatTheCaptureCannotCover(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(*schema.QueryStatsSnapshot)
		want   []string
	}{
		{"cap and dealloc", func(q *schema.QueryStatsSnapshot) { q.RawRows = q.RowCap; q.InfoAfter.Dealloc = 3 }, []string{"row cap 500", "deallocated 3"}},
		{"legacy cap reads as five hundred", func(q *schema.QueryStatsSnapshot) { q.RowCap, q.RawRows = 0, 500 }, []string{"row cap 500"}},
		{"missing info view", func(q *schema.QueryStatsSnapshot) { q.InfoBefore, q.InfoAfter = nil, nil }, []string{"pg_stat_statements_info unavailable"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			q := validWorkload()
			tt.mutate(q)
			_, omitted, err := renderWorkload(q)
			if err != nil {
				t.Fatal(err)
			}
			joined := strings.Join(omitted, "\n")
			for _, want := range tt.want {
				if !strings.Contains(joined, want) {
					t.Errorf("omitted = %v, want %q", omitted, want)
				}
			}
		})
	}
}

func TestRenderWorkload_NilIsNoFile(t *testing.T) {
	data, omitted, err := renderWorkload(nil)
	if err != nil || data != nil || len(omitted) != 0 {
		t.Errorf("data=%q omitted=%v err=%v", data, omitted, err)
	}
}
