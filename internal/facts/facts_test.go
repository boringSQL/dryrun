package facts

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	sd "github.com/boringsql/stuntdb/facts"

	"github.com/boringsql/dryrun/internal/schema"
)

func ptr[T any](v T) *T { return &v }

func testPlanner() *schema.PlannerStatsSnapshot {
	visible := int64(90)
	return &schema.PlannerStatsSnapshot{
		SchemaRefHash: "source-schema",
		PgVersion:     "PostgreSQL 18.1",
		Timestamp:     time.Date(2026, 11, 22, 9, 0, 0, 0, time.UTC),
		Tables: []schema.TableSizingEntry{
			{
				Table: schema.QualifiedName{Schema: "public", Name: "orders"},
				Sizing: schema.TableSizing{
					Reltuples: 2_000_000, Relpages: 25_000, RelAllVisible: &visible,
					TableSize: 204_800_000, TotalRelationSize: 240_000_000, IndexesSize: 20_000_000,
				},
			},
		},
		Indexes: []schema.IndexSizingEntry{
			{
				Table:  schema.QualifiedName{Schema: "public", Name: "orders"},
				Index:  "orders_email_idx",
				Sizing: schema.IndexSizing{Relpages: 1_000, Reltuples: 2_000_000, Size: 8_192_000},
			},
			{
				Table:  schema.QualifiedName{Schema: "public", Name: "orders"},
				Index:  "orders_lower_idx",
				Sizing: schema.IndexSizing{Relpages: 500, Reltuples: 2_000_000, Size: 4_096_000},
			},
		},
		Columns: []schema.ColumnStatsEntry{
			{
				Table:  schema.QualifiedName{Schema: "public", Name: "orders"},
				Column: "id",
				Stats: schema.ColumnStats{
					NullFrac: ptr(0.0), AvgWidth: ptr(8), NDistinct: ptr(-1.0),
					HistogramBounds: ptr("{1,2,3}"), Correlation: ptr(1.0),
				},
			},
			{
				Table:  schema.QualifiedName{Schema: "public", Name: "orders"},
				Column: "email",
				Stats: schema.ColumnStats{
					NullFrac: ptr(0.0), AvgWidth: ptr(22), NDistinct: ptr(-1.0),
					// nil MCV/histogram: this column is masked, as datamask would leave it.
				},
			},
			{
				// pg_stats also answers for indexes; this row must never leak.
				Table:  schema.QualifiedName{Schema: "public", Name: "orders_email_idx"},
				Column: "email",
				Stats: schema.ColumnStats{
					NullFrac: ptr(0.0), AvgWidth: ptr(22), NDistinct: ptr(-1.0),
					MostCommonVals: ptr("{secret@example.com}"), MostCommonFreqs: ptr("{1}"),
				},
			},
			{
				Table:  schema.QualifiedName{Schema: "public", Name: "orders_lower_idx"},
				Column: "lower",
				Stats: schema.ColumnStats{
					NullFrac: ptr(0.0), AvgWidth: ptr(4), NDistinct: ptr(-1.0),
					MostCommonVals: ptr("{secret@example.com}"),
				},
			},
		},
		GUCs: []schema.GucSetting{
			{Name: "work_mem", Setting: "4096"},
			{Name: "random_page_cost", Setting: "1.1"},
			{Name: "shared_buffers", Setting: "16384"},
		},
	}
}

func TestRenderStats_OnlyRealTableColumnsCarryAttributes(t *testing.T) {
	got, relations, columns, omitted := renderStats(testPlanner(), 180001)
	if relations != 3 {
		t.Errorf("relations = %d, want 3 (the table and both indexes)", relations)
	}
	if columns != 2 {
		t.Errorf("columns = %d, want 2 (orders.id and orders.email)", columns)
	}
	if n := strings.Count(string(got), "pg_restore_attribute_stats("); n != 2 {
		t.Errorf("attribute statements = %d, want 2", n)
	}
	if strings.Contains(string(got), "secret@example.com") {
		t.Errorf("a value from an index or masked column escaped:\n%s", got)
	}
	if !strings.Contains(string(got), "'relname', 'orders_lower_idx'") {
		t.Error("expression-index relation statistics were not exported")
	}
	if !strings.HasPrefix(string(got), "-- dryrun facts statistics; source schema sha256:source-schema\n") {
		t.Errorf("header = %q", strings.SplitN(string(got), "\n", 2)[0])
	}
	if len(omitted) != 1 || !strings.Contains(omitted[0], "2 attribute rows") {
		t.Errorf("omitted = %v, want the two index attribute rows counted", omitted)
	}
}

// stuntdb splits stats.sql into statements itself: each block must open with a
// restore call and close with a line holding only ");".
func TestRenderStats_StatementShape(t *testing.T) {
	got, _, _, _ := renderStats(testPlanner(), 180001)
	stmts := splitStatements(t, got)
	if len(stmts) != 5 {
		t.Errorf("statements = %d, want 5 (3 relations, 2 attributes)", len(stmts))
	}
	for _, stmt := range stmts {
		if !strings.HasPrefix(stmt, "SELECT * FROM pg_catalog.pg_restore_relation_stats(") &&
			!strings.HasPrefix(stmt, "SELECT * FROM pg_catalog.pg_restore_attribute_stats(") {
			t.Errorf("statement does not open with a restore call:\n%s", stmt)
		}
	}
}

// splitStatements mirrors stuntdb's reader: an optional header comment, then
// blocks separated by a line holding only ");".
func splitStatements(t *testing.T, data []byte) []string {
	t.Helper()
	body := string(data)
	if strings.HasPrefix(body, "--") {
		_, body, _ = strings.Cut(body, "\n")
	}
	if !strings.HasSuffix(body, "\n);\n") {
		t.Fatal("stats.sql ends inside a statement")
	}
	return strings.Split(strings.TrimSuffix(body, "\n);\n"), "\n);\n")
}

func TestRenderStats_KeepsBothInheritanceRowsOwnFirst(t *testing.T) {
	planner := testPlanner()
	planner.Columns = append(planner.Columns,
		schema.ColumnStatsEntry{
			Table:     schema.QualifiedName{Schema: "public", Name: "orders"},
			Column:    "email",
			Inherited: true,
			Stats:     schema.ColumnStats{NullFrac: ptr(0.5), AvgWidth: ptr(22)},
		},
	)
	got, _, columns, _ := renderStats(planner, 180001)
	if columns != 3 {
		t.Errorf("columns = %d, want 3 (id and both email rows)", columns)
	}
	body := string(got)
	own := strings.Index(body, "'attname', 'email',\n    'inherited', false")
	inherited := strings.Index(body, "'attname', 'email',\n    'inherited', true")
	if own < 0 || inherited < 0 || own > inherited {
		t.Errorf("own-heap row must come before the inherited one:\n%s", body)
	}
}

func TestRenderStats_QuotesTextValues(t *testing.T) {
	planner := testPlanner()
	planner.Columns[1].Stats.MostCommonVals = ptr(`{it's}`)
	planner.Columns[1].Stats.MostCommonFreqs = ptr(`{1}`)
	got, _, _, _ := renderStats(planner, 180001)
	if !strings.Contains(string(got), `'most_common_vals', '{it''s}'::text`) {
		t.Errorf("single quote not doubled:\n%s", got)
	}
}

func TestRenderSettings_FiltersTheAllowlist(t *testing.T) {
	data, count, err := renderSettings(testPlanner().GUCs)
	if err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Errorf("count = %d, want 2", count)
	}
	body := string(data)
	if !strings.Contains(body, `"work_mem": "4096"`) || !strings.Contains(body, `"random_page_cost": "1.1"`) {
		t.Errorf("settings = %s", body)
	}
	if strings.Contains(body, "shared_buffers") {
		t.Errorf("shared_buffers leaked into settings: %s", body)
	}
}

func TestWrite_HashIgnoresTheCaptureTime(t *testing.T) {
	base := t.TempDir()
	first := filepath.Join(base, "first.facts")
	second := filepath.Join(base, "second.facts")

	plannerA := testPlanner()
	if _, err := Write(first, Input{Planner: plannerA, Producer: "dryrun test"}); err != nil {
		t.Fatal(err)
	}
	plannerB := testPlanner()
	plannerB.Timestamp = plannerB.Timestamp.Add(24 * time.Hour)
	if _, err := Write(second, Input{Planner: plannerB, Producer: "dryrun test"}); err != nil {
		t.Fatal(err)
	}
	a, err := sd.Open(first)
	if err != nil {
		t.Fatal(err)
	}
	b, err := sd.Open(second)
	if err != nil {
		t.Fatal(err)
	}
	if a.Meta.Hash != b.Meta.Hash {
		t.Errorf("facts hash moved with the capture time: %s vs %s", a.Meta.Hash, b.Meta.Hash)
	}
	if a.Meta.Server != "18.1" || a.Meta.Major != 18 {
		t.Errorf("server = %s, major = %d", a.Meta.Server, a.Meta.Major)
	}
}

func TestWrite_CarriesTheSourceServerVersion(t *testing.T) {
	planner := testPlanner()
	planner.PgVersion = "PostgreSQL 17.2"
	dir := filepath.Join(t.TempDir(), "old.facts")
	if _, err := Write(dir, Input{Planner: planner, Producer: "dryrun test"}); err != nil {
		t.Fatal(err)
	}
	got, err := sd.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.Meta.Server != "17.2" || got.Meta.Major != 17 {
		t.Errorf("server = %s, major = %d", got.Meta.Server, got.Meta.Major)
	}
	if !strings.Contains(string(got.Stats), "'version', 170002::integer") {
		t.Errorf("stats carry the wrong version:\n%s", got.Stats)
	}
}

func TestWrite_MarksPartlyMaskedFacts(t *testing.T) {
	planner := testPlanner()
	planner.Masking = &schema.MaskingInfo{Applied: true, ColumnsMasked: 1, JSONBStripped: true}
	dir := filepath.Join(t.TempDir(), "masked.facts")
	sum, err := Write(dir, Input{Planner: planner, Producer: "dryrun test"})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Masked != "partly" {
		t.Errorf("masked = %q", sum.Masked)
	}
	joined := strings.Join(sum.Omitted, "\n")
	if !strings.Contains(joined, "jsonb most-common values") {
		t.Errorf("omitted = %v", sum.Omitted)
	}
}

func TestWrite_RequiresAPlannerServerVersion(t *testing.T) {
	planner := testPlanner()
	planner.PgVersion = ""
	_, err := Write(filepath.Join(t.TempDir(), "facts"), Input{Planner: planner, Producer: "dryrun test"})
	if err == nil || !strings.Contains(err.Error(), "server version") {
		t.Errorf("error = %v", err)
	}
}
