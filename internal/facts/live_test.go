package facts

import (
	"context"
	"os"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/boringsql/dryrun/internal/schema"
)

// TestStatsSQL_AppliesAndRecaptures proves the exported file is not just
// well-formed: PG18's restore functions accept it and the values survive a
// capture/perturb/apply/recapture cycle. Gated like the other live tests.
func TestStatsSQL_AppliesAndRecaptures(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live facts apply test")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	// Registered before anything else, and it closes the pool itself:
	// t.Cleanup runs after deferred calls, so a separate defer Close would
	// leave the drop below running against a closed pool.
	t.Cleanup(func() {
		pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS dr_facts_rt CASCADE")
		pool.Close()
	})

	var serverNum int
	if err := pool.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&serverNum); err != nil {
		t.Fatal(err)
	}
	if serverNum/10000 < 18 {
		t.Skip("pg_restore_relation_stats needs PostgreSQL 18+")
	}

	_, err = pool.Exec(ctx, `
		DROP SCHEMA IF EXISTS dr_facts_rt CASCADE;
		CREATE SCHEMA dr_facts_rt;
		CREATE TABLE dr_facts_rt.events (id bigint, email text);
		ALTER TABLE dr_facts_rt.events SET (autovacuum_enabled = false);
		CREATE INDEX events_lower_email_idx ON dr_facts_rt.events (lower(email));
		INSERT INTO dr_facts_rt.events
		     SELECT g, 'user' || g || '@example.com' FROM generate_series(1, 1000) g;
		ANALYZE dr_facts_rt.events;
	`)
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}

	before, err := schema.CapturePlannerStats(ctx, pool, "test")
	if err != nil {
		t.Fatal(err)
	}
	stats, _, _, _ := renderStats(before, serverNum)

	// Move the on-disk statistics away from the captured values.
	if _, err := pool.Exec(ctx, `
		DELETE FROM dr_facts_rt.events WHERE id > 10;
		ANALYZE dr_facts_rt.events;
	`); err != nil {
		t.Fatalf("perturb: %v", err)
	}

	// No parameters, so pgx sends the file over the simple protocol and the
	// server runs the statements in order.
	if _, err := pool.Exec(ctx, string(stats)); err != nil {
		t.Fatalf("apply: %v", err)
	}

	after, err := schema.CapturePlannerStats(ctx, pool, "test")
	if err != nil {
		t.Fatal(err)
	}

	qual := schema.QualifiedName{Schema: "dr_facts_rt", Name: "events"}
	table := func(p *schema.PlannerStatsSnapshot) *schema.TableSizing {
		e := find(p.Tables, func(e *schema.TableSizingEntry) bool { return e.Table == qual })
		if e == nil {
			return nil
		}
		return &e.Sizing
	}
	column := func(p *schema.PlannerStatsSnapshot, name string) *schema.ColumnStats {
		e := find(p.Columns, func(e *schema.ColumnStatsEntry) bool {
			return e.Table == qual && e.Column == name && !e.Inherited
		})
		if e == nil {
			return nil
		}
		return &e.Stats
	}
	index := func(p *schema.PlannerStatsSnapshot) *schema.IndexSizing {
		e := find(p.Indexes, func(e *schema.IndexSizingEntry) bool {
			return e.Table == qual && e.Index == "events_lower_email_idx"
		})
		if e == nil {
			return nil
		}
		return &e.Sizing
	}

	wantTable, gotTable := table(before), table(after)
	if wantTable == nil || gotTable == nil {
		t.Fatalf("table sizing missing: before=%v after=%v", wantTable, gotTable)
	}
	if wantTable.Relpages != gotTable.Relpages || wantTable.Reltuples != gotTable.Reltuples {
		t.Errorf("table sizing = pages %d/%g, want %d/%g",
			gotTable.Relpages, gotTable.Reltuples, wantTable.Relpages, wantTable.Reltuples)
	}

	for _, name := range []string{"id", "email"} {
		want, got := column(before, name), column(after, name)
		if want == nil || got == nil {
			t.Fatalf("%s: stats missing: before=%v after=%v", name, want, got)
		}
		if !reflect.DeepEqual(want, got) {
			t.Errorf("%s stats = %+v, want %+v", name, got, want)
		}
	}

	wantIndex, gotIndex := index(before), index(after)
	if wantIndex == nil || gotIndex == nil || wantIndex.Relpages != gotIndex.Relpages || wantIndex.Reltuples != gotIndex.Reltuples {
		t.Errorf("expression-index sizing = %+v, want %+v", gotIndex, wantIndex)
	}
}

func find[T any](items []T, match func(*T) bool) *T {
	for i := range items {
		if match(&items[i]) {
			return &items[i]
		}
	}
	return nil
}
