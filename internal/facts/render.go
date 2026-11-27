package facts

import (
	"fmt"
	"strconv"
	"strings"

	sd "github.com/boringsql/stuntdb/facts"

	"github.com/boringsql/dryrun/internal/schema"
)

// renderStats writes restore calls for the relations in the capture. Attribute
// statistics are limited to table columns: pg_stats also answers for indexes and
// other relations, and a value there would escape the table/column masking
// policy. Relation statistics cover every table and index, expression indexes
// included, because a plan needs them.
//
// Everything is emitted in capture order: the capture query already sorts
// relations, indexes and columns, with the own-heap pg_stats row before the
// inherited one.
func renderStats(p *schema.PlannerStatsSnapshot, version int) (stats []byte, relations, columns int, omitted []string) {
	tables := make(map[schema.QualifiedName]bool, len(p.Tables))

	var b strings.Builder
	if hash := strings.TrimPrefix(p.SchemaRefHash, "sha256:"); hash != "" {
		fmt.Fprintf(&b, "-- dryrun facts statistics; source schema sha256:%s\n", hash)
	}

	for _, e := range p.Tables {
		tables[e.Table] = true
		writeRelationStats(&b, version, e.Table.Schema, e.Table.Name, e.Sizing.Relpages, e.Sizing.Reltuples, e.Sizing.RelAllVisible)
		relations++
	}
	for _, e := range p.Indexes {
		writeRelationStats(&b, version, e.Table.Schema, e.Index, e.Sizing.Relpages, e.Sizing.Reltuples, nil)
		relations++
	}
	for _, e := range p.Columns {
		if !tables[e.Table] {
			continue
		}
		writeAttributeStats(&b, version, e)
		columns++
	}
	if missing := len(p.Columns) - columns; missing > 0 {
		omitted = append(omitted, fmt.Sprintf("statistics: %d attribute rows for relations other than tables were not exported", missing))
	}
	return []byte(b.String()), relations, columns, omitted
}

func writeRelationStats(b *strings.Builder, version int, tableSchema, name string, relpages int64, reltuples float64, relAllVisible *int64) {
	fmt.Fprintf(b, `SELECT * FROM pg_catalog.pg_restore_relation_stats(
    'version', %d::integer,
    'schemaname', %s,
    'relname', %s,
    'relpages', %d::integer,
    'reltuples', %s::real`, version, quote(tableSchema), quote(name), relpages, realLit(reltuples))
	if relAllVisible != nil {
		fmt.Fprintf(b, ",\n    'relallvisible', %d::integer", *relAllVisible)
	}
	b.WriteString("\n);\n")
}

func writeAttributeStats(b *strings.Builder, version int, e schema.ColumnStatsEntry) {
	fmt.Fprintf(b, `SELECT * FROM pg_catalog.pg_restore_attribute_stats(
    'version', %d::integer,
    'schemaname', %s,
    'relname', %s,
    'attname', %s,
    'inherited', %t`, version, quote(e.Table.Schema), quote(e.Table.Name), quote(e.Column), e.Inherited)
	s := &e.Stats
	if s.NullFrac != nil {
		fmt.Fprintf(b, ",\n    'null_frac', %s::real", realLit(*s.NullFrac))
	}
	if s.AvgWidth != nil {
		fmt.Fprintf(b, ",\n    'avg_width', %d::integer", *s.AvgWidth)
	}
	if s.NDistinct != nil {
		fmt.Fprintf(b, ",\n    'n_distinct', %s::real", realLit(*s.NDistinct))
	}
	// MCV values and frequencies are one slot: emit both or neither.
	if s.MostCommonVals != nil && s.MostCommonFreqs != nil {
		fmt.Fprintf(b, ",\n    'most_common_vals', %s::text", quote(*s.MostCommonVals))
		fmt.Fprintf(b, ",\n    'most_common_freqs', %s::real[]", quote(*s.MostCommonFreqs))
	}
	if s.HistogramBounds != nil {
		fmt.Fprintf(b, ",\n    'histogram_bounds', %s::text", quote(*s.HistogramBounds))
	}
	if s.Correlation != nil {
		fmt.Fprintf(b, ",\n    'correlation', %s::real", realLit(*s.Correlation))
	}
	b.WriteString("\n);\n")
}

func renderSettings(gucs []schema.GucSetting) (data []byte, count int, err error) {
	settings := make(map[string]string, len(gucs))
	for _, g := range gucs {
		if sd.IsPlannerSetting(g.Name) {
			settings[g.Name] = g.Setting
		}
	}
	if len(settings) == 0 {
		return nil, 0, fmt.Errorf("export facts: statistics capture has no planner settings; capture again")
	}
	data, err = sd.MarshalSettings(settings)
	if err != nil {
		return nil, 0, fmt.Errorf("export facts: settings: %w", err)
	}
	return data, len(settings), nil
}

// quote makes a standard-conforming SQL string literal. Facts values are
// text, so a single quote is the only byte that needs escaping.
func quote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func realLit(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}
