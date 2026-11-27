// Package facts exports one dryrun statistics capture as a stuntdb facts
// directory. It renders offline: no database is opened here.
package facts

import (
	"fmt"
	"time"

	sd "github.com/boringsql/stuntdb/facts"

	"github.com/boringsql/dryrun/internal/dryrun"
	"github.com/boringsql/dryrun/internal/schema"
)

type (
	Input struct {
		Planner  *schema.PlannerStatsSnapshot
		Workload *schema.QueryStatsSnapshot
		Producer string
	}

	Summary struct {
		sd.Meta
		Relations int
		Columns   int
		Settings  int
		Shapes    int
		Node      string
	}
)

// Write renders one capture and hands it to stuntdb's writer, which owns the
// format validation, hash and atomic rename. Nothing is left behind on error.
func Write(dir string, in Input) (*Summary, error) {
	server, major, serverVersion, err := parseServerVersion(in.Planner.PgVersion)
	if err != nil {
		return nil, err
	}

	stats, relations, columns, statsOmitted := renderStats(in.Planner, serverVersion)
	settings, settingsCount, err := renderSettings(in.Planner.GUCs)
	if err != nil {
		return nil, err
	}
	workload, workloadNotes, err := renderWorkload(in.Workload)
	if err != nil {
		return nil, err
	}

	masked := "no"
	if in.Planner.Masking != nil && in.Planner.Masking.Applied {
		masked = "partly"
	}

	omitted := []string{
		"schema: not exported; pass schema.sql to stuntdb or regresql",
		"array, range and materialized-view statistics: not captured by dryrun",
	}
	omitted = append(omitted, statsOmitted...)
	if n := len(in.Planner.ExtendedStats); n > 0 {
		omitted = append(omitted, fmt.Sprintf("extended statistics: %d objects, not exported by dryrun", n))
	}
	if in.Planner.Masking != nil && in.Planner.Masking.JSONBStripped {
		omitted = append(omitted, "jsonb most-common values: stripped at capture")
	}
	omitted = append(omitted, workloadNotes...)

	captured := in.Planner.Timestamp.UTC().Truncate(time.Second)
	if captured.IsZero() {
		return nil, fmt.Errorf("export facts: statistics capture has no timestamp")
	}

	out := &sd.Facts{
		Meta: sd.Meta{
			Server:   server,
			Major:    major,
			Captured: captured,
			Masked:   masked,
			Producer: in.Producer,
			Omitted:  omitted,
		},
		Stats:    stats,
		Settings: settings,
		Workload: workload,
	}
	if err := sd.Write(dir, out); err != nil {
		return nil, err
	}

	summary := &Summary{
		Meta:      out.Meta,
		Relations: relations,
		Columns:   columns,
		Settings:  settingsCount,
	}
	if in.Workload != nil {
		summary.Shapes = len(in.Workload.Queries)
		summary.Node = in.Workload.Node.Source
	}
	return summary, nil
}

func parseServerVersion(banner string) (server string, major, serverVersion int, err error) {
	v, err := dryrun.ParsePgVersion(banner)
	if err != nil {
		return "", 0, 0, fmt.Errorf("export facts: server version %q: %w", banner, err)
	}
	if v.Major == 0 {
		return "", 0, 0, fmt.Errorf("export facts: server version %q names no major", banner)
	}
	return fmt.Sprintf("%d.%d", v.Major, v.Minor), v.Major, v.Major*10000 + v.Minor, nil
}
