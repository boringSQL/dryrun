package facts

import (
	"encoding/json"
	"fmt"

	"github.com/boringsql/qshape"

	"github.com/boringsql/dryrun/internal/schema"
)

// qshape v0.4.2 writes version 1. Version 2 only exists in unreleased qshape
// sources, and regresql accepts both; writing 1 keeps this file identical to
// what the paired `qshape capture` produces.
const workloadSchemaVersion = "1"

type workloadDoc struct {
	SchemaVersion string           `json:"schema_version"`
	Clusters      []qshape.Cluster `json:"clusters"`
}

// renderWorkload turns a stored query capture into qshape's file. It refuses
// captures whose counters cannot support a share-of-blocks ranking: a reset
// inside the fetch, an old row-selection rule, nested rows, or a member with a
// missing counter. Cap and dealloc do not invalidate the captured rows, so they
// become notes on the facts instead.
func renderWorkload(q *schema.QueryStatsSnapshot) (data []byte, omitted []string, err error) {
	if q == nil {
		return nil, nil, nil
	}
	if q.CaptureRuleVersion != schema.CaptureRuleVersion {
		return nil, nil, fmt.Errorf("export facts: workload capture used row-selection rule %d, not %d; capture again",
			q.CaptureRuleVersion, schema.CaptureRuleVersion)
	}
	if !q.ToplevelOnly {
		return nil, nil, fmt.Errorf("export facts: workload is not filtered to top-level statements; " +
			"nested pg_stat_statements rows would double count, capture again")
	}
	// One zero and one set is a reset that landed inside the fetch, which is
	// exactly the straddle.
	if a, b := q.InfoBefore, q.InfoAfter; a != nil && b != nil && !a.StatsReset.Equal(b.StatsReset) {
		return nil, nil, fmt.Errorf("export facts: pg_stat_statements was reset during the workload capture; capture again")
	}

	doc := workloadDoc{
		SchemaVersion: workloadSchemaVersion,
		Clusters:      make([]qshape.Cluster, 0, len(q.Queries)),
	}
	unplannable := 0
	for _, e := range q.Queries {
		if len(e.Members) == 0 {
			return nil, nil, fmt.Errorf("export facts: workload shape %s has no members; capture again", shapeName(e))
		}
		canonical := e.Canonical
		if e.Fingerprint == "" {
			// qshape stores the raw SQL here when it cannot parse the statement.
			// It may carry literals, and it is not plannable, so do not export it.
			canonical = ""
			unplannable++
		} else if canonical == "" {
			return nil, nil, fmt.Errorf("export facts: workload shape %s has no canonical SQL", shapeName(e))
		}
		cluster := qshape.Cluster{
			Fingerprint:     e.Fingerprint,
			Canonical:       canonical,
			TotalCalls:      e.Calls,
			TotalExecTimeMs: e.TotalExecTimeMs,
			Rows:            e.Rows,
			Members:         make([]qshape.Query, len(e.Members)),
		}
		for i, m := range e.Members {
			if !hasBlockCounters(m) {
				return nil, nil, fmt.Errorf("export facts: workload shape %s member %d is missing a block counter; capture again",
					shapeName(e), m.QueryID)
			}
			cluster.Members[i] = qshape.Query{
				QueryID:           m.QueryID,
				Calls:             m.Calls,
				TotalExecTimeMs:   m.TotalExecTimeMs,
				Rows:              m.Rows,
				TempBlksRead:      m.TempBlksRead,
				TempBlksWritten:   m.TempBlksWritten,
				SharedBlksHit:     m.SharedBlksHit,
				SharedBlksRead:    m.SharedBlksRead,
				SharedBlksDirtied: m.SharedBlksDirtied,
				SharedBlksWritten: m.SharedBlksWritten,
			}
		}
		doc.Clusters = append(doc.Clusters, cluster)
	}

	if unplannable > 0 {
		omitted = append(omitted, fmt.Sprintf("workload: %d unplannable shape(s) exported without canonical SQL", unplannable))
	}
	if capped, unknown, limit := rowCap(q); capped {
		if unknown {
			omitted = append(omitted, "workload: row cap may have been reached; shares cover only the captured rows")
		} else {
			omitted = append(omitted, fmt.Sprintf("workload: row cap %d reached; shares cover only the captured rows", limit))
		}
	}
	info := q.InfoAfter
	if info == nil {
		info = q.InfoBefore
	}
	if info != nil && info.Dealloc > 0 {
		omitted = append(omitted, fmt.Sprintf("workload: pg_stat_statements deallocated %d statement(s); some shapes may be missing", info.Dealloc))
	} else if info == nil {
		omitted = append(omitted, "workload: pg_stat_statements_info unavailable; an earlier reset could not be ruled out")
	}

	data, err = json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, nil, fmt.Errorf("export facts: workload: %w", err)
	}
	return append(data, '\n'), omitted, nil
}

func shapeName(e schema.QueryStatsEntry) string {
	if e.Fingerprint != "" {
		return e.Fingerprint
	}
	return "with an empty fingerprint"
}

// hasBlockCounters rejects a member that cannot support a share-of-blocks
// ranking; the capture sets all six or none.
func hasBlockCounters(m schema.QueryStatsMember) bool {
	return m.SharedBlksHit != nil && m.SharedBlksRead != nil && m.SharedBlksDirtied != nil &&
		m.SharedBlksWritten != nil && m.TempBlksRead != nil && m.TempBlksWritten != nil
}

// rowCap mirrors the capture's cap check: RawRows predates the field, so a
// capture with shapes and no count is unknown and must read as possibly capped.
func rowCap(q *schema.QueryStatsSnapshot) (capped, unknown bool, limit int) {
	limit = q.RowCap
	if limit == 0 {
		limit = 500
	}
	if q.RawRows == 0 && len(q.Queries) > 0 {
		return true, true, limit
	}
	return q.RawRows >= limit, false, limit
}
