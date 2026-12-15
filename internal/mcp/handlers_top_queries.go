package mcp

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/boringsql/dryrun/internal/schema"
)

// canonicalTruncateLen caps the SQL text embedded per entry.
const canonicalTruncateLen = 300

func topLevelExecTime(e schema.QueryStatsEntry) float64 {
	if e.NestedExecTimeMs <= 0 {
		return e.TotalExecTimeMs
	}
	if e.NestedExecTimeMs >= e.TotalExecTimeMs {
		return 0
	}
	return e.TotalExecTimeMs - e.NestedExecTimeMs
}

// snapshot-to-store only; MCP has no live pg_stat_statements connection.
func (s *Server) handleListTopQueries(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	hist, key := s.historyKey()
	if hist == nil && s.reopenHistory() {
		hist, key = s.historyKey()
	}
	if hist == nil || key.ProjectID == "" {
		return errResult(s.noHistoryMsg(
			"No snapshot history found for this project. `list_top_queries` reads captured `pg_stat_statements` data from local history.",
			"run `dryrun init --db \"$DATABASE_URL\"` (captures schema, stats, and query stats when `pg_stat_statements` is enabled on the database), or `dryrun snapshot capture` if already initialized.",
		)), nil
	}
	if note := s.historyNote(); note != nil {
		return errResult(*note), nil
	}

	snaps, err := hist.LatestQueryStats(ctx, key)
	if err != nil {
		return errResult(fmt.Sprintf("load query stats: %v", err)), nil
	}
	if len(snaps) == 0 {
		const why = "no capture carries query stats, so nothing has been observed about what this database runs"
		return structuredTextResult(
			listTopQueriesResult{
				Queries: []queryStatsEntry{},
				Unknown: true,
				Reason:  why,
				Meta:    s.newMeta("", nil),
			},
			s.wrapText("No query stats captured yet.", "capture with `dryrun snapshot capture --streams query` (or `dryrun init`, which captures it best-effort)")), nil
	}

	nodeFilter := getArg(req, "node")
	if nodeFilter != "" {
		var matched []schema.QueryStatsSnapshot
		var have []string
		for _, snap := range snaps {
			have = append(have, snap.Node.Source)
			if snap.Node.Source == nodeFilter {
				matched = append(matched, snap)
			}
		}
		if len(matched) == 0 {
			return errResult(fmt.Sprintf("no query stats for node %q (have: %s)", nodeFilter, strings.Join(have, ", "))), nil
		}
		snaps = matched
	}

	// Caveats are best-effort: a failure here must not fail the tool.
	previous, err := hist.PreviousQueryStats(ctx, key)
	if err != nil {
		slog.Debug("previous query stats unavailable; comparability caveats skipped", "error", err)
		previous = nil
	}
	pools := map[string]bool{}
	for _, snap := range snaps {
		// unfingerprinted newest capture keeps the plain previous, so skip the rotation claim
		if snap.Node.PostmasterStartTime == nil {
			continue
		}
		pool, err := hist.IsPool(ctx, key, snap.Node.Source, snap.Node.Timestamp)
		if err != nil {
			slog.Debug("pool check unavailable; rotation caveat skipped", "node", snap.Node.Source, "error", err)
			continue
		}
		pools[snap.Node.Source] = pool
	}
	hint := joinCaveats(queryStatsCaveats(snaps, previous, pools))

	minCalls := int64(getFloatArg(req, "min_calls", 2))

	var entries []queryStatsEntry
	observed := 0
	nodeExecTime := map[string]float64{}
	for _, snap := range snaps {
		observed += len(snap.Queries)
		capturedAt := snap.Node.Timestamp.Format(time.RFC3339)
		for _, q := range snap.Queries {
			if q.Calls < minCalls {
				continue
			}
			canonical := q.Canonical
			truncated := false
			if len(canonical) >= canonicalTruncateLen {
				canonical = canonical[:canonicalTruncateLen]
				truncated = true
			}
			var rowsPerCall float64
			// Newer captures no longer carry mean_exec_time; derive it.
			var meanExecMs float64
			if q.Calls > 0 {
				rowsPerCall = float64(q.Rows) / float64(q.Calls)
				meanExecMs = q.TotalExecTimeMs / float64(q.Calls)
			}
			var dynamicTagKeys []dynamicTagKey
			if len(q.DynamicTagKeys) > 0 {
				dynamicTagKeys = make([]dynamicTagKey, len(q.DynamicTagKeys))
				for i, d := range q.DynamicTagKeys {
					dynamicTagKeys[i] = dynamicTagKey{Key: d.Key, ValueCardinalitySeen: d.ValueCardinalitySeen}
				}
			}
			entries = append(entries, queryStatsEntry{
				Node:               snap.Node.Source,
				CapturedAt:         capturedAt,
				CaptureRuleVersion: snap.CaptureRuleVersion,
				SchemaRefHash:      snap.SchemaRefHash,
				Fingerprint:        q.Fingerprint,
				Canonical:          canonical,
				CanonicalTruncated: truncated,
				Calls:              q.Calls,
				TotalExecTimeMs:    q.TotalExecTimeMs,
				MeanExecTimeMs:     meanExecMs,
				Rows:               q.Rows,
				RowsPerCall:        rowsPerCall,
				NestedExecTimeMs:   q.NestedExecTimeMs,
				TopLevelExecTimeMs: topLevelExecTime(q),
				Owners:             q.Owners,
				RegresqlMeta:       q.RegresqlMeta,
				DynamicTagKeys:     dynamicTagKeys,
			})
			nodeExecTime[snap.Node.Source] += topLevelExecTime(q)
		}
	}

	// so a shared cross-node total would misrepresent each node's own share.
	for i := range entries {
		if total := nodeExecTime[entries[i].Node]; total > 0 {
			entries[i].PctOfTotalExecTime = entries[i].TopLevelExecTimeMs / total * 100
		}
	}

	switch getArg(req, "sort") {
	case "calls":
		sort.SliceStable(entries, func(i, j int) bool { return entries[i].Calls > entries[j].Calls })
	case "mean_time":
		sort.SliceStable(entries, func(i, j int) bool { return entries[i].MeanExecTimeMs > entries[j].MeanExecTimeMs })
	default:
		sort.SliceStable(entries, func(i, j int) bool { return entries[i].TotalExecTimeMs > entries[j].TotalExecTimeMs })
	}

	total := len(entries)
	if total == 0 {
		body := fmt.Sprintf("No queries with >= %d calls.", minCalls)
		if observed == 0 {
			body = "The newest capture per node holds no statements."
		}
		return structuredTextResult(
			listTopQueriesResult{Queries: []queryStatsEntry{}, Meta: s.newMeta(hint, nil)},
			s.wrapText(body, hint)), nil
	}
	offset := offsetArg(req)
	limit := limitArg(req)
	if offset >= total {
		return structuredTextResult(
			listTopQueriesResult{Queries: []queryStatsEntry{}, Count: total, Offset: offset, Meta: s.newMeta(hint, nil)},
			s.wrapText(fmt.Sprintf("%d querie(s) total. Offset %d is beyond the end.", total, offset), hint)), nil
	}
	end := pageEnd(offset, limit, total)
	page := entries[offset:end]

	lines := make([]string, len(page))
	for i, e := range page {
		lines[i] = fmt.Sprintf("[%s] %d calls, %.1fms total, %.1fms mean: %s",
			e.Node, e.Calls, e.TotalExecTimeMs, e.MeanExecTimeMs, e.Canonical)
	}
	var body string
	if offset == 0 && end == total {
		body = fmt.Sprintf("%d querie(s):\n%s", total, strings.Join(lines, "\n"))
	} else {
		body = fmt.Sprintf("Showing %d-%d of %d querie(s):\n%s", offset+1, end, total, strings.Join(lines, "\n"))
	}
	var next []NextCall
	if end < total {
		hint = joinHints(hint, fmt.Sprintf("Showing %d of %d; the next page is in _meta.next (offset=%d).", end-offset, total, end))
		next = []NextCall{{Tool: "list_top_queries", Args: nextTopQueriesPage(req, limit, end)}}
	}
	return structuredTextResult(
		listTopQueriesResult{Queries: page, Count: total, Offset: offset, Meta: s.newMeta(hint, next)},
		s.wrapText(body, hint)), nil
}

// the same selection, advanced; only what the caller set is repeated
func nextTopQueriesPage(req mcp.CallToolRequest, limit, offset int) map[string]any {
	a := map[string]any{"limit": limit, "offset": offset}
	for _, k := range []string{"node", "sort"} {
		if v := getArg(req, k); v != "" {
			a[k] = v
		}
	}
	if v, ok := req.GetArguments()["min_calls"]; ok {
		a["min_calls"] = v
	}
	return a
}
