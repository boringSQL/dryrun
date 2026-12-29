package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/internal/snaplog"
)

const maxSnapshotLogBytes = 64 << 10

type (
	snapshotNode struct {
		Label           string   `json:"label"`
		Role            string   `json:"role"`
		PgVersion       string   `json:"pg_version,omitempty"`
		Streams         []string `json:"streams"`
		LastCapture     string   `json:"last_capture"`
		ActivityRows    int      `json:"activity_rows"`
		QueryRows       int      `json:"query_rows"`
		OrphanRows      int      `json:"orphan_rows,omitempty"`
		RoleFlipped     bool     `json:"role_flipped,omitempty"`
		CorruptRows     int      `json:"corrupt_rows,omitempty"`
		Members         int      `json:"members"`
		Oscillating     bool     `json:"oscillating,omitempty"`
		Pool            bool     `json:"pool,omitempty"`
		Fingerprinted   int      `json:"fingerprinted_rows"`
		Regressions     int      `json:"regressions,omitempty"`
		RegressionFirst string   `json:"regression_first,omitempty"`
		RegressionLast  string   `json:"regression_last,omitempty"`
		Stale           bool     `json:"stale"`
	}

	snapshotNodesResult struct {
		Nodes    []snapshotNode `json:"nodes"`
		Count    int            `json:"count"`
		Warnings []string       `json:"warnings,omitempty"`
	}

	snapshotLogResult struct {
		Versions      []snaplog.Version `json:"versions"`
		Orphans       []snaplog.Capture `json:"orphans,omitempty"`
		Older         int               `json:"older,omitempty"`
		TruncatedBy   string            `json:"truncated_by,omitempty"`
		LimitApplied  int               `json:"limit_applied,omitempty"`
	}
)

func snapshotNodeFrom(n history.NodeSummary, stale bool) snapshotNode {
	role := n.Role
	if role == history.NodeRoleUnknown {
		role = "unknown"
	}
	streams := n.Streams
	if streams == nil {
		streams = []string{}
	}
	return snapshotNode{
		Label:           n.Label,
		Role:            role,
		PgVersion:       n.PgVersion,
		Streams:         streams,
		LastCapture:     stamp(n.LastCapture),
		ActivityRows:    n.ActivityRows,
		QueryRows:       n.QueryRows,
		OrphanRows:      n.OrphanRows,
		RoleFlipped:     n.RoleFlipped,
		CorruptRows:     n.CorruptRows,
		Members:         n.Members,
		Oscillating:     n.Oscillating,
		Pool:            n.Pool,
		Fingerprinted:   n.Fingerprinted,
		Regressions:     n.Regressions,
		RegressionFirst: stampPtr(n.RegressionFirst),
		RegressionLast:  stampPtr(n.RegressionLast),
		Stale:           stale,
	}
}

func (s *Server) handleSnapshotNodes(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	hist, key := s.historyKey()
	if hist == nil && s.reopenHistory() {
		hist, key = s.historyKey()
	}
	if hist == nil || key.ProjectID == "" {
		return errResult(s.noHistoryMsg(
			"No snapshot history found for this project. `snapshot_nodes` lists nodes seen in local history.",
			"run `dryrun init --db \"$DATABASE_URL\"` for the first capture, or `dryrun snapshot capture` if already initialized.",
		)), nil
	}
	if note := s.historyNote(); note != nil {
		return errResult(*note), nil
	}

	raw, err := hist.ListNodes(ctx, key)
	if err != nil {
		return errResult(fmt.Sprintf("load nodes: %v", err)), nil
	}
	now := time.Now()
	nodes := make([]snapshotNode, len(raw))
	for i, n := range raw {
		nodes[i] = snapshotNodeFrom(n, snaplog.IsStale(n, now))
	}
	warnings := snaplog.NodeWarnings(raw, now)
	res := snapshotNodesResult{
		Nodes:    nodes,
		Count:    len(nodes),
		Warnings: warnings,
	}
	hint := "rows are activity/query; schema and planner captures are not node-scoped. members is distinct servers seen in the recent fingerprint window: fingerprinted_rows=0 leaves it unknown, one sighting is a provisional 1, not proof of one machine. stale marks no capture in 7 days."
	if len(warnings) > 0 {
		hint += " warnings carry the same anomalies the CLI prints beside the node table."
	}
	return s.metaJSONResult(res, "", hint, nil), nil
}

func (s *Server) handleSnapshotLog(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	hist, key := s.historyKey()
	if hist == nil && s.reopenHistory() {
		hist, key = s.historyKey()
	}
	if hist == nil || key.ProjectID == "" {
		return errResult(s.noHistoryMsg(
			"No snapshot history found for this project. `snapshot_log` lists schema versions and the captures taken under each.",
			"run `dryrun init --db \"$DATABASE_URL\"` for the first capture, or `dryrun snapshot capture` if already initialized.",
		)), nil
	}
	if note := s.historyNote(); note != nil {
		return errResult(*note), nil
	}

	kind := getArg(req, "kind")
	if kind != "" {
		tag, err := history.ParseKindTag(kind)
		if err != nil {
			return errResult(err.Error()), nil
		}
		kind = tag.String()
	}
	f := snaplog.Filter{
		Kind:      kind,
		Node:      getArg(req, "node"),
		Table:     getArg(req, "table"),
		Offset:    int(min(max(getFloatArg(req, "offset", 0), 0), math.MaxInt32)),
		NoPersist: true,
	}
	if since := getArg(req, "since"); since != "" {
		from, err := parseSince(since)
		if err != nil {
			return errResult(err.Error()), nil
		}
		f.Since = &from
	}

	requestedLimit := limitArgOr(req, snaplog.DefaultLogLimit)
	limit := requestedLimit
	byteCapped := false
	var res snapshotLogResult
	for {
		f.Limit = limit
		lg, err := snaplog.BuildLog(ctx, hist, key, f, nil)
		if err != nil {
			return errResult(fmt.Sprintf("load log: %v", err)), nil
		}
		versions := lg.Versions
		if versions == nil {
			versions = []snaplog.Version{}
		}
		res = snapshotLogResult{Versions: versions, Orphans: lg.Orphans, Older: lg.Older}
		payload, err := json.MarshalIndent(res, "", "  ")
		if err != nil {
			return errResult(fmt.Sprintf("serialization error: %v", err)), nil
		}
		if len(payload) <= maxSnapshotLogBytes {
			break
		}
		if len(versions) <= 1 {
			if len(versions) == 1 && versions[0].Delta != nil {
				versions[0].Delta = nil
				versions[0].DeltaOmitted = true
				res.Versions = versions
				byteCapped = true
				if payload, err = json.MarshalIndent(res, "", "  "); err == nil && len(payload) <= maxSnapshotLogBytes {
					break
				}
			}
			return errResult(fmt.Sprintf("snapshot_log result exceeds %d KB even for one version; narrow with table= or since=, or use snapshot_diff between refs.", maxSnapshotLogBytes>>10)), nil
		}
		next := len(versions) * maxSnapshotLogBytes / len(payload)
		if next >= len(versions) {
			next = len(versions) - 1
		}
		if next < 1 {
			next = 1
		}
		limit = next
		byteCapped = true
	}

	shown := len(res.Versions)
	if byteCapped {
		res.TruncatedBy = "bytes"
		res.LimitApplied = shown
	} else if res.Older > 0 {
		res.TruncatedBy = "limit"
		res.LimitApplied = shown
	}

	hint := "versions are newest first; ref_name (latest~N) or content hash is what snapshot_diff from/to accepts. captures cluster rows within 2 minutes, and summaries are computed on demand without writing history. older counts matching versions beyond this page (limit=0 returns all). delta_omitted marks a version whose delta was too large to include; use snapshot_diff for it."
	var next []NextCall
	if (res.Older > 0 || byteCapped) && shown > 0 {
		nextOffset := f.Offset + shown
		next = []NextCall{{Tool: "snapshot_log", Args: nextSnapshotLogPage(req, requestedLimit, nextOffset)}}
		hint += fmt.Sprintf(" Next page: offset=%d.", nextOffset)
		if byteCapped {
			hint += fmt.Sprintf(" Output was cut to fit %d KB (limit_applied=%d).", maxSnapshotLogBytes>>10, shown)
		}
	}
	return s.metaJSONResult(res, "", hint, next), nil
}

func nextSnapshotLogPage(req mcp.CallToolRequest, limit, offset int) map[string]any {
	args := map[string]any{"limit": limit, "offset": offset}
	for _, k := range []string{"since", "kind", "node", "table"} {
		if v := getArg(req, k); v != "" {
			args[k] = v
		}
	}
	return args
}

// parseSince accepts a relative duration (7d, 2w, 24h) or an absolute date.
func parseSince(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, fmt.Errorf("empty since")
	}
	if d, err := parseRelative(s); err == nil {
		return time.Now().UTC().Add(-d), nil
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02 15:04:05", "2006-01-02"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid since %q: want duration (7d, 2w, 24h) or date (2006-01-02)", s)
}

// parseRelative extends time.ParseDuration with day/week suffixes it lacks.
func parseRelative(s string) (time.Duration, error) {
	var d time.Duration
	if n := len(s); n >= 2 {
		switch unit := s[n-1]; unit {
		case 'd', 'w':
			val, err := strconv.ParseFloat(s[:n-1], 64)
			if err != nil {
				return 0, err
			}
			hours := val * 24
			if unit == 'w' {
				hours *= 7
			}
			d = time.Duration(hours * float64(time.Hour))
		}
	}
	if d == 0 {
		var err error
		if d, err = time.ParseDuration(s); err != nil {
			return 0, err
		}
	}
	if d < 0 {
		return 0, fmt.Errorf("negative duration: %s", s)
	}
	return d, nil
}
