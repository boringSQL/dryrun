package snaplog

import (
	"fmt"
	"time"

	"github.com/boringsql/dryrun/internal/history"
)

// NodeWarnings turns the node-inventory anomalies into the same sentences the
// CLI prints on stderr and MCP returns beside the inventory.
func NodeWarnings(nodes []history.NodeSummary, now time.Time) []string {
	var warnings []string
	for _, n := range nodes {
		if n.RoleFlipped {
			warnings = append(warnings, fmt.Sprintf(
				"%s: captured under more than one role. A promotion, or two nodes sharing a label.", n.Label))
		}
		if n.Role == history.NodeRoleUnknown {
			warnings = append(warnings, fmt.Sprintf(
				"%s: no role recorded; the role guard cannot check this label.", n.Label))
		}
		if n.Oscillating && !n.Pool {
			warnings = append(warnings, fmt.Sprintf(
				"%s: alternating between %d servers; their counters interleave under one label and deltas will be wrong. "+
					"If it names a pool, set pool = true on its [[node]].", n.Label, n.Members))
		}
		if n.Members > 1 && !n.Oscillating {
			warnings = append(warnings, fmt.Sprintf(
				"%s: %d different servers seen, one after another (a restart or a replacement).", n.Label, n.Members))
		}
		if n.Regressions > 0 {
			warnings = append(warnings, fmt.Sprintf(
				"%s: cumulative counters went backwards in %d capture(s)%s with no restart or stats reset recorded; "+
					"deltas across them are wrong -- two servers may share this label.", n.Label, n.Regressions, regressionSpan(n)))
		}
		if n.OrphanRows > 0 {
			warnings = append(warnings, fmt.Sprintf(
				"%s: %d row(s) bound to no schema snapshot.", n.Label, n.OrphanRows))
		}
		if n.CorruptRows > 0 {
			warnings = append(warnings, fmt.Sprintf(
				"%s: unreadable capture timestamp; last capture unknown.", n.Label))
		}
		if IsStale(n, now) {
			warnings = append(warnings, fmt.Sprintf(
				"%s: nothing captured in %d days.", n.Label, int(now.Sub(n.LastCapture).Hours()/24)))
		}
	}
	return warnings
}

func IsStale(n history.NodeSummary, now time.Time) bool {
	return !n.LastCapture.IsZero() && now.Sub(n.LastCapture) > nodeStaleAfter
}

// " (2026-07-27 .. 2026-07-31)", or a single date when the falls are on one day.
func regressionSpan(n history.NodeSummary) string {
	if n.RegressionFirst == nil || n.RegressionLast == nil {
		return ""
	}
	first := n.RegressionFirst.Format("2006-01-02")
	last := n.RegressionLast.Format("2006-01-02")
	if first == last {
		return " (" + first + ")"
	}
	return " (" + first + " .. " + last + ")"
}
