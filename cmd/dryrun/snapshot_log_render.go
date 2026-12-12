package main

import (
	"cmp"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/boringsql/dryrun/pkg/diff"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

const (
	captureLead     = "    captured  "
	maxChangeLines  = 6
	maxCaptureLines = 3
	foldTableAt     = 5 // child changes before a table collapses to a count
	headerWidth     = 80
	onelineWidth    = 100
	summaryWidth    = 120
)

// streams a capture line can show, most actionable first
var summaryKinds = []string{"query", "activity", "planner"}

type (
	changeLine struct {
		text    string
		changes int // how many diff changes the line stands for
		repeat  int // identical consecutive lines (function overloads)
	}

	logView struct {
		Captures bool // off for --kind schema
		Quiet    bool // hide "no captures" under a --node/--kind filter
		Patch    bool // every change line in full: no budget, fold, hint or clip
		Table    string
	}
)

func renderLog(w io.Writer, lg schemaLog, view logView) {
	for i, v := range lg.Versions {
		if i > 0 {
			fmt.Fprintln(w)
		}
		renderVersion(w, v, view)
	}
	if view.Captures && len(lg.Orphans) > 0 {
		if len(lg.Versions) > 0 {
			fmt.Fprintln(w)
		}
		fmt.Fprintf(w, "captures with an unknown schema (%d)\n", len(lg.Orphans))
		renderCaptures(w, lg.Orphans)
	}
	renderOlder(w, lg.Older)
	renderSummaryTrailer(w, lg)
}

func renderVersion(w io.Writer, v schemaVersion, view logView) {
	left := fmt.Sprintf("schema %s  (%s)", hash7(v.Row.ContentHash), refToken(v.Ref))
	n, right := versionSummary(v)
	if n >= 0 {
		right = fmt.Sprintf("%d %s", n, right)
		if view.Table != "" {
			right += " to " + view.Table
		}
	}
	fmt.Fprintf(w, "%s%s%s\n", left, strings.Repeat(" ", max(2, headerWidth-len(left)-len(right))), right)

	date := "Date:   " + v.Row.Timestamp.UTC().Format("Mon 2006-01-02 15:04:05 UTC")
	if v.Ref > 0 {
		date += " · lived " + fmtLived(v.Lived)
	}
	if v.Context {
		date += " · introduced before --since"
	}
	fmt.Fprintln(w, date)

	switch {
	case v.Context && !view.Patch && view.Table == "":
	case v.DiffErr != nil:
		fmt.Fprintf(w, "    diff unavailable: %v\n", v.DiffErr)
	case v.Delta.IsEmpty() && !v.Oldest:
		fmt.Fprintln(w, "    no schema change")
	case !v.Oldest:
		renderChanges(w, v, view.Patch)
	}

	if !view.Captures || (len(v.Captures) == 0 && view.Quiet) {
		return
	}
	fmt.Fprintln(w)
	if len(v.Captures) == 0 {
		fmt.Fprintln(w, "    no captures")
		return
	}
	renderCaptures(w, v.Captures)
}

func renderChanges(w io.Writer, v schemaVersion, patch bool) {
	if patch {
		lines, _ := changeLines(v.Delta.Changes, false, true)
		for _, l := range lines {
			fmt.Fprintln(w, "    "+l.text)
		}
		return
	}
	lines, folded := changeLines(v.Delta.Changes, false, false)
	if len(lines) > maxChangeLines {
		lines, folded = changeLines(v.Delta.Changes, true, false)
	}
	if len(lines) > maxChangeLines {
		lines, folded = lines[:maxChangeLines], true
		// a table header with none of its changes under it says nothing
		if lines[len(lines)-1].changes == 0 {
			lines = lines[:len(lines)-1]
		}
	}
	shown := 0
	for _, l := range lines {
		fmt.Fprintln(w, clip("    "+l.text, onelineWidth))
		shown += l.changes
	}
	if folded {
		more := ""
		if rest := len(v.Delta.Changes) - shown; rest > 0 {
			more = fmt.Sprintf("%d more · ", rest)
		}
		fmt.Fprintf(w, "    … %sdryrun snapshot diff %s %s\n", more, refToken(v.Ref+1), refToken(v.Ref))
	}
}

// Same grouping and wording as `snapshot diff`; fold collapses busy tables to a
// count, full keeps function argument lists.
func changeLines(changes []diff.Change, fold, full bool) (lines []changeLine, folded bool) {
	add := func(text string, n int) {
		if k := len(lines) - 1; k >= 0 && lines[k].text == text {
			lines[k].changes += n
			lines[k].repeat++
			return
		}
		lines = append(lines, changeLine{text: text, changes: n, repeat: 1})
	}
	for _, g := range diff.GroupByObject(changes) {
		if len(g) == 1 && diff.IsObjectLevel(g[0]) {
			c := g[0]
			text := fmt.Sprintf("%s %s %s", diff.Marker(c), c.Object.Kind, objectName(c.Object, full))
			if c.Note != "" {
				text += " (" + c.Note + ")"
			}
			add(text, 1)
			continue
		}
		head := fmt.Sprintf("~ %s %s", g[0].Object.Kind, objectName(g[0].Object, full))
		if fold && len(g) >= foldTableAt {
			add(fmt.Sprintf("%-40s %d changes", head, len(g)), len(g))
			folded = true
			continue
		}
		add(head, 0)
		for _, c := range g {
			add("    "+diff.Marker(c)+" "+diff.Describe(c), 1)
		}
	}
	for i := range lines {
		if lines[i].repeat > 1 {
			lines[i].text += fmt.Sprintf(" ×%d", lines[i].repeat)
		}
	}
	return lines, folded
}

func renderCaptures(w io.Writer, caps []capture) {
	cont := strings.Repeat(" ", len(captureLead))
	for i, c := range caps {
		lead := cont
		if i == 0 {
			lead = captureLead
		}
		if i == maxCaptureLines {
			fmt.Fprintf(w, "%s… %d more since %s\n", lead, len(caps)-i, caps[len(caps)-1].At.UTC().Format("2006-01-02 15:04"))
			return
		}
		fmt.Fprintf(w, "%s%s  %s\n", lead, c.At.UTC().Format("2006-01-02 15:04"), cmp.Or(captureNodeNames(c), "planner"))
		if lines := captureSummaryLines(c, summaryWidth-len(cont)); len(lines) > 0 {
			for _, line := range lines {
				fmt.Fprintln(w, cont+line)
			}
		}
	}
}

func captureNodeNames(c capture) string {
	names := make([]string, len(c.Nodes))
	for i, n := range c.Nodes {
		names[i] = n.Name
		if n.Offset >= time.Second {
			names[i] += " +" + n.Offset.Round(time.Second).String()
		}
	}
	return strings.Join(names, ", ")
}

// captureSummaryLines gives each node one line, planner last.
func captureSummaryLines(c capture, limit int) []string {
	var lines []string
	for _, n := range c.Nodes {
		node := n.Name
		var segs []string
		for _, kind := range summaryKinds {
			if ss := lastSummary(c.Summaries, node, kind); ss != nil {
				if seg := summarySegment(ss); seg != "" {
					segs = append(segs, seg)
				}
			}
		}
		if len(segs) == 0 {
			continue
		}
		line := strings.Join(segs, "; ")
		if len(c.Nodes) > 1 {
			line = node + ": " + line
		}
		lines = append(lines, clip(line, limit))
	}
	var bare []string
	for _, kind := range summaryKinds {
		if ss := lastSummary(c.Summaries, "", kind); ss != nil {
			if seg := summarySegment(ss); seg != "" {
				bare = append(bare, seg)
			}
		}
	}
	if len(bare) > 0 {
		lines = append(lines, clip(strings.Join(bare, "; "), limit))
	}
	return lines
}

// c.Summaries is oldest-first, so the last match is the newest observation.
func lastSummary(sums []*snapshot.StreamSummary, node, kind string) *snapshot.StreamSummary {
	for i := len(sums) - 1; i >= 0; i-- {
		if sums[i].Node == node && sums[i].Kind == kind {
			return sums[i]
		}
	}
	return nil
}

func summarySegment(ss *snapshot.StreamSummary) string {
	// an older body is not interpreted; a plain summarize replaces it
	if ss.Version != snapshot.SummaryVersion {
		return fmt.Sprintf("~ summary v%d", ss.Version)
	}
	// exactly one body is set per stream
	switch {
	case ss.Planner != nil:
		return plannerSegment(ss.Planner)
	case ss.Activity != nil:
		return activitySegment(ss.Activity)
	case ss.Query != nil:
		return querySegment(ss.Query)
	}
	return ""
}

func plannerSegment(p *snapshot.PlannerSummary) string {
	if p.NoBaseline {
		return "planner no baseline"
	}
	var parts []string
	if n := len(p.Drift) + p.More; n > 0 {
		text := fmt.Sprintf("%d stats drift", n)
		if len(p.Drift) > 0 {
			text += " (top " + driftText(p.Drift[0]) + ")"
		}
		parts = append(parts, text)
	}
	if n := len(p.GUCs) + p.GUCMore; n > 0 {
		parts = append(parts, fmt.Sprintf("%d guc changed", n))
	}
	if len(parts) == 0 {
		return ""
	}
	return "planner " + strings.Join(parts, ", ")
}

func driftText(d snapshot.DriftRow) string {
	parts := []string{d.Object}
	if d.Metric != "" {
		parts = append(parts, d.Metric)
	}
	if d.Pct != nil {
		parts = append(parts, fmt.Sprintf("%+.0f%%", *d.Pct))
	}
	return strings.Join(parts, " ")
}

func activitySegment(a *snapshot.ActivitySummary) string {
	var parts []string
	if a.DeadCount > 0 {
		text := fmt.Sprintf("%d dead ≥20%%", a.DeadCount)
		if len(a.DeadTables) > 0 {
			text += fmt.Sprintf(" (top %s %.0f%%)", a.DeadTables[0].Table, a.DeadTables[0].Pct*100)
		}
		parts = append(parts, text)
	}
	if a.ReplicaLagBytes != nil && *a.ReplicaLagBytes >= 1<<20 {
		parts = append(parts, "lag "+humanBytes(*a.ReplicaLagBytes))
	}
	if a.InactiveCount > 0 {
		parts = append(parts, fmt.Sprintf("%d inactive slots", a.InactiveCount))
	}
	if a.XminRead && a.XminAge != nil && *a.XminAge >= 1_000_000 {
		parts = append(parts, fmt.Sprintf("xmin age %d", *a.XminAge))
	}
	if len(parts) == 0 {
		return ""
	}
	return "activity " + strings.Join(parts, ", ")
}

func querySegment(q *snapshot.QuerySummary) string {
	var text string
	switch {
	case q.NoBaseline:
		text = "query no baseline"
	case q.Incomparable != "":
		text = "query not comparable"
	case q.Reset:
		text = "query reset"
	case q.New+q.Gone > 0:
		delta := fmt.Sprintf("+%d −%d", q.New, q.Gone)
		if q.Gone == 0 {
			delta = fmt.Sprintf("+%d", q.New)
		} else if q.New == 0 {
			delta = fmt.Sprintf("−%d", q.Gone)
		}
		text = fmt.Sprintf("query %s %s", delta, summaryDur(q.TimeDeltaMs))
	case q.Grew+q.Shrank > 0:
		text = fmt.Sprintf("query %d moved %s", q.Grew+q.Shrank, summaryDur(q.TimeDeltaMs))
	default:
		return ""
	}
	var suf []string
	if q.Evicted > 0 {
		suf = append(suf, fmt.Sprintf("%d evicted", q.Evicted))
	}
	if q.TruncatedEntries > 0 {
		suf = append(suf, fmt.Sprintf("%d uncounted", q.TruncatedEntries))
	}
	if q.Truncated {
		suf = append(suf, "capped")
	}
	if q.CaptureRuleChanged {
		suf = append(suf, "rule change")
	}
	if q.OwnBaseline {
		suf = append(suf, "own baseline")
	}
	if q.ServerChanged != "" {
		suf = append(suf, "server changed")
	}
	if len(suf) > 0 {
		text += " (" + strings.Join(suf, ", ") + ")"
	}
	return text
}

func summaryDur(ms float64) string {
	d := time.Duration(math.Abs(ms)) * time.Millisecond
	switch {
	case d < time.Second:
		return fmt.Sprintf("%dms", d.Milliseconds())
	case d < time.Minute:
		return fmt.Sprintf("%.1fs", d.Seconds())
	case d < time.Hour:
		return fmt.Sprintf("%dm", d/time.Minute)
	}
	return fmt.Sprintf("%dh%02dm", d/time.Hour, (d%time.Hour)/time.Minute)
}

func renderSummaryTrailer(w io.Writer, lg schemaLog) {
	if lg.SummaryCount == 0 {
		fmt.Fprintln(w, "\nrun dryrun snapshot summarize to annotate captures")
	}
}

func renderOneline(w io.Writer, lg schemaLog) {
	for _, v := range lg.Versions {
		n, summary := versionSummary(v)
		if n > 0 {
			summary = onelineSummary(v.Delta.Changes)
		}
		count := "-"
		if n >= 0 {
			count = fmt.Sprint(n)
		}
		fmt.Fprintf(w, "%s  %s  %-9s %3s  %s\n", hash7(v.Row.ContentHash),
			v.Row.Timestamp.UTC().Format("2006-01-02 15:04"), refToken(v.Ref), count, summary)
	}
	if len(lg.Orphans) > 0 {
		fmt.Fprintf(w, "%d %s with an unknown schema\n", len(lg.Orphans), pluralWord(len(lg.Orphans), "capture", "captures"))
	}
	renderOlder(w, lg.Older)
}

func onelineSummary(changes []diff.Change) string {
	var parts []string
	for _, g := range diff.GroupByObject(changes) {
		marker := "~"
		if len(g) == 1 && diff.IsObjectLevel(g[0]) {
			marker = diff.Marker(g[0])
		}
		p := marker + " " + objectName(g[0].Object, false)
		if len(parts) == 0 || parts[len(parts)-1] != p {
			parts = append(parts, p)
		}
	}
	for k := len(parts); k > 1; k-- {
		if out := strings.Join(parts[:k], ", "); len(out) <= onelineWidth-40 {
			if k < len(parts) {
				out += fmt.Sprintf(", +%d more", len(parts)-k)
			}
			return out
		}
	}
	return clip(parts[0], onelineWidth-40)
}

func renderOlder(w io.Writer, older int) {
	if older > 0 {
		fmt.Fprintf(w, "\n… %d older %s (--limit 0 for all)\n", older, pluralWord(older, "version", "versions"))
	}
}

// n is -1 when there is no diff to count
func versionSummary(v schemaVersion) (n int, label string) {
	switch {
	case v.DiffErr != nil:
		return -1, "diff unavailable"
	case v.Oldest:
		return -1, "oldest kept"
	case v.Delta.IsEmpty():
		return 0, "no schema change"
	}
	n = len(v.Delta.Changes)
	return n, pluralWord(n, "change", "changes")
}

// public is the common case; functions collapse their argument list unless full.
func objectName(r diff.ObjectRef, full bool) string {
	name := strings.TrimPrefix(r.Qualified(), "public.")
	if r.Kind == "function" && !full {
		if i := strings.IndexByte(name, '('); i >= 0 {
			name = name[:i] + "()"
		}
	}
	return name
}

// RETURNS TABLE(...) and long CHECK bodies would otherwise run for hundreds of columns
func clip(s string, width int) string {
	if r := []rune(s); len(r) > width {
		return string(r[:width-1]) + "…"
	}
	return s
}

func refToken(ref int) string {
	if ref == 0 {
		return "latest"
	}
	return fmt.Sprintf("latest~%d", ref)
}

func hash7(h string) string {
	if len(h) > 7 {
		return h[:7]
	}
	return h
}

func pluralWord(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

func fmtLived(d time.Duration) string {
	const day = 24 * time.Hour
	h, m := int(d.Hours()), int(d.Minutes())%60
	switch {
	case d < time.Minute:
		return "<1m"
	case d < time.Hour:
		return fmt.Sprintf("%dm", m)
	case d < 6*time.Hour && m > 0:
		return fmt.Sprintf("%dh %dm", h, m)
	case d < day:
		return fmt.Sprintf("%dh", h)
	case d < 10*day && h%24 > 0:
		return fmt.Sprintf("%dd %dh", h/24, h%24)
	}
	return fmt.Sprintf("%dd", h/24)
}
