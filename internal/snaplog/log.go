// Package snaplog builds the schema-version timeline and node inventory from
// local history, and refreshes the stream summaries both views depend on.
package snaplog

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/internal/schema"
	"github.com/boringsql/dryrun/pkg/diff"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

const (
	// capture --all is sequential; a big-stats replica lands ~80s after the primary
	captureGap      = 2 * time.Minute
	DefaultLogLimit = 20
	nodeStaleAfter  = 7 * 24 * time.Hour
)

type (
	Version struct {
		Row          history.SnapshotSummary
		Ref          int // latest~Ref: offset in the unfiltered schema list
		Lived        time.Duration
		Oldest       bool // no parent kept: first capture, or pruned
		Context      bool // kept only by a capture inside --since; the version predates it
		Delta        *diff.SchemaDelta
		DiffErr      error
		DeltaOmitted bool
		Captures     []Capture
	}

	Capture struct {
		At        time.Time
		Nodes     []CaptureNode
		Summaries []*snapshot.StreamSummary
	}

	CaptureNode struct {
		Name   string
		Offset time.Duration
	}

	Log struct {
		Versions []Version `json:"versions"`
		Orphans  []Capture `json:"orphans,omitempty"`
		Older    int       `json:"older,omitempty"`
	}

	Filter struct {
		Since         *time.Time
		Kind          string
		Node          string
		Limit         int
		Offset        int
		Table         string
		SkipSummaries bool // --oneline renders schema deltas only
		NoPersist     bool // read-only callers keep missing summaries in memory
	}
)

func RefName(ref int) string {
	if ref == 0 {
		return "latest"
	}
	return fmt.Sprintf("latest~%d", ref)
}

func (n CaptureNode) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Name          string  `json:"name"`
		OffsetSeconds float64 `json:"offset_seconds,omitempty"`
	}{n.Name, n.Offset.Seconds()})
}

func (c Capture) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		At        string                    `json:"at"`
		Nodes     []CaptureNode             `json:"nodes,omitempty"`
		Summaries []*snapshot.StreamSummary `json:"summaries,omitempty"`
	}{c.At.UTC().Format(time.RFC3339), c.Nodes, c.Summaries})
}

func (v Version) MarshalJSON() ([]byte, error) {
	captures := v.Captures
	if captures == nil {
		captures = []Capture{}
	}
	out := struct {
		Hash         string            `json:"hash"`
		RefName      string            `json:"ref_name"`
		TakenAt      string            `json:"taken_at"`
		LivedSeconds float64           `json:"lived_seconds,omitempty"`
		Oldest       bool              `json:"oldest,omitempty"`
		Context      bool              `json:"context,omitempty"`
		Delta        *diff.SchemaDelta `json:"delta,omitempty"`
		DeltaOmitted bool              `json:"delta_omitted,omitempty"`
		DiffError    string            `json:"diff_error,omitempty"`
		Captures     []Capture         `json:"captures"`
	}{
		Hash: v.Row.ContentHash, RefName: RefName(v.Ref),
		TakenAt:      v.Row.Timestamp.UTC().Format(time.RFC3339),
		LivedSeconds: v.Lived.Seconds(), Oldest: v.Oldest, Context: v.Context,
		Delta: v.Delta, DeltaOmitted: v.DeltaOmitted, Captures: captures,
	}
	if v.DiffErr != nil {
		out.DiffError = v.DiffErr.Error()
	}
	return json.Marshal(out)
}

// An unmatched --node/--kind returns an empty log so the caller prints "matched
// nothing" rather than a log of empty versions.
func BuildLog(ctx context.Context, store *history.Store, key history.SnapshotKey, f Filter, progress io.Writer) (Log, error) {
	if f.Kind == "schema" && f.Node != "" {
		return Log{}, nil
	}
	rows, err := store.ListSchema(ctx, key, history.TimeRange{})
	if err != nil {
		return Log{}, err
	}

	var stats []history.SnapshotSummary
	if f.Kind != "schema" {
		kinds, err := store.ListKinds(ctx, key)
		if err != nil {
			return Log{}, err
		}
		for _, k := range kinds {
			if k.Tag == history.KindSchema || !KindMatches(k, f.Kind, f.Node) {
				continue
			}
			list, err := store.List(ctx, key, k, history.TimeRange{From: f.Since})
			if err != nil {
				return Log{}, err
			}
			for i := range list {
				list[i].Kind = k
			}
			stats = append(stats, list...)
		}
		if len(stats) == 0 && (f.Node != "" || f.Kind != "") {
			return Log{}, nil
		}
	}

	perVersion, orphans := AssignVersions(rows, stats)
	var lg Log
	for i, row := range rows {
		if f.Since != nil && row.Timestamp.Before(*f.Since) && len(perVersion[i]) == 0 {
			continue
		}
		v := Version{Row: row, Ref: i, Oldest: i == len(rows)-1,
			Context: f.Since != nil && row.Timestamp.Before(*f.Since)}
		if i > 0 {
			v.Lived = rows[i-1].Timestamp.Sub(row.Timestamp)
		}
		lg.Versions = append(lg.Versions, v)
	}
	// limit counts matches, so diff before filtering
	if f.Table != "" {
		DiffVersions(ctx, store, key, rows, lg.Versions)
		lg.Versions = filterTable(lg.Versions, f.Table)
		orphans = nil
	}
	total := len(lg.Versions)
	start := min(max(f.Offset, 0), total)
	end := total
	if f.Limit > 0 {
		end = min(start+f.Limit, total)
	}
	lg.Older = total - end
	lg.Versions = lg.Versions[start:end]
	if offset := f.Offset; offset > 0 {
		orphans = nil
	}
	if !f.SkipSummaries {
		var visible []history.SnapshotSummary
		for _, v := range lg.Versions {
			visible = append(visible, perVersion[v.Ref]...)
		}
		visible = append(visible, orphans...)
		var (
			sums map[string]*snapshot.StreamSummary
			err  error
		)
		if f.NoPersist {
			sums, err = EnsureSummariesNoPersist(ctx, store, key, visible, progress)
		} else {
			sums, err = EnsureSummaries(ctx, store, key, visible, progress)
		}
		if err != nil {
			return Log{}, err
		}
		for i := range lg.Versions {
			lg.Versions[i].Captures = ClusterCaptures(perVersion[lg.Versions[i].Ref], sums)
		}
		lg.Orphans = ClusterCaptures(orphans, sums)
	} else {
		lg.Orphans = make([]Capture, len(orphans))
	}

	if f.Table == "" {
		DiffVersions(ctx, store, key, rows, lg.Versions)
	}
	return lg, nil
}

// A version's parent is the next version's child; one cached parse keeps at
// most two schemas alive at once.
func DiffVersions(ctx context.Context, store *history.Store, key history.SnapshotKey, rows []history.SnapshotSummary, versions []Version) {
	var (
		cachedRef = -1
		cached    *schema.SchemaSnapshot
	)
	load := func(ref int) (*schema.SchemaSnapshot, error) {
		if ref == cachedRef {
			return cached, nil
		}
		return store.GetSchemaByID(ctx, key, rows[ref].ID)
	}
	for i := range versions {
		v := &versions[i]
		// a nil Delta without DiffErr would render as "no schema change"
		if err := ctx.Err(); err != nil {
			v.DiffErr = err
			continue
		}
		if v.Oldest {
			continue
		}
		child, err := load(v.Ref)
		if err != nil {
			v.DiffErr = err
			continue
		}
		parent, err := load(v.Ref + 1)
		if err != nil {
			v.DiffErr = err
			continue
		}
		cachedRef, cached = v.Ref+1, parent
		v.Delta, v.DiffErr = diff.DiffSchema(parent, child)
	}
}

// A revert (A -> B -> A) stores A twice, so a stats row belongs to the newest
// twin at or before it; schemas is newest first.
func AssignVersions(schemas, stats []history.SnapshotSummary) (perVersion [][]history.SnapshotSummary, orphans []history.SnapshotSummary) {
	twins := make(map[string][]int, len(schemas))
	for i, s := range schemas {
		twins[s.ContentHash] = append(twins[s.ContentHash], i)
	}
	perVersion = make([][]history.SnapshotSummary, len(schemas))
	for _, r := range stats {
		idx := twins[r.SchemaRefHash]
		pick := -1
		for _, i := range idx {
			if !schemas[i].Timestamp.After(r.Timestamp) {
				pick = i
				break
			}
		}
		// tolerate clock skew within one capture; an older stat whose own twin
		// was pruned still lands here
		if pick < 0 && len(idx) > 0 {
			if oldest := idx[len(idx)-1]; schemas[oldest].Timestamp.Sub(r.Timestamp) <= captureGap {
				pick = oldest
			}
		}
		if pick < 0 {
			orphans = append(orphans, r)
			continue
		}
		perVersion[pick] = append(perVersion[pick], r)
	}
	return perVersion, orphans
}

// Rows within captureGap of the previous one join a capture; chaining keeps a
// slow fleet together without merging hourly captures.
func ClusterCaptures(rows []history.SnapshotSummary, sums map[string]*snapshot.StreamSummary) []Capture {
	slices.SortFunc(rows, func(a, b history.SnapshotSummary) int {
		return cmp.Or(a.Timestamp.Compare(b.Timestamp), cmp.Compare(a.Kind.Tag, b.Kind.Tag), cmp.Compare(a.NodeLabel, b.NodeLabel))
	})
	var (
		caps []Capture
		last time.Time
	)
	for _, r := range rows {
		if len(caps) == 0 || r.Timestamp.Sub(last) > captureGap {
			caps = append(caps, Capture{At: r.Timestamp})
		}
		last = r.Timestamp
		c := &caps[len(caps)-1]
		if r.NodeLabel != "" && slices.IndexFunc(c.Nodes, func(n CaptureNode) bool {
			return n.Name == r.NodeLabel
		}) < 0 {
			c.Nodes = append(c.Nodes, CaptureNode{Name: r.NodeLabel, Offset: r.Timestamp.Sub(c.At)})
		}
		// a summary belongs to the canonical row for its hash, never an older twin
		if ss := SummaryFor(sums, r); ss != nil {
			c.Summaries = append(c.Summaries, ss)
		}
	}
	slices.Reverse(caps)
	return caps
}

// SummaryFor matches a summary to its canonical row; an older twin stays bare.
func SummaryFor(sums map[string]*snapshot.StreamSummary, row history.SnapshotSummary) *snapshot.StreamSummary {
	ss, ok := sums[RowSummaryKey(row)]
	if !ok || !ss.TakenAt.Equal(row.Timestamp) {
		return nil
	}
	return ss
}

func KindMatches(k history.SnapshotKind, kind, node string) bool {
	if kind != "" {
		want, err := history.ParseKindTag(kind)
		if err != nil || k.Tag != want {
			return false
		}
	}
	if node != "" && k.NodeLabel != node {
		return false
	}
	return true
}
