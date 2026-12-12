package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"time"

	"github.com/spf13/cobra"

	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/internal/snapdiff"
	"github.com/boringsql/dryrun/internal/summary"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

// --since selects rows to write, never the baseline chain: a row just inside
// the window still pairs with its predecessor just outside.
type summarizeOptions struct {
	Since   *time.Time
	Kind    history.SnapshotKindTag
	HasKind bool
	Node    string
	Refresh bool
	// extra filter; sync skips rows whose summary is already current
	Select func(history.SnapshotSummary) bool
}

type summarizeCounts struct{ Computed, UpToDate int }

// one counter pair per stream, indexed by the SnapshotKindTag value
type summarizeResult [4]summarizeCounts

// summarizeChain is one stream's canonical rows, oldest first.
type summarizeChain struct {
	kind          history.SnapshotKind
	rows          []history.SnapshotSummary
	needsBaseline bool
}

func snapshotSummarizeCmd(historyDB *string) *cobra.Command {
	var (
		since, kind, node string
		refresh           bool
	)
	cmd := &cobra.Command{
		Use:   "summarize",
		Short: "Compute stream summaries for stored captures",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			opts := summarizeOptions{Node: node, Refresh: refresh}
			if since != "" {
				from, err := parseSince(since)
				if err != nil {
					return err
				}
				opts.Since = &from
			}
			if kind != "" {
				tag, err := history.ParseKindTag(kind)
				if err != nil {
					return err
				}
				opts.Kind, opts.HasKind = tag, true
			}
			store, err := openHistoryStore(*historyDB)
			if err != nil {
				return err
			}
			defer store.Close()
			if err := historyUsable(store); err != nil {
				return err
			}
			_, err = runSummarize(cmd.Context(), store, resolveSnapshotKey(), opts, cmd.ErrOrStderr())
			return err
		},
	}
	cmd.Flags().StringVar(&since, "since", "", "only summarize captures newer than a duration (7d, 2w, 24h) or UTC date (2006-01-02)")
	cmd.Flags().BoolVar(&refresh, "refresh", false, "recompute summaries, including older versions")
	_ = cmd.Flags().MarkDeprecated("refresh", "summaries now refresh on their own")
	cmd.Flags().StringVar(&kind, "kind", "", "only summarize one stream (schema|planner|activity|query)")
	cmd.Flags().StringVar(&node, "node", "", "only summarize captures from one node label")
	return cmd
}

func runSummarize(ctx context.Context, store *history.Store, key history.SnapshotKey, opts summarizeOptions, progress io.Writer) (summarizeResult, error) {
	res, _, err := computeSummaries(ctx, store, key, opts, progress)
	return res, err
}

// computeSummaries also returns the selected rows' summaries, so a caller need
// not read them back.
func computeSummaries(ctx context.Context, store *history.Store, key history.SnapshotKey, opts summarizeOptions, progress io.Writer) (summarizeResult, []*snapshot.StreamSummary, error) {
	var out summarizeResult
	var passed []*snapshot.StreamSummary
	chains, err := summarizeChains(ctx, store, key)
	if err != nil {
		return out, passed, err
	}
	existing, err := storedSummaries(ctx, store, key)
	if err != nil {
		return out, passed, err
	}

	fmt.Fprintf(progress, "Summarizing %s/%s:\n", key.ProjectID, key.DatabaseID)
	for _, chain := range chains {
		// decided from metadata alone, so a current summary costs no payload decode
		want := make([]bool, len(chain.rows))
		anyWant := false
		for i, row := range chain.rows {
			if !opts.selects(row) {
				continue
			}
			k := rowSummaryKey(row)
			old := existing[k]
			prevHash := ""
			if i > 0 {
				prevHash = chain.rows[i-1].ContentHash
			}
			if needsSummary(row, old, prevHash, opts.Refresh) {
				want[i] = true
				anyWant = true
				continue
			}
			out[chain.kind.Tag].UpToDate++
			if old != nil {
				passed = append(passed, old)
			}
		}
		if !anyWant {
			continue
		}

		// payloads are decoded only for a candidate or for the baseline of one:
		// --since and current summaries can skip a whole history without reading it.
		var prev history.StoredSnapshot
		started := time.Now()
		for i, row := range chain.rows {
			if err := ctx.Err(); err != nil {
				return out, passed, err
			}
			if !want[i] && !(chain.needsBaseline && i+1 < len(want) && want[i+1]) {
				continue
			}
			cur, err := summarizePayload(ctx, store, key, chain.kind, row)
			if err != nil {
				if ctx.Err() != nil {
					return out, passed, ctx.Err()
				}
				slog.Warn("could not load capture for summary", "kind", chain.kind.String(), "hash", row.ContentHash, "err", err)
				// the last good payload stays the baseline: one unreadable
				// capture must not blank out the rest of the stream
				continue
			}
			if want[i] {
				counts := &out[chain.kind.Tag]
				prevHash := ""
				if i > 0 {
					prevHash = chain.rows[i-1].ContentHash
				}
				ss, err := summarizeAndStore(ctx, store, key, chain.kind, row, prev, cur, prevHash)
				if err != nil {
					if ctx.Err() != nil {
						return out, passed, ctx.Err()
					}
					slog.Warn("could not summarize capture", "kind", chain.kind.String(), "hash", row.ContentHash, "err", err)
				} else {
					counts.Computed++
					passed = append(passed, ss)
				}
			}
			prev = cur
			if i%25 == 24 || time.Since(started) >= 5*time.Second {
				fmt.Fprintf(progress, "  %s: %d/%d rows\n", chain.kind, i+1, len(chain.rows))
				started = time.Now()
			}
		}
	}
	out.print(progress)
	return out, passed, nil
}

func summarizeChains(ctx context.Context, store *history.Store, key history.SnapshotKey) ([]summarizeChain, error) {
	kinds, err := store.ListKinds(ctx, key)
	if err != nil {
		return nil, err
	}
	chains := make([]summarizeChain, 0, len(kinds))
	for _, kind := range kinds {
		rows, err := store.List(ctx, key, kind, history.TimeRange{})
		if err != nil {
			return nil, err
		}
		if rows = canonicalRows(rows); len(rows) == 0 {
			continue
		}
		chains = append(chains, summarizeChain{
			kind:          kind,
			rows:          rows,
			needsBaseline: kind.Tag != history.KindActivity,
		})
	}
	return chains, nil
}

// Rows arrive newest first; one summary per content hash is owned by the
// newest row. Oldest-first order lets the caller keep a rolling baseline.
func canonicalRows(rows []history.SnapshotSummary) []history.SnapshotSummary {
	seen := make(map[string]bool, len(rows))
	out := make([]history.SnapshotSummary, 0, len(rows))
	for _, row := range rows {
		if seen[row.ContentHash] {
			continue
		}
		seen[row.ContentHash] = true
		out = append(out, row)
	}
	slices.Reverse(out)
	return out
}

// The schema payload can refresh in place under one hash, so schema reads the
// exact row; the rest resolve by hash, where newest-wins is the canonical row.
func summarizePayload(ctx context.Context, store *history.Store, key history.SnapshotKey, kind history.SnapshotKind, row history.SnapshotSummary) (history.StoredSnapshot, error) {
	if kind.Tag == history.KindSchema {
		snap, err := store.GetSchemaByID(ctx, key, row.ID)
		return history.WrapSchema(snap), err
	}
	return store.Get(ctx, key, kind, history.NewRefHash(row.ContentHash))
}

func storedSummaries(ctx context.Context, store *history.Store, key history.SnapshotKey) (map[string]*snapshot.StreamSummary, error) {
	list, err := store.ListSummaries(ctx, key, history.TimeRange{})
	if err != nil {
		return nil, err
	}
	out := make(map[string]*snapshot.StreamSummary, len(list))
	for _, ss := range list {
		out[summaryKey(ss.Kind, ss.Node, ss.ContentHash)] = ss
	}
	return out, nil
}

// needsSummary reports whether the stored summary no longer describes the row.
// Payload time is on the row, so this never decodes.
func needsSummary(row history.SnapshotSummary, old *snapshot.StreamSummary, prevHash string, refresh bool) bool {
	if old == nil {
		return true
	}
	// a newer version is never interpreted or downgraded
	if old.Version > snapshot.SummaryVersion {
		return false
	}
	if old.Version < snapshot.SummaryVersion || refresh {
		return true
	}
	// a capture inserted or removed before this row changes what it was diffed
	// against; activity summaries have no baseline to invalidate
	if row.Kind.Tag != history.KindActivity && old.PrevHash != prevHash {
		return true
	}
	// an owner moved by a twin delete and a refreshed payload both leave a
	// summary that describes something other than the row in front of us
	return !old.TakenAt.Equal(row.Timestamp) || old.SourceAt.Before(row.PayloadTimestamp)
}

func summarizeAndStore(ctx context.Context, store *history.Store, key history.SnapshotKey, kind history.SnapshotKind, row history.SnapshotSummary, prev, cur history.StoredSnapshot, prevHash string) (*snapshot.StreamSummary, error) {
	ss, err := summarizeRow(ctx, store, key, kind, row, prev, cur, prevHash)
	if err != nil {
		return nil, err
	}
	if err := store.PutSummaries(ctx, key, []*snapshot.StreamSummary{ss}); err != nil {
		return nil, err
	}
	return ss, nil
}

func summarizeRow(ctx context.Context, store *history.Store, key history.SnapshotKey, kind history.SnapshotKind, row history.SnapshotSummary, prev, cur history.StoredSnapshot, prevHash string) (*snapshot.StreamSummary, error) {
	ss := &snapshot.StreamSummary{
		Kind:        kind.Tag.String(),
		Node:        row.NodeLabel,
		SchemaRef:   row.SchemaRefHash,
		ContentHash: row.ContentHash,
		TakenAt:     row.Timestamp,
		SourceAt:    cur.Timestamp(),
		Version:     snapshot.SummaryVersion,
		ComputedAt:  time.Now().UTC(),
	}
	// the intended predecessor, not the last payload that loaded: an unreadable
	// predecessor must not re-flag this row on every run
	if kind.Tag != history.KindActivity {
		ss.PrevHash = prevHash
	}
	switch kind.Tag {
	case history.KindSchema:
		ss.SchemaRef = row.ContentHash
		ss.Schema = summary.Schema(prev.AsSchema(), cur.AsSchema())
	case history.KindPlanner:
		// consecutive captures even across a schema change: a table appearing or
		// disappearing is part of what the sizing drift is about
		ss.Planner = summary.Planner(prev.AsPlanner(), cur.AsPlanner())
	case history.KindActivity:
		ss.Activity = summary.Activity(cur.AsActivity())
	case history.KindQuery:
		base, own := prev.AsQueryStats(), false
		if base != nil {
			pooled, _, refusal, err := snapdiff.PairBaseline(ctx, store, key, prev, cur)
			if err != nil {
				return nil, err
			}
			if refusal != "" {
				ss.Query = &snapshot.QuerySummary{Incomparable: refusal}
				return ss, nil
			}
			if pooled != nil {
				base, own = pooled.AsQueryStats(), true
			}
		}
		ss.Query = summary.Query(base, cur.AsQueryStats())
		if own && ss.Query != nil {
			ss.Query.OwnBaseline = true
		}
	}
	return ss, nil
}

func (o summarizeOptions) selects(row history.SnapshotSummary) bool {
	if o.Select != nil && !o.Select(row) {
		return false
	}
	if o.Since != nil && row.Timestamp.Before(*o.Since) {
		return false
	}
	if o.HasKind && row.Kind.Tag != o.Kind {
		return false
	}
	return o.Node == "" || row.NodeLabel == o.Node
}

func (r summarizeResult) print(w io.Writer) {
	for _, tag := range []history.SnapshotKindTag{history.KindSchema, history.KindPlanner, history.KindActivity, history.KindQuery} {
		counts := r[tag]
		fmt.Fprintf(w, "  %-10s%d computed, %d up to date\n", tag.String()+":", counts.Computed, counts.UpToDate)
	}
}

// kind and node scope the key: one hash can exist on several nodes.
func summaryKey(kind, node, hash string) string {
	return kind + "\x00" + node + "\x00" + hash
}

func rowSummaryKey(row history.SnapshotSummary) string {
	return summaryKey(row.Kind.Tag.String(), row.NodeLabel, row.ContentHash)
}
