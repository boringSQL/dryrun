package main

import (
	"context"
	"io"

	"github.com/spf13/cobra"

	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/internal/snaplog"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

type (
	summarizeOptions = snaplog.Options
	summarizeRowRef  = snaplog.RowRef
	summarizeCounts  = snaplog.Counts
	summarizeResult  = snaplog.Result
)

func snapshotSummarizeCmd(historyDB *string) *cobra.Command {
	var since, kind, node string
	cmd := &cobra.Command{
		Use:   "summarize",
		Short: "Compute stream summaries for stored captures",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			opts := summarizeOptions{Node: node}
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
	cmd.Flags().StringVar(&kind, "kind", "", "only summarize one stream (schema|planner|activity|query)")
	cmd.Flags().StringVar(&node, "node", "", "only summarize captures from one node label")
	return cmd
}

func runSummarize(ctx context.Context, store *history.Store, key history.SnapshotKey, opts summarizeOptions, progress io.Writer) (summarizeResult, error) {
	return snaplog.RunSummarize(ctx, store, key, opts, progress)
}

func ensureSummaries(ctx context.Context, store *history.Store, key history.SnapshotKey, rows []history.SnapshotSummary, progress io.Writer) (map[string]*snapshot.StreamSummary, error) {
	return snaplog.EnsureSummaries(ctx, store, key, rows, progress)
}

func summaryKey(kind, node, hash string) string { return snaplog.SummaryKey(kind, node, hash) }

func rowSummaryKey(row history.SnapshotSummary) string { return snaplog.RowSummaryKey(row) }
