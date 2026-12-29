package main

import (
	"context"
	"io"

	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/internal/snaplog"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

type (
	schemaVersion = snaplog.Version
	capture       = snaplog.Capture
	captureNode   = snaplog.CaptureNode
	schemaLog     = snaplog.Log
	logFilter     = snaplog.Filter
)

const defaultLogLimit = snaplog.DefaultLogLimit

func buildLog(ctx context.Context, store *history.Store, key history.SnapshotKey, f logFilter, progress io.Writer) (schemaLog, error) {
	return snaplog.BuildLog(ctx, store, key, f, progress)
}

func diffVersions(ctx context.Context, store *history.Store, key history.SnapshotKey, rows []history.SnapshotSummary, versions []schemaVersion) {
	snaplog.DiffVersions(ctx, store, key, rows, versions)
}

func assignVersions(schemas, stats []history.SnapshotSummary) (perVersion [][]history.SnapshotSummary, orphans []history.SnapshotSummary) {
	return snaplog.AssignVersions(schemas, stats)
}

func clusterCaptures(rows []history.SnapshotSummary, sums map[string]*snapshot.StreamSummary) []capture {
	return snaplog.ClusterCaptures(rows, sums)
}

func summaryFor(sums map[string]*snapshot.StreamSummary, row history.SnapshotSummary) *snapshot.StreamSummary {
	return snaplog.SummaryFor(sums, row)
}
