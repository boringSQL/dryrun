package snaplog

import (
	"testing"
	"time"

	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

func TestNeedsSummary(t *testing.T) {
	t1 := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	row := history.SnapshotSummary{Timestamp: t1, PayloadTimestamp: t1}
	current := func() *snapshot.StreamSummary {
		return &snapshot.StreamSummary{TakenAt: t1, SourceAt: t1, Version: snapshot.SummaryVersion}
	}
	if needsSummary(row, current(), "") {
		t.Error("a summary of the same row and payload is not current")
	}
	refreshed := row
	refreshed.PayloadTimestamp = t1.Add(time.Hour)
	if !needsSummary(refreshed, current(), "") {
		t.Error("a refreshed payload must be recomputed")
	}
	moved, stale, future := current(), current(), current()
	moved.TakenAt = t1.Add(-time.Hour)
	stale.SourceAt = t1.Add(-time.Hour)
	future.Version = snapshot.SummaryVersion + 1
	if !needsSummary(row, moved, "") {
		t.Error("a summary of a moved canonical row is not current")
	}
	if !needsSummary(row, stale, "") {
		t.Error("a summary of an older payload is not current")
	}
	if needsSummary(row, future, "") {
		t.Error("a newer version must be left alone")
	}
}
