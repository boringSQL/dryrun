package history

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/boringsql/dryrun/pkg/snapshot"
)

type (
	summaryExecer interface {
		ExecContext(context.Context, string, ...any) (sql.Result, error)
	}

	summaryRow struct {
		summary *snapshot.StreamSummary
		raw     string
		taken   string
		source  string
		written string
	}
)

// PutSummaries replaces summaries by key; callers skip newer versions.
func (s *Store) PutSummaries(ctx context.Context, key SnapshotKey, summaries []*snapshot.StreamSummary) error {
	rows := make([]summaryRow, 0, len(summaries))
	for _, ss := range summaries {
		if ss == nil {
			continue
		}
		source := ss.SourceAt
		if source.IsZero() {
			source = ss.TakenAt
		}
		written := ss.ComputedAt
		if written.IsZero() {
			written = time.Now().UTC()
		}
		raw, err := json.Marshal(ss)
		if err != nil {
			return fmt.Errorf("marshal summary %s/%s: %w", ss.Kind, ss.ContentHash, err)
		}
		rows = append(rows, summaryRow{
			summary: ss,
			raw:     string(raw),
			taken:   formatHistoryTS(ss.TakenAt),
			source:  formatHistoryTS(source),
			written: formatHistoryTS(written),
		})
	}
	if len(rows) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for _, row := range rows {
		ss := row.summary
		if _, err := execQueryContext(ctx, tx, "insert-summary",
			string(key.ProjectID), string(key.DatabaseID), ss.Kind, ss.Node,
			ss.SchemaRef, ss.ContentHash, row.taken, row.source, ss.Version,
			row.written, row.raw,
		); err != nil {
			return fmt.Errorf("put summary %s/%s: %w", ss.Kind, ss.ContentHash, err)
		}
	}
	return tx.Commit()
}

func (s *Store) ListSummaries(ctx context.Context, key SnapshotKey, rng TimeRange) ([]*snapshot.StreamSummary, error) {
	from, to := "", "9999-12-31T23:59:59Z"
	if rng.From != nil {
		from = formatHistoryTS(*rng.From)
	}
	if rng.To != nil {
		to = formatHistoryTS(*rng.To)
	}

	rows, err := queryRowsContext(ctx, s.db, "list-summaries",
		string(key.ProjectID), string(key.DatabaseID), from, to)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*snapshot.StreamSummary
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var ss snapshot.StreamSummary
		if err := json.Unmarshal([]byte(raw), &ss); err != nil {
			slog.Warn("skipping corrupt stream summary", "project", key.ProjectID,
				"database", key.DatabaseID, "err", err)
			continue
		}
		out = append(out, &ss)
	}
	return out, rows.Err()
}

func deleteStatsSummary(ctx context.Context, ex summaryExecer, key SnapshotKey, kind SnapshotKind, hash string, taken time.Time) error {
	_, err := execQueryContext(ctx, ex, "delete-stats-summary",
		string(key.ProjectID), string(key.DatabaseID), kind.Tag.String(), kind.NodeLabel,
		hash, formatHistoryTS(taken))
	return err
}

// deleteSchemaSummaries removes the schema's own cache and every stats summary
// bound to it. Callers only do this when no content twin survives.
func deleteSchemaSummaries(ctx context.Context, ex summaryExecer, key SnapshotKey, hash string) error {
	_, err := execQueryContext(ctx, ex, "delete-schema-summaries",
		string(key.ProjectID), string(key.DatabaseID), hash, hash)
	return err
}

// invalidateSchemaSummary drops a cached schema summary after its payload was
// refreshed in place under the same content hash.
func (s *Store) invalidateSchemaSummary(ctx context.Context, key SnapshotKey, hash string) {
	if _, err := execQueryContext(ctx, s.db, "invalidate-schema-summary",
		string(key.ProjectID), string(key.DatabaseID), hash); err != nil {
		slog.Warn("could not invalidate schema summary", "hash", hash, "err", err)
	}
}

// pruneOrphanSummaries is the authoritative cleanup after any row deletion.
// Content-hash dedupe means a summary describes a surviving row, not every twin,
// so existence of the source tuple is what matters.
func (s *Store) pruneOrphanSummaries(ctx context.Context, key SnapshotKey) {
	_, err := execQueryContext(ctx, s.db, "prune-orphan-summaries",
		string(key.ProjectID), string(key.DatabaseID))
	if err != nil {
		slog.Warn("could not prune orphan summaries", "project", key.ProjectID,
			"database", key.DatabaseID, "err", err)
	}
}
