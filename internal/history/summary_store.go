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

// PutSummaries upserts a batch in one transaction. Equal-version summaries
// replace when their source is not older, or when the canonical row moved.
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
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO stream_summaries
			    (project_id, database_id, kind, node_label, schema_ref_hash, content_hash,
			     taken_at, source_at, summary_version, computed_at, summary_json)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(project_id, database_id, kind, node_label, content_hash) DO UPDATE SET
			    schema_ref_hash = excluded.schema_ref_hash,
			    taken_at        = excluded.taken_at,
			    source_at       = excluded.source_at,
			    summary_version = excluded.summary_version,
			    computed_at     = excluded.computed_at,
			    summary_json    = excluded.summary_json
			WHERE excluded.summary_version > stream_summaries.summary_version
			   OR (excluded.summary_version = stream_summaries.summary_version
			       AND (excluded.source_at >= stream_summaries.source_at
			            OR excluded.taken_at <> stream_summaries.taken_at))`,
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
	query := `SELECT summary_json FROM stream_summaries
	           WHERE project_id = ? AND database_id = ?`
	args := []any{string(key.ProjectID), string(key.DatabaseID)}
	if rng.From != nil {
		query += " AND taken_at >= ?"
		args = append(args, formatHistoryTS(*rng.From))
	}
	if rng.To != nil {
		query += " AND taken_at < ?"
		args = append(args, formatHistoryTS(*rng.To))
	}
	query += " ORDER BY taken_at DESC, id DESC"

	rows, err := s.db.QueryContext(ctx, query, args...)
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
	_, err := ex.ExecContext(ctx,
		`DELETE FROM stream_summaries
		  WHERE project_id = ? AND database_id = ? AND kind = ? AND node_label = ?
		    AND content_hash = ? AND taken_at = ?`,
		string(key.ProjectID), string(key.DatabaseID), kind.Tag.String(), kind.NodeLabel,
		hash, formatHistoryTS(taken))
	return err
}

// deleteSchemaSummaries removes the schema's own cache and every stats summary
// bound to it. Callers only do this when no content twin survives.
func deleteSchemaSummaries(ctx context.Context, ex summaryExecer, key SnapshotKey, hash string) error {
	_, err := ex.ExecContext(ctx,
		`DELETE FROM stream_summaries
		  WHERE project_id = ? AND database_id = ?
		    AND (schema_ref_hash = ? OR (kind = 'schema' AND content_hash = ?))`,
		string(key.ProjectID), string(key.DatabaseID), hash, hash)
	return err
}

// invalidateSchemaSummary drops a cached schema summary after its payload was
// refreshed in place under the same content hash.
func (s *Store) invalidateSchemaSummary(ctx context.Context, key SnapshotKey, hash string) {
	if _, err := s.db.ExecContext(ctx,
		`DELETE FROM stream_summaries
		  WHERE project_id = ? AND database_id = ? AND kind = 'schema' AND content_hash = ?`,
		string(key.ProjectID), string(key.DatabaseID), hash); err != nil {
		slog.Warn("could not invalidate schema summary", "hash", hash, "err", err)
	}
}

// pruneOrphanSummaries is the authoritative cleanup after any row deletion.
// Content-hash dedupe means a summary describes a surviving row, not every twin,
// so existence of the source tuple is what matters.
func (s *Store) pruneOrphanSummaries(ctx context.Context, key SnapshotKey) {
	_, err := s.db.ExecContext(ctx, `
		DELETE FROM stream_summaries
		 WHERE project_id = ? AND database_id = ?
		   AND NOT (
		       (kind = 'schema' AND EXISTS (
		           SELECT 1 FROM snapshots
		            WHERE snapshots.project_id = stream_summaries.project_id
		              AND snapshots.database_id = stream_summaries.database_id
		              AND snapshots.content_hash = stream_summaries.content_hash))
		    OR (kind = 'planner' AND EXISTS (
		           SELECT 1 FROM planner_stats
		            WHERE planner_stats.project_id = stream_summaries.project_id
		              AND planner_stats.database_id = stream_summaries.database_id
		              AND planner_stats.content_hash = stream_summaries.content_hash))
		    OR (kind = 'activity' AND EXISTS (
		           SELECT 1 FROM activity_stats
		            WHERE activity_stats.project_id = stream_summaries.project_id
		              AND activity_stats.database_id = stream_summaries.database_id
		              AND activity_stats.node_source = stream_summaries.node_label
		              AND activity_stats.content_hash = stream_summaries.content_hash))
		    OR (kind = 'query' AND EXISTS (
		           SELECT 1 FROM query_stats
		            WHERE query_stats.project_id = stream_summaries.project_id
		              AND query_stats.database_id = stream_summaries.database_id
		              AND query_stats.node_source = stream_summaries.node_label
		              AND query_stats.content_hash = stream_summaries.content_hash))
		   )`,
		string(key.ProjectID), string(key.DatabaseID))
	if err != nil {
		slog.Warn("could not prune orphan summaries", "project", key.ProjectID,
			"database", key.DatabaseID, "err", err)
	}
}
