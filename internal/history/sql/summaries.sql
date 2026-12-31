-- name: insert-summary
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

-- name: list-summaries
SELECT summary_json FROM stream_summaries
 WHERE project_id = ? AND database_id = ?
   AND taken_at >= ? AND taken_at < ?
 ORDER BY taken_at DESC, id DESC

-- name: delete-stats-summary
DELETE FROM stream_summaries
  WHERE project_id = ? AND database_id = ? AND kind = ? AND node_label = ?
    AND content_hash = ? AND taken_at = ?

-- name: delete-schema-summaries
DELETE FROM stream_summaries
  WHERE project_id = ? AND database_id = ?
    AND (schema_ref_hash = ? OR (kind = 'schema' AND content_hash = ?))

-- name: invalidate-schema-summary
DELETE FROM stream_summaries
  WHERE project_id = ? AND database_id = ? AND kind = 'schema' AND content_hash = ?

-- name: prune-orphan-summaries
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
   )
