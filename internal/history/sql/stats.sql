-- name: insert-planner-stats
INSERT OR IGNORE INTO planner_stats
   (project_id, database_id, schema_ref_hash, content_hash, timestamp, payload_json, captured_locally)
   VALUES (?, ?, ?, ?, ?, ?, ?)

-- name: insert-activity-stats
INSERT INTO activity_stats
   (project_id, database_id, schema_ref_hash, content_hash, node_source, timestamp, payload_json, captured_locally)
   VALUES (?, ?, ?, ?, ?, ?, ?, ?)

-- name: insert-query-stats
INSERT OR IGNORE INTO query_stats
   (project_id, database_id, schema_ref_hash, content_hash, node_source, timestamp, payload_json, captured_locally)
   VALUES (?, ?, ?, ?, ?, ?, ?, ?)

-- name: get-planner
SELECT payload_json FROM planner_stats
  WHERE project_id = ? AND database_id = ? AND schema_ref_hash = ?
  ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: latest-per-node-activity
SELECT payload_json FROM activity_stats AS r
 WHERE +project_id = ? AND database_id = ? AND schema_ref_hash = ?
   AND id = (
     SELECT id FROM activity_stats
      WHERE +project_id = r.project_id
        AND database_id = r.database_id
        AND schema_ref_hash = r.schema_ref_hash
        AND node_source = r.node_source
      ORDER BY timestamp DESC, id DESC LIMIT 1
   )
 ORDER BY node_source

-- name: latest-per-node-query
SELECT payload_json FROM query_stats AS r
 WHERE +project_id = ? AND database_id = ? AND schema_ref_hash = ?
   AND id = (
     SELECT id FROM query_stats
      WHERE +project_id = r.project_id
        AND database_id = r.database_id
        AND schema_ref_hash = r.schema_ref_hash
        AND node_source = r.node_source
      ORDER BY timestamp DESC, id DESC LIMIT 1
   )
 ORDER BY node_source

-- name: latest-query-stats
SELECT payload_json FROM query_stats AS q
  WHERE project_id = ? AND database_id = ?
    AND id = (
      SELECT id FROM query_stats
       WHERE project_id = q.project_id
         AND database_id = q.database_id
         AND node_source = q.node_source
       ORDER BY timestamp DESC, id DESC LIMIT 1
    )
  ORDER BY node_source

-- name: previous-query-stats
SELECT payload_json FROM query_stats AS q
  WHERE project_id = ? AND database_id = ?
    AND id = (
      SELECT id FROM query_stats
       WHERE project_id = q.project_id
         AND database_id = q.database_id
         AND node_source = q.node_source
       ORDER BY timestamp DESC, id DESC LIMIT 1 OFFSET 1
    )
  ORDER BY node_source

-- name: latest-activity
SELECT payload_json FROM activity_stats AS a
  WHERE project_id = ? AND database_id = ?
    AND id = (
      SELECT id FROM activity_stats
       WHERE project_id = a.project_id
         AND database_id = a.database_id
         AND node_source = a.node_source
       ORDER BY timestamp DESC, id DESC LIMIT 1
    )
  ORDER BY node_source
