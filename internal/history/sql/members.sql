-- name: payload-by-id-activity
SELECT payload_json FROM activity_stats WHERE id = ?

-- name: payload-by-id-query
SELECT payload_json FROM query_stats WHERE id = ?

-- name: query-postmaster-start
SELECT CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END
  FROM query_stats WHERE project_id = ? AND database_id = ? AND id = ?

-- name: member-baseline-activity
SELECT id, content_hash,
       CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END
  FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND node_source = ? AND timestamp <= ?
 ORDER BY timestamp DESC, id DESC LIMIT ?

-- name: member-baseline-query
SELECT id, content_hash,
       CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END
  FROM query_stats
 WHERE project_id = ? AND database_id = ? AND node_source = ? AND timestamp <= ?
 ORDER BY timestamp DESC, id DESC LIMIT ?

-- name: pool-members-max-activity
SELECT MAX(timestamp) FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND node_source = ?

-- name: pool-members-max-query
SELECT MAX(timestamp) FROM query_stats
 WHERE project_id = ? AND database_id = ? AND node_source = ?

-- name: pool-members-activity
SELECT timestamp, content_hash, schema_ref_hash,
       CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END,
       CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.pool') END
  FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND node_source = ?
   AND timestamp >= ?
 ORDER BY timestamp DESC, id DESC LIMIT ?

-- name: pool-members-query
SELECT timestamp, content_hash, schema_ref_hash,
       CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END,
       CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.pool') END
  FROM query_stats
 WHERE project_id = ? AND database_id = ? AND node_source = ?
   AND timestamp >= ?
 ORDER BY timestamp DESC, id DESC LIMIT ?

-- name: activity-members
SELECT id, CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END
  FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND node_source = ?
   AND timestamp >= ? AND timestamp <= ?
 ORDER BY timestamp DESC, id DESC LIMIT ?
