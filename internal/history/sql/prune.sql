-- name: prune-node-measure-activity
SELECT COALESCE(SUM(LENGTH(payload_json)), 0) FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND timestamp < ?
 AND id NOT IN (SELECT id FROM activity_stats AS keep
 WHERE project_id = ? AND database_id = ?
 AND id = (SELECT id FROM activity_stats
 WHERE project_id = keep.project_id AND database_id = keep.database_id
 AND node_source = keep.node_source
 ORDER BY timestamp DESC, id DESC LIMIT 1))

-- name: prune-node-delete-activity
DELETE FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND timestamp < ?
 AND id NOT IN (SELECT id FROM activity_stats AS keep
 WHERE project_id = ? AND database_id = ?
 AND id = (SELECT id FROM activity_stats
 WHERE project_id = keep.project_id AND database_id = keep.database_id
 AND node_source = keep.node_source
 ORDER BY timestamp DESC, id DESC LIMIT 1))

-- name: prune-node-measure-query
SELECT COALESCE(SUM(LENGTH(payload_json)), 0) FROM query_stats
 WHERE project_id = ? AND database_id = ? AND timestamp < ?
 AND id NOT IN (SELECT id FROM query_stats AS keep
 WHERE project_id = ? AND database_id = ?
 AND id = (SELECT id FROM query_stats
 WHERE project_id = keep.project_id AND database_id = keep.database_id
 AND node_source = keep.node_source
 ORDER BY timestamp DESC, id DESC LIMIT 1))

-- name: prune-node-delete-query
DELETE FROM query_stats
 WHERE project_id = ? AND database_id = ? AND timestamp < ?
 AND id NOT IN (SELECT id FROM query_stats AS keep
 WHERE project_id = ? AND database_id = ?
 AND id = (SELECT id FROM query_stats
 WHERE project_id = keep.project_id AND database_id = keep.database_id
 AND node_source = keep.node_source
 ORDER BY timestamp DESC, id DESC LIMIT 1))

-- name: prune-planner-measure
SELECT COALESCE(SUM(LENGTH(payload_json)), 0) FROM planner_stats
 WHERE project_id = ? AND database_id = ? AND timestamp < ?
 AND id NOT IN (SELECT id FROM planner_stats
 WHERE project_id = ? AND database_id = ?
 ORDER BY timestamp DESC, id DESC LIMIT ?)

-- name: prune-planner-delete
DELETE FROM planner_stats
 WHERE project_id = ? AND database_id = ? AND timestamp < ?
 AND id NOT IN (SELECT id FROM planner_stats
 WHERE project_id = ? AND database_id = ?
 ORDER BY timestamp DESC, id DESC LIMIT ?)

-- name: prune-kept-hashes
SELECT content_hash FROM snapshots
  WHERE project_id = ? AND database_id = ?
    AND (timestamp >= ? OR id IN (SELECT id FROM snapshots
         WHERE project_id = ? AND database_id = ?
         ORDER BY timestamp DESC, id DESC LIMIT ?))

-- name: prune-referenced-planner
SELECT DISTINCT schema_ref_hash FROM planner_stats
 WHERE project_id = ? AND database_id = ?

-- name: prune-referenced-activity
SELECT DISTINCT schema_ref_hash FROM activity_stats
 WHERE project_id = ? AND database_id = ?

-- name: prune-referenced-query
SELECT DISTINCT schema_ref_hash FROM query_stats
 WHERE project_id = ? AND database_id = ?

-- name: prune-schema-candidates
SELECT id, content_hash, LENGTH(snapshot_json) FROM snapshots
  WHERE project_id = ? AND database_id = ? AND timestamp < ?
    AND id NOT IN (SELECT id FROM snapshots
         WHERE project_id = ? AND database_id = ?
         ORDER BY timestamp DESC, id DESC LIMIT ?)
  ORDER BY timestamp ASC, id ASC
