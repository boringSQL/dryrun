-- name: list-schema
SELECT id, db_url_hash AS db_url_hash, timestamp, content_hash, database_name AS database_name,
       content_hash AS schema_ref_hash, '' AS node_source, project_id, database_id,
       CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.dependencies_hash') END AS dependencies_hash,
       CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.timestamp') END AS payload_timestamp
  FROM snapshots
 WHERE project_id = ? AND database_id = ? AND timestamp >= ? AND timestamp < ?
 ORDER BY timestamp DESC, id DESC

-- name: list-planner
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, '' AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM planner_stats
 WHERE project_id = ? AND database_id = ? AND timestamp >= ? AND timestamp < ?
 ORDER BY timestamp DESC, id DESC

-- name: list-activity
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, node_source AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND timestamp >= ? AND timestamp < ?
 ORDER BY timestamp DESC, id DESC

-- name: list-activity-node
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, node_source AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND node_source = ? AND timestamp >= ? AND timestamp < ?
 ORDER BY timestamp DESC, id DESC

-- name: list-query
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, node_source AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM query_stats
 WHERE project_id = ? AND database_id = ? AND timestamp >= ? AND timestamp < ?
 ORDER BY timestamp DESC, id DESC

-- name: list-query-node
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, node_source AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM query_stats
 WHERE project_id = ? AND database_id = ? AND node_source = ? AND timestamp >= ? AND timestamp < ?
 ORDER BY timestamp DESC, id DESC

-- name: latest-summary-schema
SELECT id, db_url_hash AS db_url_hash, timestamp, content_hash, database_name AS database_name,
       content_hash AS schema_ref_hash, '' AS node_source, project_id, database_id,
       CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.dependencies_hash') END AS dependencies_hash,
       CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.timestamp') END AS payload_timestamp
  FROM snapshots
 WHERE project_id = ? AND database_id = ?
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: latest-summary-planner
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, '' AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM planner_stats
 WHERE project_id = ? AND database_id = ?
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: latest-summary-activity
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, node_source AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM activity_stats
 WHERE project_id = ? AND database_id = ?
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: latest-summary-activity-node
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, node_source AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND node_source = ?
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: latest-summary-query
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, node_source AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM query_stats
 WHERE project_id = ? AND database_id = ?
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: latest-summary-query-node
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, node_source AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM query_stats
 WHERE project_id = ? AND database_id = ? AND node_source = ?
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: resolve-prefix-schema
SELECT id, db_url_hash AS db_url_hash, timestamp, content_hash, database_name AS database_name,
       content_hash AS schema_ref_hash, '' AS node_source, project_id, database_id,
       CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.dependencies_hash') END AS dependencies_hash,
       CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.timestamp') END AS payload_timestamp
  FROM snapshots
 WHERE project_id = ? AND database_id = ? AND content_hash LIKE ? ESCAPE '\'
 ORDER BY timestamp DESC, id DESC

-- name: resolve-prefix-planner
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, '' AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM planner_stats
 WHERE project_id = ? AND database_id = ? AND content_hash LIKE ? ESCAPE '\'
 ORDER BY timestamp DESC, id DESC

-- name: resolve-prefix-activity
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, node_source AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND content_hash LIKE ? ESCAPE '\'
 ORDER BY timestamp DESC, id DESC

-- name: resolve-prefix-query
SELECT id, '' AS db_url_hash, timestamp, content_hash, '' AS database_name,
       schema_ref_hash AS schema_ref_hash, node_source AS node_source, project_id, database_id,
       NULL AS dependencies_hash, NULL AS payload_timestamp
  FROM query_stats
 WHERE project_id = ? AND database_id = ? AND content_hash LIKE ? ESCAPE '\'
 ORDER BY timestamp DESC, id DESC

-- name: ref-latest-schema
SELECT snapshot_json FROM snapshots WHERE project_id = ? AND database_id = ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-at-schema
SELECT snapshot_json FROM snapshots WHERE project_id = ? AND database_id = ? AND timestamp <= ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-hash-schema
SELECT snapshot_json FROM snapshots WHERE project_id = ? AND database_id = ? AND content_hash = ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-index-schema
SELECT snapshot_json FROM snapshots WHERE project_id = ? AND database_id = ? ORDER BY timestamp DESC, id DESC LIMIT 1 OFFSET ?

-- name: ref-prefix-schema
SELECT DISTINCT content_hash FROM snapshots WHERE project_id = ? AND database_id = ? AND content_hash LIKE ? ESCAPE '\' LIMIT 2

-- name: ref-latest-planner
SELECT payload_json FROM planner_stats WHERE project_id = ? AND database_id = ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-at-planner
SELECT payload_json FROM planner_stats WHERE project_id = ? AND database_id = ? AND timestamp <= ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-hash-planner
SELECT payload_json FROM planner_stats WHERE project_id = ? AND database_id = ? AND content_hash = ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-index-planner
SELECT payload_json FROM planner_stats WHERE project_id = ? AND database_id = ? ORDER BY timestamp DESC, id DESC LIMIT 1 OFFSET ?

-- name: ref-prefix-planner
SELECT DISTINCT content_hash FROM planner_stats WHERE project_id = ? AND database_id = ? AND content_hash LIKE ? ESCAPE '\' LIMIT 2

-- name: ref-latest-activity
SELECT payload_json FROM activity_stats WHERE project_id = ? AND database_id = ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-at-activity
SELECT payload_json FROM activity_stats WHERE project_id = ? AND database_id = ? AND timestamp <= ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-hash-activity
SELECT payload_json FROM activity_stats WHERE project_id = ? AND database_id = ? AND content_hash = ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-index-activity
SELECT payload_json FROM activity_stats WHERE project_id = ? AND database_id = ? ORDER BY timestamp DESC, id DESC LIMIT 1 OFFSET ?

-- name: ref-prefix-activity
SELECT DISTINCT content_hash FROM activity_stats WHERE project_id = ? AND database_id = ? AND content_hash LIKE ? ESCAPE '\' LIMIT 2

-- name: ref-latest-activity-node
SELECT payload_json FROM activity_stats WHERE project_id = ? AND database_id = ? AND node_source = ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-at-activity-node
SELECT payload_json FROM activity_stats WHERE project_id = ? AND database_id = ? AND node_source = ? AND timestamp <= ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-hash-activity-node
SELECT payload_json FROM activity_stats WHERE project_id = ? AND database_id = ? AND node_source = ? AND content_hash = ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-index-activity-node
SELECT payload_json FROM activity_stats WHERE project_id = ? AND database_id = ? AND node_source = ? ORDER BY timestamp DESC, id DESC LIMIT 1 OFFSET ?

-- name: ref-prefix-activity-node
SELECT DISTINCT content_hash FROM activity_stats WHERE project_id = ? AND database_id = ? AND node_source = ? AND content_hash LIKE ? ESCAPE '\' LIMIT 2

-- name: ref-latest-query
SELECT payload_json FROM query_stats WHERE project_id = ? AND database_id = ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-at-query
SELECT payload_json FROM query_stats WHERE project_id = ? AND database_id = ? AND timestamp <= ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-hash-query
SELECT payload_json FROM query_stats WHERE project_id = ? AND database_id = ? AND content_hash = ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-index-query
SELECT payload_json FROM query_stats WHERE project_id = ? AND database_id = ? ORDER BY timestamp DESC, id DESC LIMIT 1 OFFSET ?

-- name: ref-prefix-query
SELECT DISTINCT content_hash FROM query_stats WHERE project_id = ? AND database_id = ? AND content_hash LIKE ? ESCAPE '\' LIMIT 2

-- name: ref-latest-query-node
SELECT payload_json FROM query_stats WHERE project_id = ? AND database_id = ? AND node_source = ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-at-query-node
SELECT payload_json FROM query_stats WHERE project_id = ? AND database_id = ? AND node_source = ? AND timestamp <= ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-hash-query-node
SELECT payload_json FROM query_stats WHERE project_id = ? AND database_id = ? AND node_source = ? AND content_hash = ? ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: ref-index-query-node
SELECT payload_json FROM query_stats WHERE project_id = ? AND database_id = ? AND node_source = ? ORDER BY timestamp DESC, id DESC LIMIT 1 OFFSET ?

-- name: ref-prefix-query-node
SELECT DISTINCT content_hash FROM query_stats WHERE project_id = ? AND database_id = ? AND node_source = ? AND content_hash LIKE ? ESCAPE '\' LIMIT 2

-- name: put-schema-read-latest
SELECT id, content_hash FROM snapshots
 WHERE project_id = ? AND database_id = ?
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: put-schema-update
UPDATE snapshots SET snapshot_json = ?, database_name = ? WHERE id = ? AND content_hash = ?

-- name: put-schema-insert
INSERT INTO snapshots (db_url_hash, timestamp, content_hash, database_name,
                       snapshot_json, project_id, database_id, captured_locally)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)

-- name: can-refresh-schema-payload
SELECT CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.timestamp') END,
       CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.format_version') END,
       CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.system_identifier') END,
       CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.dependencies_hash') END
  FROM snapshots WHERE id = ?

-- name: dependencies-changed
SELECT CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.dependencies_hash') END
  FROM snapshots WHERE id = ?

-- name: stored-dependencies
SELECT CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.dependencies') END,
       CASE WHEN json_valid(snapshot_json) THEN json_extract(snapshot_json, '$.dependencies_hash') END
  FROM snapshots WHERE id = ?

-- name: get-schema-by-id
SELECT snapshot_json FROM snapshots WHERE project_id = ? AND database_id = ? AND id = ?

-- name: schema-by-exact-hash
SELECT snapshot_json FROM snapshots
 WHERE project_id = ? AND database_id = ? AND content_hash = ?
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: schema-by-exact-hash-at
SELECT snapshot_json FROM snapshots
 WHERE project_id = ? AND database_id = ? AND content_hash = ? AND timestamp <= ?
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: schema-by-exact-hash-oldest
SELECT snapshot_json FROM snapshots
 WHERE project_id = ? AND database_id = ? AND content_hash = ?
 ORDER BY timestamp ASC, id ASC LIMIT 1

-- name: list-keys
SELECT DISTINCT project_id, database_id FROM snapshots
 WHERE project_id IS NOT NULL AND database_id IS NOT NULL
 ORDER BY project_id, database_id

-- name: count-cascade-planner
SELECT COUNT(*) FROM planner_stats
 WHERE project_id = ? AND database_id = ? AND schema_ref_hash = ?

-- name: count-cascade-activity
SELECT COUNT(*) FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND schema_ref_hash = ?

-- name: count-cascade-query
SELECT COUNT(*) FROM query_stats
 WHERE project_id = ? AND database_id = ? AND schema_ref_hash = ?

-- name: count-twins-schema
SELECT COUNT(*) FROM snapshots
 WHERE project_id = ? AND database_id = ? AND content_hash = ?

-- name: count-twins-planner
SELECT COUNT(*) FROM planner_stats
 WHERE project_id = ? AND database_id = ? AND content_hash = ?

-- name: count-twins-activity
SELECT COUNT(*) FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND content_hash = ? AND node_source = ?

-- name: count-twins-query
SELECT COUNT(*) FROM query_stats
 WHERE project_id = ? AND database_id = ? AND content_hash = ? AND node_source = ?

-- name: delete-row-planner
DELETE FROM planner_stats WHERE id = ? AND project_id = ? AND database_id = ?

-- name: delete-row-activity
DELETE FROM activity_stats WHERE id = ? AND project_id = ? AND database_id = ?

-- name: delete-row-query
DELETE FROM query_stats WHERE id = ? AND project_id = ? AND database_id = ?

-- name: delete-schema-row-returning-hash
DELETE FROM snapshots WHERE id = ? AND project_id = ? AND database_id = ?
 RETURNING content_hash

-- name: count-schema-twins
SELECT COUNT(*) FROM snapshots
 WHERE project_id = ? AND database_id = ? AND content_hash = ?

-- name: delete-cascade-planner
DELETE FROM planner_stats
 WHERE project_id = ? AND database_id = ? AND schema_ref_hash = ?

-- name: delete-cascade-activity
DELETE FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND schema_ref_hash = ?

-- name: delete-cascade-query
DELETE FROM query_stats
 WHERE project_id = ? AND database_id = ? AND schema_ref_hash = ?

-- name: list-kinds-count-schema
SELECT COUNT(*) FROM snapshots WHERE project_id = ? AND database_id = ?

-- name: list-kinds-count-planner
SELECT COUNT(*) FROM planner_stats WHERE project_id = ? AND database_id = ?

-- name: list-kinds-nodes-activity
SELECT DISTINCT node_source FROM activity_stats
 WHERE project_id = ? AND database_id = ? ORDER BY node_source

-- name: list-kinds-nodes-query
SELECT DISTINCT node_source FROM query_stats
 WHERE project_id = ? AND database_id = ? ORDER BY node_source
