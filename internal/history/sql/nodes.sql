-- name: fingerprint-window
SELECT started, addr, pool FROM (
   SELECT ts, id, 0 AS stream, started, addr, pool FROM (
     SELECT timestamp AS ts, id,
            CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END AS started,
            CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.server_addr') END AS addr,
            CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.pool') END AS pool
       FROM activity_stats
      WHERE project_id = ? AND database_id = ? AND node_source = ? AND timestamp >= ?
        AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END IS NOT NULL
      ORDER BY timestamp DESC, id DESC LIMIT ?
   )
   UNION ALL
   SELECT ts, id, 1, started, addr, pool FROM (
     SELECT timestamp AS ts, id,
            CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END AS started,
            CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.server_addr') END AS addr,
            CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.pool') END AS pool
       FROM query_stats
      WHERE project_id = ? AND database_id = ? AND node_source = ? AND timestamp >= ?
        AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END IS NOT NULL
      ORDER BY timestamp DESC, id DESC LIMIT ?
   )
 ) WHERE started IS NOT NULL
 ORDER BY ts DESC, stream ASC, id DESC LIMIT ?

-- name: fingerprint-window-bounded
SELECT started, addr, pool FROM (
   SELECT ts, id, 0 AS stream, started, addr, pool FROM (
     SELECT timestamp AS ts, id,
            CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END AS started,
            CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.server_addr') END AS addr,
            CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.pool') END AS pool
       FROM activity_stats
      WHERE project_id = ? AND database_id = ? AND node_source = ? AND timestamp >= ? AND timestamp <= ?
        AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END IS NOT NULL
      ORDER BY timestamp DESC, id DESC LIMIT ?
   )
   UNION ALL
   SELECT ts, id, 1, started, addr, pool FROM (
     SELECT timestamp AS ts, id,
            CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END AS started,
            CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.server_addr') END AS addr,
            CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.pool') END AS pool
       FROM query_stats
      WHERE project_id = ? AND database_id = ? AND node_source = ? AND timestamp >= ? AND timestamp <= ?
        AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.postmaster_start_time') END IS NOT NULL
      ORDER BY timestamp DESC, id DESC LIMIT ?
   )
 ) WHERE started IS NOT NULL
 ORDER BY ts DESC, stream ASC, id DESC LIMIT ?

-- name: counter-regressions
SELECT timestamp, content_hash, payload_json FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND node_source = ?
 ORDER BY timestamp ASC, id ASC

-- name: last-capture-schema
SELECT timestamp FROM snapshots
 WHERE project_id = ? AND database_id = ? AND captured_locally = 1
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: last-capture-planner
SELECT timestamp FROM planner_stats
 WHERE project_id = ? AND database_id = ? AND captured_locally = 1
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: last-capture-activity
SELECT timestamp FROM activity_stats
 WHERE project_id = ? AND database_id = ? AND captured_locally = 1 AND node_source = ?
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: last-capture-query
SELECT timestamp FROM query_stats
 WHERE project_id = ? AND database_id = ? AND captured_locally = 1 AND node_source = ?
 ORDER BY timestamp DESC, id DESC LIMIT 1

-- name: aggregate-nodes-activity
SELECT g.node_source, g.n, g.last, g.orphans, g.primaries, g.standbys,
       CASE WHEN json_valid(newest.payload_json) THEN json_extract(newest.payload_json, '$.node.pg_version') END
  FROM (SELECT node_source,
               COUNT(*) AS n,
               MAX(timestamp) AS last,
               SUM(CASE WHEN schema_ref_hash = '' THEN 1 ELSE 0 END) AS orphans,
               SUM(CASE WHEN CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.is_standby') END = 0 THEN 1 ELSE 0 END) AS primaries,
               SUM(CASE WHEN CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.is_standby') END = 1 THEN 1 ELSE 0 END) AS standbys
          FROM activity_stats
         WHERE project_id = ? AND database_id = ?
         GROUP BY node_source) AS g
  JOIN activity_stats AS newest
    ON newest.id = (SELECT id FROM activity_stats
                     WHERE project_id = ? AND database_id = ?
                       AND node_source = g.node_source
                     ORDER BY timestamp DESC, id DESC LIMIT 1)

-- name: aggregate-nodes-query
SELECT g.node_source, g.n, g.last, g.orphans, g.primaries, g.standbys,
       CASE WHEN json_valid(newest.payload_json) THEN json_extract(newest.payload_json, '$.node.pg_version') END
  FROM (SELECT node_source,
               COUNT(*) AS n,
               MAX(timestamp) AS last,
               SUM(CASE WHEN schema_ref_hash = '' THEN 1 ELSE 0 END) AS orphans,
               SUM(CASE WHEN CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.is_standby') END = 0 THEN 1 ELSE 0 END) AS primaries,
               SUM(CASE WHEN CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.is_standby') END = 1 THEN 1 ELSE 0 END) AS standbys
          FROM query_stats
         WHERE project_id = ? AND database_id = ?
         GROUP BY node_source) AS g
  JOIN query_stats AS newest
    ON newest.id = (SELECT id FROM query_stats
                     WHERE project_id = ? AND database_id = ?
                       AND node_source = g.node_source
                     ORDER BY timestamp DESC, id DESC LIMIT 1)

-- name: latest-node-role
SELECT standby FROM (
   SELECT timestamp AS ts, id, 0 AS stream,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.is_standby') END AS standby
     FROM activity_stats WHERE project_id = ? AND database_id = ? AND node_source = ?
   UNION ALL
   SELECT timestamp, id, 1,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.node.is_standby') END
     FROM query_stats WHERE project_id = ? AND database_id = ? AND node_source = ?
 ) ORDER BY ts DESC, stream ASC, id DESC LIMIT 1
