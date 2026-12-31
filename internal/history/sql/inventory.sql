-- name: stream-span-schema
SELECT COUNT(*),
       SUM(CASE WHEN timestamp GLOB ? THEN 0 ELSE 1 END),
       MIN(CASE WHEN timestamp GLOB ? THEN timestamp END),
       MAX(CASE WHEN timestamp GLOB ? THEN timestamp END),
       0
  FROM snapshots
 WHERE project_id = ? AND database_id = ?

-- name: stream-span-planner
SELECT COUNT(*),
       SUM(CASE WHEN timestamp GLOB ? THEN 0 ELSE 1 END),
       MIN(CASE WHEN timestamp GLOB ? THEN timestamp END),
       MAX(CASE WHEN timestamp GLOB ? THEN timestamp END),
       0
  FROM planner_stats
 WHERE project_id = ? AND database_id = ?

-- name: stream-span-activity
SELECT COUNT(*),
       SUM(CASE WHEN timestamp GLOB ? THEN 0 ELSE 1 END),
       MIN(CASE WHEN timestamp GLOB ? THEN timestamp END),
       MAX(CASE WHEN timestamp GLOB ? THEN timestamp END),
       COUNT(DISTINCT node_source)
  FROM activity_stats
 WHERE project_id = ? AND database_id = ?

-- name: stream-span-query
SELECT COUNT(*),
       SUM(CASE WHEN timestamp GLOB ? THEN 0 ELSE 1 END),
       MIN(CASE WHEN timestamp GLOB ? THEN timestamp END),
       MAX(CASE WHEN timestamp GLOB ? THEN timestamp END),
       COUNT(DISTINCT node_source)
  FROM query_stats
 WHERE project_id = ? AND database_id = ?

-- name: last-attempts
SELECT stream, MAX(CASE WHEN attempted_at GLOB ? THEN attempted_at END)
  FROM capture_attempts
 WHERE project_id = ? AND database_id = ?
 GROUP BY stream

-- name: latest-database-name
SELECT database_name FROM snapshots
 WHERE project_id = ? AND database_id = ?
 ORDER BY timestamp DESC, id DESC LIMIT 1
