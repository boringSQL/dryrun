-- name: upsert-capture-attempt
INSERT INTO capture_attempts (project_id, database_id, node_label, stream, attempted_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT(project_id, database_id, node_label, stream)
DO UPDATE SET attempted_at = excluded.attempted_at
WHERE excluded.attempted_at > capture_attempts.attempted_at

-- name: get-capture-attempt
SELECT attempted_at FROM capture_attempts
WHERE project_id = ? AND database_id = ? AND node_label = ? AND stream = ?
