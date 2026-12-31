-- name: pragma-journal-mode-wal
PRAGMA journal_mode = WAL

-- name: pragma-journal-mode
PRAGMA journal_mode

-- name: foreign-store-snapshots
SELECT name FROM sqlite_master WHERE type='table' AND name='snapshots'

-- name: pragma-table-info-snapshots
PRAGMA table_info(snapshots)

-- name: pragma-user-version
PRAGMA user_version

-- name: pragma-set-user-version
PRAGMA user_version = 6

-- name: migrate-schema
CREATE TABLE IF NOT EXISTS snapshots (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    db_url_hash   TEXT NOT NULL,
    timestamp     TEXT NOT NULL,
    content_hash  TEXT NOT NULL,
    database_name TEXT NOT NULL,
    snapshot_json TEXT NOT NULL,
    project_id    TEXT,
    database_id   TEXT,
    captured_locally INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_snapshots_content_hash
    ON snapshots(content_hash);
CREATE INDEX IF NOT EXISTS snapshots_by_key_taken_at
    ON snapshots(project_id, database_id, timestamp DESC);
CREATE TABLE IF NOT EXISTS planner_stats (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id      TEXT,
    database_id     TEXT,
    schema_ref_hash TEXT NOT NULL,
    content_hash    TEXT NOT NULL,
    timestamp       TEXT NOT NULL,
    payload_json    TEXT NOT NULL,
    captured_locally INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS planner_stats_by_key_taken_at
    ON planner_stats(project_id, database_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS planner_stats_by_schema_ref
    ON planner_stats(schema_ref_hash);
CREATE TABLE IF NOT EXISTS activity_stats (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id      TEXT,
    database_id     TEXT,
    schema_ref_hash TEXT NOT NULL,
    content_hash    TEXT NOT NULL,
    node_source     TEXT NOT NULL,
    timestamp       TEXT NOT NULL,
    payload_json    TEXT NOT NULL,
    captured_locally INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS activity_stats_by_key_taken_at
    ON activity_stats(project_id, database_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS activity_stats_by_schema_ref
    ON activity_stats(schema_ref_hash, node_source, timestamp DESC);
CREATE TABLE IF NOT EXISTS query_stats (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id      TEXT,
    database_id     TEXT,
    schema_ref_hash TEXT NOT NULL,
    content_hash    TEXT NOT NULL,
    node_source     TEXT NOT NULL,
    timestamp       TEXT NOT NULL,
    payload_json    TEXT NOT NULL,
    captured_locally INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS query_stats_by_key_taken_at
    ON query_stats(project_id, database_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS query_stats_by_schema_ref
    ON query_stats(schema_ref_hash, node_source, timestamp DESC);
CREATE TABLE IF NOT EXISTS capture_attempts (
    project_id   TEXT NOT NULL,
    database_id  TEXT NOT NULL,
    node_label   TEXT NOT NULL,
    stream       TEXT NOT NULL,
    attempted_at TEXT NOT NULL,
    PRIMARY KEY (project_id, database_id, node_label, stream)
);
CREATE TABLE IF NOT EXISTS stream_summaries (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id      TEXT NOT NULL,
    database_id     TEXT NOT NULL,
    kind            TEXT NOT NULL,
    node_label      TEXT NOT NULL DEFAULT '',
    schema_ref_hash TEXT NOT NULL,
    content_hash    TEXT NOT NULL,
    taken_at        TEXT NOT NULL,
    source_at       TEXT NOT NULL,
    summary_version INTEGER NOT NULL,
    computed_at     TEXT NOT NULL,
    summary_json    TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS stream_summaries_by_row
    ON stream_summaries(project_id, database_id, kind, node_label, content_hash);
CREATE INDEX IF NOT EXISTS stream_summaries_by_key_taken_at
    ON stream_summaries(project_id, database_id, taken_at);

-- name: migrate-add-column-snapshots-project-id
ALTER TABLE snapshots ADD COLUMN project_id TEXT

-- name: migrate-add-column-snapshots-database-id
ALTER TABLE snapshots ADD COLUMN database_id TEXT

-- name: migrate-add-column-snapshots-captured-locally
ALTER TABLE snapshots ADD COLUMN captured_locally INTEGER NOT NULL DEFAULT 1

-- name: migrate-add-column-planner-stats-captured-locally
ALTER TABLE planner_stats ADD COLUMN captured_locally INTEGER NOT NULL DEFAULT 1

-- name: migrate-add-column-activity-stats-captured-locally
ALTER TABLE activity_stats ADD COLUMN captured_locally INTEGER NOT NULL DEFAULT 1

-- name: migrate-add-column-query-stats-captured-locally
ALTER TABLE query_stats ADD COLUMN captured_locally INTEGER NOT NULL DEFAULT 1

-- name: migrate-index-snapshots-db-url-hash
CREATE INDEX IF NOT EXISTS idx_snapshots_db_url_hash
    ON snapshots(db_url_hash, timestamp DESC)

-- name: migrate-dedupe-query-stats
DELETE FROM query_stats WHERE id IN (
    SELECT id FROM (
        SELECT id, ROW_NUMBER() OVER (
            PARTITION BY project_id, database_id, content_hash
            ORDER BY timestamp ASC, id ASC) AS rn
          FROM query_stats
         WHERE project_id IS NOT NULL AND database_id IS NOT NULL)
      WHERE rn > 1)

-- name: migrate-drop-pre-members-query-stats
DELETE FROM query_stats
 WHERE json_valid(payload_json)
   AND EXISTS (SELECT 1 FROM json_each(payload_json, '$.queries') e
                WHERE json_type(e.value) = 'object'
                  AND json_type(e.value, '$.members') IS NULL)

-- name: migrate-index-query-stats-content-key
CREATE UNIQUE INDEX IF NOT EXISTS query_stats_by_content_key
    ON query_stats(project_id, database_id, content_hash)

-- name: migrate-index-planner-stats-content-key
CREATE UNIQUE INDEX IF NOT EXISTS planner_stats_by_content_key
    ON planner_stats(project_id, database_id, content_hash)

-- name: migrate-index-activity-label
CREATE INDEX IF NOT EXISTS activity_stats_by_node_taken_at
    ON activity_stats(project_id, database_id, node_source, timestamp)

-- name: migrate-index-query-label
CREATE INDEX IF NOT EXISTS query_stats_by_node_taken_at
    ON query_stats(project_id, database_id, node_source, timestamp)

-- name: rebuild-planner-inspect-inline-unique
SELECT COUNT(*) FROM pragma_index_list('planner_stats') WHERE origin = 'u'

-- name: rebuild-planner-rename-old
ALTER TABLE planner_stats RENAME TO planner_stats_old

-- name: rebuild-planner-create-table
CREATE TABLE planner_stats (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id      TEXT,
    database_id     TEXT,
    schema_ref_hash TEXT NOT NULL,
    content_hash    TEXT NOT NULL,
    timestamp       TEXT NOT NULL,
    payload_json    TEXT NOT NULL,
    captured_locally INTEGER NOT NULL DEFAULT 1
)

-- name: rebuild-planner-create-content-index
CREATE UNIQUE INDEX planner_stats_by_content_key
   ON planner_stats(project_id, database_id, content_hash)

-- name: rebuild-planner-copy-rows
INSERT OR IGNORE INTO planner_stats
   (id, project_id, database_id, schema_ref_hash, content_hash, timestamp, payload_json, captured_locally)
 SELECT id, project_id, database_id, schema_ref_hash, content_hash, timestamp, payload_json, captured_locally
   FROM planner_stats_old
  ORDER BY timestamp ASC, id ASC

-- name: rebuild-planner-drop-old
DROP TABLE planner_stats_old

-- name: rebuild-planner-create-key-index
CREATE INDEX planner_stats_by_key_taken_at
   ON planner_stats(project_id, database_id, timestamp DESC)

-- name: rebuild-planner-create-schema-ref-index
CREATE INDEX planner_stats_by_schema_ref
   ON planner_stats(schema_ref_hash)
