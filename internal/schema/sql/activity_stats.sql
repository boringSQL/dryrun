-- name: fetch-activity-tables
SELECT s.schemaname                          AS schema_name,
       s.relname                             AS table_name,
       COALESCE(s.seq_scan, 0)::int8         AS seq_scan,
       COALESCE(s.seq_tup_read, 0)::int8     AS seq_tup_read,
       COALESCE(s.idx_scan, 0)::int8         AS idx_scan,
       COALESCE(s.idx_tup_fetch, 0)::int8    AS idx_tup_fetch,
       COALESCE(s.n_tup_ins, 0)::int8        AS n_tup_ins,
       COALESCE(s.n_tup_upd, 0)::int8        AS n_tup_upd,
       COALESCE(s.n_tup_del, 0)::int8        AS n_tup_del,
       COALESCE(s.n_tup_hot_upd, 0)::int8    AS n_tup_hot_upd,
       COALESCE(s.n_live_tup, 0)::int8       AS n_live_tup,
       COALESCE(s.n_dead_tup, 0)::int8       AS n_dead_tup,
       COALESCE(s.n_mod_since_analyze, 0)::int8 AS n_mod_since_analyze,
       s.last_vacuum                          AS last_vacuum,
       s.last_autovacuum                      AS last_autovacuum,
       s.last_analyze                         AS last_analyze,
       s.last_autoanalyze                     AS last_autoanalyze,
       COALESCE(s.vacuum_count, 0)::int8      AS vacuum_count,
       COALESCE(s.autovacuum_count, 0)::int8  AS autovacuum_count,
       COALESCE(s.analyze_count, 0)::int8     AS analyze_count,
       COALESCE(s.autoanalyze_count, 0)::int8 AS autoanalyze_count
  FROM pg_catalog.pg_stat_user_tables s
 WHERE s.schemaname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
 ORDER BY s.schemaname, s.relname

-- name: fetch-activity-indexes
SELECT s.schemaname                       AS schema_name,
       s.relname                          AS table_name,
       s.indexrelname                     AS index_name,
       COALESCE(s.idx_scan, 0)::int8      AS idx_scan,
       COALESCE(s.idx_tup_read, 0)::int8  AS idx_tup_read,
       COALESCE(s.idx_tup_fetch, 0)::int8 AS idx_tup_fetch
  FROM pg_catalog.pg_stat_user_indexes s
 WHERE s.schemaname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
 ORDER BY s.schemaname, s.relname, s.indexrelname

-- name: fetch-node-identity
-- pg_stat_replication is primary-side; pg_is_in_recovery() distinguishes role
-- cluster_name / inet_server_addr() are the server-side fallback node name (see CaptureNodeIdentity);
-- both can be empty (cluster_name unset by default, inet_server_addr() NULL over a Unix socket).
SELECT pg_catalog.pg_is_in_recovery()                     AS is_standby,
       version()                                          AS pg_version,
       COALESCE(current_setting('cluster_name', true), '') AS cluster_name,
       COALESCE(host(pg_catalog.inet_server_addr()), '')   AS server_addr,
       pg_catalog.pg_postmaster_start_time()              AS postmaster_start_time,
       now()                                              AS server_now

-- name: fetch-database-stats
SELECT d.deadlocks,
       d.temp_files,
       d.temp_bytes,
       d.xact_commit,
       d.xact_rollback,
       d.blks_hit,
       d.blks_read,
       d.conflicts,
       d.checksum_failures,
       d.stats_reset
  FROM pg_catalog.pg_stat_database d
 WHERE d.datname = current_database()

-- name: fetch-replication-slots
-- wal_status/safe_wal_size are PG13+, so no probe; safe_wal_size is still NULL
-- under the default max_slot_wal_keep_size.
SELECT slot_name, slot_type, active, wal_status, safe_wal_size
  FROM pg_catalog.pg_replication_slots
 ORDER BY slot_name

-- name: fetch-has-pg-stat-checkpointer
-- PG17 split checkpoint counters out of pg_stat_bgwriter into their own view.
SELECT to_regclass('pg_catalog.pg_stat_checkpointer') IS NOT NULL

-- name: fetch-replication-peers
SELECT COALESCE(application_name, '') AS application_name,
       client_addr::text,
       state,
       sync_state,
       sent_lsn::text,
       write_lsn::text,
       flush_lsn::text,
       replay_lsn::text,
       pg_catalog.pg_wal_lsn_diff(
           CASE WHEN pg_catalog.pg_is_in_recovery()
                THEN pg_catalog.pg_last_wal_receive_lsn()
                ELSE pg_catalog.pg_current_wal_lsn()
           END,
           replay_lsn)::int8 AS replay_lag_bytes,
       EXTRACT(EPOCH FROM write_lag)::float8 * 1000 AS write_lag_ms,
       EXTRACT(EPOCH FROM flush_lag)::float8 * 1000 AS flush_lag_ms,
       EXTRACT(EPOCH FROM replay_lag)::float8 * 1000 AS replay_lag_ms
  FROM pg_catalog.pg_stat_replication
 ORDER BY application_name COLLATE "C", client_addr::text COLLATE "C", state COLLATE "C"

-- name: fetch-wal-stats
SELECT w.wal_records,
       w.wal_fpi,
       w.wal_bytes::int8 AS wal_bytes,
       w.wal_buffers_full,
       w.stats_reset,
       (pg_catalog.to_jsonb(w) ->> 'wal_write')::int8 AS wal_write,
       (pg_catalog.to_jsonb(w) ->> 'wal_sync')::int8 AS wal_sync,
       (pg_catalog.to_jsonb(w) ->> 'wal_write_time')::float8 AS wal_write_time,
       (pg_catalog.to_jsonb(w) ->> 'wal_sync_time')::float8 AS wal_sync_time,
       (pg_catalog.to_jsonb(w) ->> 'wal_fpi_bytes')::int8 AS wal_fpi_bytes,
       (SELECT s.setting::boolean
          FROM pg_catalog.pg_settings s
         WHERE s.name = 'track_wal_io_timing') AS track_wal_io_timing,
       (SELECT s.setting
          FROM pg_catalog.pg_settings s
         WHERE s.name = 'wal_sync_method') AS wal_sync_method
  FROM pg_catalog.pg_stat_wal w

-- name: fetch-bgwriter-stats
SELECT b.buffers_clean,
       b.maxwritten_clean,
       b.buffers_alloc,
       b.stats_reset,
       (pg_catalog.to_jsonb(b) ->> 'buffers_backend')::int8 AS buffers_backend,
       (pg_catalog.to_jsonb(b) ->> 'buffers_backend_fsync')::int8 AS buffers_backend_fsync
  FROM pg_catalog.pg_stat_bgwriter b

-- name: fetch-has-pg-stat-io
SELECT to_regclass('pg_catalog.pg_stat_io') IS NOT NULL

-- name: fetch-io-stats
SELECT COALESCE(
         pg_catalog.jsonb_agg(pg_catalog.to_jsonb(i) - 'stats_reset'
                              ORDER BY i.backend_type COLLATE "C",
                                       i.object COLLATE "C",
                                       i.context COLLATE "C"),
         '[]'::jsonb
       )::text AS rows,
       (SELECT max(i.stats_reset) FROM pg_catalog.pg_stat_io i) AS stats_reset,
       (SELECT s.setting::boolean
          FROM pg_catalog.pg_settings s
         WHERE s.name = 'track_io_timing') AS track_io_timing
  FROM pg_catalog.pg_stat_io i
 WHERE EXISTS (SELECT 1
                 FROM pg_catalog.jsonb_each_text(pg_catalog.to_jsonb(i)
                       - 'backend_type' - 'object' - 'context' - 'stats_reset' - 'op_bytes') kv
                WHERE kv.value <> '0')

-- name: fetch-checkpointer-stats-pg17
SELECT c.num_timed,
       c.num_requested,
       c.stats_reset,
       c.write_time AS checkpoint_write_time,
       c.sync_time AS checkpoint_sync_time,
       c.buffers_written AS buffers_checkpoint,
       c.restartpoints_timed,
       c.restartpoints_req,
       c.restartpoints_done,
       (pg_catalog.to_jsonb(c) ->> 'num_done')::int8 AS num_done,
       (pg_catalog.to_jsonb(c) ->> 'slru_written')::int8 AS slru_written
  FROM pg_catalog.pg_stat_checkpointer c

-- name: fetch-legacy-bgwriter-and-checkpointer
SELECT b.buffers_clean,
       b.maxwritten_clean,
       b.buffers_alloc,
       b.stats_reset,
       b.buffers_backend,
       b.buffers_backend_fsync,
       b.checkpoints_timed,
       b.checkpoints_req,
       b.checkpoint_write_time,
       b.checkpoint_sync_time,
       b.buffers_checkpoint
  FROM pg_catalog.pg_stat_bgwriter b

-- name: fetch-xmin-holders
-- Cluster-wide: an xid in any database holds the horizon. Per backend only the
-- older of backend_xid / backend_xmin counts (tie: xid). pid <> pg_backend_pid():
-- the capture transaction is REPEATABLE READ and always holds an xmin itself.
-- inactive_since is PG17+; to_jsonb reads it as NULL where the column is absent,
-- so this needs no version gate.
SELECT kind, source, xmin_val AS xmin, xmin_age AS age, pid,
       COALESCE(database, '') AS database, COALESCE(usename, '') AS usename,
       COALESCE(application_name, '') AS application_name, COALESCE(state, '') AS state,
       COALESCE(type, '') AS type, COALESCE(name, '') AS name, since
  FROM (
    SELECT 'backend' AS kind, h.src AS source,
           h.x::text::int8 AS xmin_val, h.xmin_age::int8 AS xmin_age,
           a.pid::int8 AS pid, a.datname::text AS database, a.usename::text AS usename,
           a.application_name, a.state, a.backend_type AS type, NULL::text AS name,
           a.xact_start AS since
      FROM pg_catalog.pg_stat_activity a
     CROSS JOIN LATERAL (
           SELECT v.src, v.x, pg_catalog.age(v.x) AS xmin_age
             FROM (VALUES ('backend_xid', a.backend_xid),
                          ('backend_xmin', a.backend_xmin)) AS v(src, x)
            WHERE v.x IS NOT NULL
            ORDER BY pg_catalog.age(v.x) DESC, v.src
            LIMIT 1) h
     WHERE a.pid <> pg_catalog.pg_backend_pid()
    UNION ALL
    SELECT 'prepared', 'prepared_xid',
           p.transaction::text::int8, pg_catalog.age(p.transaction)::int8,
           NULL, p.database::text, p.owner::text, NULL, NULL, NULL, p.gid, p.prepared
      FROM pg_catalog.pg_prepared_xacts p
    UNION ALL
    SELECT 'slot', 'slot_xmin', s.xmin::text::int8, pg_catalog.age(s.xmin)::int8,
           NULL, s.database::text, NULL, NULL,
           CASE WHEN s.active THEN 'active' ELSE 'inactive' END, s.slot_type,
           s.slot_name::text,
           (pg_catalog.to_jsonb(s) ->> 'inactive_since')::timestamptz
      FROM pg_catalog.pg_replication_slots s
     WHERE s.xmin IS NOT NULL
  ) c
 ORDER BY xmin_age DESC, kind, pid, name
 LIMIT 10
