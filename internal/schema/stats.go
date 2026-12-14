package schema

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/boringsql/qshape"
	"github.com/boringsql/qshape/tags"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var (
	// not installed, not preloaded, or off search_path; callers should skip, not fail the snapshot
	ErrQueryStatsUnavailable = errors.New("pg_stat_statements extension not available")
)

// Sizing + per-column pg_stats; schema_ref ties it back to a DDL snapshot
func CapturePlannerStats(ctx context.Context, pool Querier, schemaRefHash string) (*PlannerStatsSnapshot, error) {
	// Reference counters for ageing relfrozenxid/relminmxid offline.
	// xmax = next xid (pg_current_snapshot doesn't consume one, safe in our read tx).
	// mxid_age('1')+1 = next_multixact, avoiding superuser-gated pg_control_checkpoint;
	// cast before +1 since mxid_age is int4 and nears INT_MAX at wraparound.
	var (
		database                  string
		pgVersion                 string
		databaseXid, databaseMxid int64
		takenAt                   time.Time
	)
	if err := pool.QueryRow(ctx,
		"SELECT current_database(), "+
			"pg_catalog.pg_snapshot_xmax(pg_catalog.pg_current_snapshot())::text::int8, "+
			"(pg_catalog.mxid_age('1'::xid)::int8 + 1), "+
			"now(), version()",
	).Scan(&database, &databaseXid, &databaseMxid, &takenAt, &pgVersion); err != nil {
		return nil, fmt.Errorf("query snapshot reference counters: %w", err)
	}
	takenAt = takenAt.UTC()

	tables, err := fetchPlannerTableSizing(ctx, pool)
	if err != nil {
		return nil, fmt.Errorf("fetch table sizing: %w", err)
	}
	indexes, err := fetchPlannerIndexSizing(ctx, pool)
	if err != nil {
		return nil, fmt.Errorf("fetch index sizing: %w", err)
	}
	columns, err := fetchPlannerColumnStats(ctx, pool)
	if err != nil {
		return nil, fmt.Errorf("fetch column stats: %w", err)
	}
	extendedStats, err := fetchPlannerExtendedStats(ctx, pool)
	if err != nil {
		return nil, fmt.Errorf("fetch extended stats: %w", err)
	}
	gucs, err := fetchGUCs(ctx, pool)
	if err != nil {
		return nil, fmt.Errorf("fetch gucs: %w", err)
	}

	snap := &PlannerStatsSnapshot{
		FormatVersion: FormatVersion,
		SchemaRefHash: schemaRefHash,
		Database:      database,
		Timestamp:     takenAt,
		PgVersion:     pgVersion,
		DatabaseXid:   databaseXid,
		DatabaseMxid:  databaseMxid,
		Tables:        tables,
		Indexes:       indexes,
		Columns:       columns,
		ExtendedStats: extendedStats,
		GUCs:          gucs,
	}
	snap.ContentHash = ComputePlannerContentHash(snap)
	return snap, nil
}

// Per-node activity counters; source identifies the producing node
func CaptureActivityStats(ctx context.Context, pool Querier, schemaRefHash, source string) (*ActivityStatsSnapshot, error) {
	node, err := CaptureNodeIdentity(ctx, pool, source)
	if err != nil {
		return nil, err
	}
	tables, err := fetchActivityTables(ctx, pool)
	if err != nil {
		return nil, fmt.Errorf("fetch activity tables: %w", err)
	}
	indexes, err := fetchActivityIndexes(ctx, pool)
	if err != nil {
		return nil, fmt.Errorf("fetch activity indexes: %w", err)
	}

	// Unlike query stats (an optional extension), these are core catalogs — always
	// present, PUBLIC-readable — so they run inline. A real error still aborts the
	// shared tx; see the caveat at the CaptureQueryStats call site (cmd/dryrun/init.go).
	slots, slotsOK := fetchReplicationSlots(ctx, pool)
	peers, peersOK := fetchReplicationPeers(ctx, pool)
	checkpointer, bgwriter := fetchCheckpointerAndBgwriterActivity(ctx, pool)
	snap := &ActivityStatsSnapshot{
		FormatVersion:          FormatVersion,
		SchemaRefHash:          schemaRefHash,
		Node:                   *node,
		Tables:                 tables,
		Indexes:                indexes,
		Database:               fetchDatabaseActivity(ctx, pool),
		ReplicationSlots:       slots,
		ReplicationSlotsReadOK: &slotsOK,
		ReplicationPeers:       peers,
		ReplicationPeersReadOK: &peersOK,
		Checkpointer:           checkpointer,
		Bgwriter:               bgwriter,
		XminHorizon:            fetchXminHorizon(ctx, pool),
		Wal:                    fetchWalActivity(ctx, pool),
		Io:                     fetchIoActivity(ctx, pool),
	}
	snap.ContentHash = ComputeActivityContentHash(snap)
	return snap, nil
}

// Per-node pg_stat_statements rollup, fingerprinted via qshape; ErrQueryStatsUnavailable if the extension isn't installed
func CaptureQueryStats(ctx context.Context, pool Querier, schemaRefHash, source string, rowCap int) (*QueryStatsSnapshot, error) {
	if rowCap <= 0 {
		rowCap = QueryStatsRowCap
	}
	phase := newPhaseTimer()
	defer phase.log("query stats capture")
	phase.note("rtt", measureRTT(ctx, pool))

	pre, err := fetchQueryStatsPreflight(ctx, pool)
	if err != nil {
		return nil, err
	}
	if !pre.Installed {
		return nil, ErrQueryStatsUnavailable
	}
	hasInfoView, hasToplevel, renamedBlkTime := pre.HasInfoView, pre.HasToplevel, pre.RenamedBlkTime
	node := pre.Node.identity(source)
	env := pre.Env
	phase.mark("preflight")
	// bracket the row-capped fetch: pgss isn't MVCC-consistent with its info view,
	// so only differing before/after values prove a reset mid-capture. Gated on
	// the probe above: capture runs in one tx, and reading a missing view aborts it.
	var infoBefore *QueryStatsInfo
	if hasInfoView {
		infoBefore = fetchPgssInfo(ctx, pool)
	}
	ioTiming := env.TrackIOTiming
	queries, err := fetchQueryStats(ctx, pool, hasToplevel, renamedBlkTime, ioTiming, rowCap)
	phase.mark("fetch")
	if err != nil {
		// role/session search_path can differ from the earlier to_regclass check.
		// 42703: pgss left at 1.7 by pg_upgrade has no total_exec_time, so the
		// projection itself fails — skip query stats rather than kill the snapshot.
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && (pgErr.Code == "0A000" || pgErr.Code == "42P01" || pgErr.Code == "42703") {
			return nil, ErrQueryStatsUnavailable
		}
		return nil, fmt.Errorf("fetch query stats: %w", err)
	}
	// read info before grouping: on a tx, grouping can outlast idle_in_transaction_session_timeout
	var infoAfter *QueryStatsInfo
	if hasInfoView {
		infoAfter = fetchPgssInfo(ctx, pool)
	}
	phase.mark("info")
	// The whitelist admits COPY; keep only its literal-free forms.
	clusters, err := qshape.GroupWithPolicy(dropUnsafeCopy(queries), tags.DefaultPolicy())
	phase.mark("group")
	if err != nil {
		return nil, fmt.Errorf("group query stats: %w", err)
	}
	phase.note("rows", len(queries), "shapes", len(clusters), "sql_bytes", totalRawBytes(queries))

	entries := make([]QueryStatsEntry, len(clusters))
	for i, c := range clusters {
		members := make([]QueryStatsMember, len(c.Members))
		for j, m := range c.Members {
			stddev := m.StddevExecTimeMs
			members[j] = QueryStatsMember{
				QueryID:              m.QueryID,
				Calls:                m.Calls,
				TotalExecTimeMs:      m.TotalExecTimeMs,
				StddevExecTimeMs:     &stddev,
				Rows:                 m.Rows,
				TempBlksRead:         m.TempBlksRead,
				TempBlksWritten:      m.TempBlksWritten,
				SharedBlksHit:        m.SharedBlksHit,
				SharedBlksRead:       m.SharedBlksRead,
				SharedBlksDirtied:    m.SharedBlksDirtied,
				SharedBlksWritten:    m.SharedBlksWritten,
				SharedBlkReadTimeMs:  m.SharedBlkReadTimeMs,
				SharedBlkWriteTimeMs: m.SharedBlkWriteTimeMs,
			}
		}
		var dynamicTagKeys []DynamicTagKeyObservation
		if len(c.DynamicTagKeys) > 0 {
			dynamicTagKeys = make([]DynamicTagKeyObservation, len(c.DynamicTagKeys))
			for j, d := range c.DynamicTagKeys {
				dynamicTagKeys[j] = DynamicTagKeyObservation{
					Key:                  d.Key,
					ValueCardinalitySeen: d.ValueCardinalitySeen,
				}
			}
		}
		entries[i] = QueryStatsEntry{
			Fingerprint:     c.Fingerprint,
			Canonical:       c.Canonical,
			Members:         members,
			Calls:           c.TotalCalls,
			TotalExecTimeMs: c.TotalExecTimeMs,
			Rows:            c.Rows,
			TempBlksRead:    c.TempBlksRead,
			TempBlksWritten: c.TempBlksWritten,
			Owners:          c.Owners,
			RegresqlMeta:    c.RegresqlMeta,
			DynamicTagKeys:  dynamicTagKeys,
		}
	}

	snap := &QueryStatsSnapshot{
		FormatVersion:          FormatVersion,
		SchemaRefHash:          schemaRefHash,
		QshapeVersion:          qshape.GroupingVersion,
		CaptureRuleVersion:     CaptureRuleVersion,
		RawRows:                len(queries),
		RowCap:                 rowCap,
		PgssMax:                env.PgssMax,
		PgssTrack:              env.PgssTrack,
		PgssTrackPlanning:      env.PgssTrackPlanning,
		TrackIOTiming:          ioTiming,
		BlockSize:              env.BlockSize,
		TrackActivityQuerySize: env.TrackActivityQuerySize,
		InfoBefore:             infoBefore,
		InfoAfter:              infoAfter,
		ToplevelOnly:           hasToplevel,
		Node:                   *node,
		Queries:                entries,
	}
	snap.ContentHash = ComputeQueryStatsContentHash(snap)
	phase.mark("assemble+hash")
	return snap, nil
}

func totalRawBytes(queries []qshape.Query) int {
	total := 0
	for _, q := range queries {
		total += len(q.Raw)
	}
	return total
}

// CaptureNodeIdentity reads the node's own view of itself. An empty source falls back to a
// name derived from the server (cluster_name / address), never the machine running dryrun.
func CaptureNodeIdentity(ctx context.Context, pool Querier, source string) (*NodeIdentity, error) {
	var raw nodeIdentityRow
	if err := pool.QueryRow(ctx, q("fetch-node-identity")).Scan(raw.dest()...); err != nil {
		return nil, fmt.Errorf("fetch node identity: %w", err)
	}
	return raw.identity(source), nil
}

type (
	nodeIdentityRow struct {
		IsStandby    bool
		PgVersion    string
		ClusterName  string
		ServerAddr   string
		PostmasterUp time.Time
		TakenAt      time.Time
	}
)

func (r *nodeIdentityRow) dest() []any {
	return []any{&r.IsStandby, &r.PgVersion, &r.ClusterName, &r.ServerAddr, &r.PostmasterUp, &r.TakenAt}
}

func (r *nodeIdentityRow) identity(source string) *NodeIdentity {
	if source == "" {
		source = serverNodeName(r.ClusterName, r.ServerAddr)
		slog.Warn("no node label given; derived one from the server. pass --source (or --label) "+
			"to name this node yourself — a derived name can change when the server's address does, "+
			"and every counter is differenced per node label",
			"derived", source)
	}
	// normalize: text-format decoding (QueryExecModeExec) keeps the server's
	// offset, binary lands in the client's zone — both would render differently
	postmasterUp := r.PostmasterUp.UTC()
	return &NodeIdentity{
		Source:              source,
		IsStandby:           r.IsStandby,
		PgVersion:           r.PgVersion,
		Timestamp:           r.TakenAt.UTC(),
		PostmasterStartTime: &postmasterUp,
		ServerAddr:          r.ServerAddr,
	}
}

// serverNodeName picks the best server-side name available, or "unknown".
// The address comes first: cluster_name is identical across hosts on Debian/Ubuntu
// packaged clusters ("<version>/<cluster>"), which would merge two servers into one
// node series.
func serverNodeName(clusterName, serverAddr string) string {
	if a := strings.TrimSpace(serverAddr); a != "" {
		return a
	}
	if n := strings.TrimSpace(clusterName); n != "" {
		return n
	}
	return "unknown"
}

func fetchPlannerTableSizing(ctx context.Context, pool Querier) ([]TableSizingEntry, error) {
	rows, err := pool.Query(ctx, q("fetch-planner-table-sizing"))
	if err != nil {
		return nil, err
	}
	return scanAll(rows, func(r pgx.Rows) (TableSizingEntry, error) {
		var e TableSizingEntry
		err := r.Scan(
			&e.Table.Schema, &e.Table.Name,
			&e.Sizing.Reltuples, &e.Sizing.Relpages, &e.Sizing.RelAllVisible,
			&e.Sizing.TableSize, &e.Sizing.TotalRelationSize,
			&e.Sizing.IndexesSize, &e.Sizing.ToastSize,
			&e.Sizing.RelfrozenXid, &e.Sizing.RelminMxid,
		)
		return e, err
	})
}

func fetchPlannerIndexSizing(ctx context.Context, pool Querier) ([]IndexSizingEntry, error) {
	rows, err := pool.Query(ctx, q("fetch-planner-index-sizing"))
	if err != nil {
		return nil, err
	}
	return scanAll(rows, func(r pgx.Rows) (IndexSizingEntry, error) {
		var e IndexSizingEntry
		err := r.Scan(
			&e.Table.Schema, &e.Table.Name, &e.Index,
			&e.Sizing.Relpages, &e.Sizing.Reltuples, &e.Sizing.Size,
		)
		return e, err
	})
}

func fetchPlannerColumnStats(ctx context.Context, pool Querier) ([]ColumnStatsEntry, error) {
	rows, err := pool.Query(ctx, q("fetch-planner-column-stats"))
	if err != nil {
		return nil, err
	}
	return scanAll(rows, func(r pgx.Rows) (ColumnStatsEntry, error) {
		var e ColumnStatsEntry
		err := r.Scan(
			&e.Table.Schema, &e.Table.Name, &e.Column,
			&e.Stats.NullFrac, &e.Stats.NDistinct,
			&e.Stats.MostCommonVals, &e.Stats.MostCommonFreqs,
			&e.Stats.HistogramBounds, &e.Stats.Correlation,
			&e.Stats.AvgWidth, &e.Inherited,
		)
		return e, err
	})
}

// pg_dump's pre-19 pg dump value : {"1, 2": 11} to [{"attributes":[1,2],...}].
const (
	extStatsNDistinctPre19 = `(SELECT json_agg(json_build_object(
		'attributes', string_to_array(kv.key, ', ')::integer[],
		'ndistinct', kv.value::bigint))
	  FROM json_each_text(sd.stxdndistinct::text::json) AS kv)::text`
	extStatsDependenciesPre19 = `(SELECT json_agg(json_build_object(
		'attributes', string_to_array(split_part(kv.key, ' => ', 1), ', ')::integer[],
		'dependency', split_part(kv.key, ' => ', 2)::integer,
		'degree', kv.value::double precision))
	  FROM json_each_text(sd.stxddependencies::text::json) AS kv)::text`
	extStatsNDistinctPG19    = `sd.stxdndistinct::text`
	extStatsDependenciesPG19 = `sd.stxddependencies::text`
)

func fetchPlannerExtendedStats(ctx context.Context, pool Querier) ([]ExtendedStatsEntry, error) {
	var (
		serverVersionNum int
		canRead          bool
	)
	if err := pool.QueryRow(ctx,
		"SELECT current_setting('server_version_num')::int4, "+
			"pg_catalog.has_table_privilege('pg_catalog.pg_statistic_ext_data', 'SELECT')",
	).Scan(&serverVersionNum, &canRead); err != nil {
		return nil, err
	}
	if serverVersionNum < 150000 {
		slog.Debug("extended statistics unavailable below PostgreSQL 15", "server_version_num", serverVersionNum)
		return nil, nil
	}
	if !canRead {
		slog.Warn("extended statistics not captured: role cannot read pg_catalog.pg_statistic_ext_data; grant pg_read_all_data or SELECT on that catalog")
		return nil, nil
	}
	ndistinct, dependencies := extStatsNDistinctPG19, extStatsDependenciesPG19
	if serverVersionNum < 190000 {
		ndistinct, dependencies = extStatsNDistinctPre19, extStatsDependenciesPre19
	}
	query := strings.NewReplacer(
		"__NDISTINCT__", ndistinct,
		"__DEPENDENCIES__", dependencies,
	).Replace(q("fetch-planner-extended-stats"))

	rows, err := pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	return scanAll(rows, func(r pgx.Rows) (ExtendedStatsEntry, error) {
		var e ExtendedStatsEntry
		err := r.Scan(
			&e.Table.Schema, &e.Table.Name,
			&e.Statistics.Schema, &e.Statistics.Name,
			&e.Columns, &e.Definition, &e.StxKeys, &e.Inherited,
			&e.NDistinct, &e.Dependencies,
			&e.MCVValues, &e.MCVFreqs, &e.MCVBaseFreqs,
		)
		return e, err
	})
}

type (
	pgssEnvironment struct {
		PgssMax                *int
		PgssTrack              *string
		PgssTrackPlanning      *bool
		TrackIOTiming          *bool
		TrackActivityQuerySize *int
		BlockSize              *int
	}
)

func (e *pgssEnvironment) dest() []any {
	return []any{
		&e.PgssMax, &e.PgssTrack, &e.PgssTrackPlanning,
		&e.TrackIOTiming, &e.TrackActivityQuerySize, &e.BlockSize,
	}
}

func fetchPgssEnvironment(ctx context.Context, pool Querier) pgssEnvironment {
	var env pgssEnvironment
	if err := pool.QueryRow(ctx, q("fetch-pgss-environment")).Scan(env.dest()...); err != nil {
		slog.Debug("pg_stat_statements environment unavailable", "error", err)
	}
	return env
}

// pg_stat_statements_info, pgss 1.9+. nil when absent/unreadable — absent is
// not zero, or the row would claim a reset epoch it never had.
func fetchPgssInfo(ctx context.Context, pool Querier) *QueryStatsInfo {
	var info QueryStatsInfo
	if err := pool.QueryRow(ctx, q("fetch-pgss-info")).Scan(&info.StatsReset, &info.Dealloc); err != nil {
		slog.Warn("read pg_stat_statements_info", "error", err)
		return nil
	}
	return &info
}

// The toplevel variant filters nested rows in SQL (pgss 1.9+); the plain one
// is for a pgss without the column (< 1.9, e.g. left behind by pg_upgrade).
func fetchQueryStats(ctx context.Context, pool Querier, hasToplevel, renamedBlkTime bool, ioTiming *bool, rowCap int) ([]qshape.Query, error) {
	name := "fetch-query-stats"
	if hasToplevel {
		name = "fetch-query-stats-toplevel"
	}
	readCol, writeCol := "blk_read_time", "blk_write_time"
	if renamedBlkTime {
		readCol, writeCol = "shared_blk_read_time", "shared_blk_write_time"
	}
	sql := strings.NewReplacer("__READ_TIME__", readCol, "__WRITE_TIME__", writeCol).Replace(q(name))
	rows, err := pool.Query(ctx, sql, rowCap)
	if err != nil {
		return nil, err
	}
	timed := ioTiming == nil || *ioTiming
	return scanAll(rows, func(r pgx.Rows) (qshape.Query, error) {
		var e qshape.Query
		err := r.Scan(&e.QueryID, &e.Calls, &e.Raw, &e.TotalExecTimeMs,
			&e.StddevExecTimeMs, &e.Rows,
			&e.TempBlksRead, &e.TempBlksWritten,
			&e.SharedBlksHit, &e.SharedBlksRead, &e.SharedBlksDirtied, &e.SharedBlksWritten,
			&e.SharedBlkReadTimeMs, &e.SharedBlkWriteTimeMs)
		return stripUntimed(e, timed), err
	})
}

func stripUntimed(e qshape.Query, timed bool) qshape.Query {
	if !timed {
		e.SharedBlkReadTimeMs, e.SharedBlkWriteTimeMs = nil, nil
	}
	return e
}

func fetchActivityTables(ctx context.Context, pool Querier) ([]TableActivityEntry, error) {
	rows, err := pool.Query(ctx, q("fetch-activity-tables"))
	if err != nil {
		return nil, err
	}
	return scanAll(rows, func(r pgx.Rows) (TableActivityEntry, error) {
		var e TableActivityEntry
		err := r.Scan(
			&e.Table.Schema, &e.Table.Name,
			&e.Activity.SeqScan, &e.Activity.SeqTupRead,
			&e.Activity.IdxScan, &e.Activity.IdxTupFetch,
			&e.Activity.NTupIns, &e.Activity.NTupUpd, &e.Activity.NTupDel, &e.Activity.NTupHotUpd,
			&e.Activity.NLiveTup, &e.Activity.NDeadTup, &e.Activity.NModSinceAnalyze,
			&e.Activity.LastVacuum, &e.Activity.LastAutovacuum,
			&e.Activity.LastAnalyze, &e.Activity.LastAutoanalyze,
			&e.Activity.VacuumCount, &e.Activity.AutovacuumCount,
			&e.Activity.AnalyzeCount, &e.Activity.AutoanalyzeCount,
		)
		return e, err
	})
}

func fetchActivityIndexes(ctx context.Context, pool Querier) ([]IndexActivityEntry, error) {
	rows, err := pool.Query(ctx, q("fetch-activity-indexes"))
	if err != nil {
		return nil, err
	}
	return scanAll(rows, func(r pgx.Rows) (IndexActivityEntry, error) {
		var e IndexActivityEntry
		err := r.Scan(
			&e.Table.Schema, &e.Table.Name, &e.Index,
			&e.Activity.IdxScan, &e.Activity.IdxTupRead, &e.Activity.IdxTupFetch,
		)
		return e, err
	})
}

// Best-effort like the two below: nil on any error rather than failing the snapshot.
// Debug, not Warn — an unprivileged role would otherwise spam every capture.
func fetchDatabaseActivity(ctx context.Context, pool Querier) *DatabaseActivity {
	var d DatabaseActivity
	if err := pool.QueryRow(ctx, q("fetch-database-stats")).Scan(
		&d.Deadlocks, &d.TempFiles, &d.TempBytes, &d.XactCommit, &d.XactRollback,
		&d.BlksHit, &d.BlksRead, &d.Conflicts, &d.ChecksumFailures, &d.StatsReset,
	); err != nil {
		slog.Debug("pg_stat_database unavailable; capturing without it", "error", err)
		return nil
	}
	return &d
}

// ok=false only on read failure — a genuine "no slots" result is ok=true with a
// nil slice, distinct from "never checked".
func fetchReplicationSlots(ctx context.Context, pool Querier) ([]ReplicationSlotActivity, bool) {
	rows, err := pool.Query(ctx, q("fetch-replication-slots"))
	if err != nil {
		slog.Debug("replication slots unavailable; capturing without them", "error", err)
		return nil, false
	}

	slots, err := scanAll(rows, func(r pgx.Rows) (ReplicationSlotActivity, error) {
		var s ReplicationSlotActivity
		return s, r.Scan(&s.SlotName, &s.SlotType, &s.Active, &s.WalStatus, &s.SafeWalSize)
	})
	if err != nil {
		slog.Debug("replication slots unavailable; capturing without them", "error", err)
		return nil, false
	}
	return slots, true
}

// Oldest xmin holders, best-effort like the slots and peers above. nil on read
// failure; non-nil with no holders means the read worked and nothing held it.
func fetchXminHorizon(ctx context.Context, pool Querier) *XminHorizon {
	rows, err := pool.Query(ctx, q("fetch-xmin-holders"))
	if err != nil {
		slog.Debug("xmin holders unavailable; capturing without them", "error", err)
		return nil
	}

	holders, err := scanAll(rows, func(r pgx.Rows) (XminHolder, error) {
		var h XminHolder
		return h, r.Scan(
			&h.Kind, &h.Source, &h.Xmin, &h.Age, &h.PID,
			&h.Database, &h.User, &h.Application, &h.State, &h.Type, &h.Name, &h.Since,
		)
	})
	if err != nil {
		slog.Debug("xmin holders unavailable; capturing without them", "error", err)
		return nil
	}
	return &XminHorizon{Holders: holders}
}

// No version probe: pg_stat_replication predates every supported major. The
// single query branches primary/standby in SQL — see fetch-replication-peers.
func fetchReplicationPeers(ctx context.Context, pool Querier) ([]ReplicationPeerActivity, bool) {
	rows, err := pool.Query(ctx, q("fetch-replication-peers"))
	if err != nil {
		slog.Debug("pg_stat_replication unavailable; capturing without it", "error", err)
		return nil, false
	}

	peers, err := scanAll(rows, func(r pgx.Rows) (ReplicationPeerActivity, error) {
		var p ReplicationPeerActivity
		return p, r.Scan(
			&p.ApplicationName, &p.ClientAddr, &p.State, &p.SyncState,
			&p.SentLSN, &p.WriteLSN, &p.FlushLSN, &p.ReplayLSN,
			&p.ReplayLagBytes, &p.WriteLagMs, &p.FlushLagMs, &p.ReplayLagMs,
		)
	})
	if err != nil {
		slog.Debug("pg_stat_replication unavailable; capturing without it", "error", err)
		return nil, false
	}
	return peers, true
}

// pg_stat_checkpointer (PG17+) with pg_stat_bgwriter fallback; the renamed counters
// are normalized to one shape, View records which answered.
func fetchCheckpointerAndBgwriterActivity(ctx context.Context, pool Querier) (*CheckpointerActivity, *BgwriterActivity) {
	var hasCheckpointer bool
	if err := pool.QueryRow(ctx, q("fetch-has-pg-stat-checkpointer")).Scan(&hasCheckpointer); err != nil {
		slog.Debug("checkpointer stats unavailable; capturing without them", "error", err)
		return nil, fetchBgwriterActivity(ctx, pool)
	}
	if hasCheckpointer {
		return fetchCheckpointerActivity(ctx, pool), fetchBgwriterActivity(ctx, pool)
	}
	return fetchLegacyBgwriterAndCheckpointer(ctx, pool)
}

func fetchCheckpointerActivity(ctx context.Context, pool Querier) *CheckpointerActivity {
	c := &CheckpointerActivity{View: "pg_stat_checkpointer"}
	// PG17+ num_timed includes skipped checkpoints; num_done (PG18+) is the comparable count.
	if err := pool.QueryRow(ctx, q("fetch-checkpointer-stats-pg17")).Scan(
		&c.CheckpointsTimed, &c.CheckpointsReq, &c.StatsReset,
		&c.CheckpointWriteTime, &c.CheckpointSyncTime, &c.BuffersCheckpoint,
		&c.RestartpointsTimed, &c.RestartpointsReq, &c.RestartpointsDone,
		&c.NumDone, &c.SlruWritten,
	); err != nil {
		slog.Debug("checkpointer stats unavailable; capturing without them", "error", err)
		return nil
	}
	return c
}

// One read of pg_stat_bgwriter serves both sections on PG15-16.
func fetchLegacyBgwriterAndCheckpointer(ctx context.Context, pool Querier) (*CheckpointerActivity, *BgwriterActivity) {
	c := &CheckpointerActivity{View: "pg_stat_bgwriter"}
	var (
		b     BgwriterActivity
		reset *time.Time
	)
	if err := pool.QueryRow(ctx, q("fetch-legacy-bgwriter-and-checkpointer")).Scan(
		&b.BuffersClean, &b.MaxwrittenClean, &b.BuffersAlloc, &reset,
		&b.BuffersBackend, &b.BuffersBackendFsync,
		&c.CheckpointsTimed, &c.CheckpointsReq,
		&c.CheckpointWriteTime, &c.CheckpointSyncTime, &c.BuffersCheckpoint,
	); err != nil {
		slog.Debug("bgwriter/checkpointer stats unavailable; capturing without them", "error", err)
		return nil, nil
	}
	b.StatsReset = reset
	c.StatsReset = reset
	return c, &b
}

// Best-effort; pg_stat_wal exists on every supported server version.
func fetchWalActivity(ctx context.Context, pool Querier) *WalActivity {
	var w WalActivity
	if err := pool.QueryRow(ctx, q("fetch-wal-stats")).Scan(
		&w.WalRecords, &w.WalFPI, &w.WalBytes, &w.WalBuffersFull, &w.StatsReset,
		&w.WalWrite, &w.WalSync, &w.WalWriteTime, &w.WalSyncTime, &w.WalFPIBytes,
		&w.TrackWalIOTiming, &w.WalSyncMethod,
	); err != nil {
		slog.Debug("pg_stat_wal unavailable; capturing without it", "error", err)
		return nil
	}
	return &w
}

// Best-effort; nil on read failure.
func fetchBgwriterActivity(ctx context.Context, pool Querier) *BgwriterActivity {
	var b BgwriterActivity
	if err := pool.QueryRow(ctx, q("fetch-bgwriter-stats")).Scan(
		&b.BuffersClean, &b.MaxwrittenClean, &b.BuffersAlloc, &b.StatsReset,
		&b.BuffersBackend, &b.BuffersBackendFsync,
	); err != nil {
		slog.Debug("pg_stat_bgwriter unavailable; capturing without it", "error", err)
		return nil
	}
	return &b
}

// Best-effort; nil when pg_stat_io is missing (PG15) or unreadable.
func fetchIoActivity(ctx context.Context, pool Querier) *IoActivity {
	var hasIO bool
	if err := pool.QueryRow(ctx, q("fetch-has-pg-stat-io")).Scan(&hasIO); err != nil {
		slog.Debug("pg_stat_io probe unavailable; capturing without it", "error", err)
		return nil
	}
	if !hasIO {
		return nil
	}
	var (
		raw         string
		newestReset *time.Time
		trackIO     *bool
	)
	if err := pool.QueryRow(ctx, q("fetch-io-stats")).Scan(&raw, &newestReset, &trackIO); err != nil {
		slog.Debug("pg_stat_io unavailable; capturing without it", "error", err)
		return nil
	}
	var entries []IoActivityEntry
	if err := json.Unmarshal([]byte(raw), &entries); err != nil {
		slog.Debug("pg_stat_io decode failed; capturing without it", "error", err)
		return nil
	}
	if len(entries) == 0 {
		entries = nil
	}
	return &IoActivity{
		Rows:          entries,
		StatsReset:    newestReset,
		TrackIOTiming: trackIO,
	}
}

func FetchIsStandby(ctx context.Context, pool Querier) (bool, error) {
	var b bool
	err := pool.QueryRow(ctx, "SELECT pg_catalog.pg_is_in_recovery()").Scan(&b)
	return b, err
}

func FetchCurrentDatabase(ctx context.Context, pool Querier) (string, error) {
	var db string
	err := pool.QueryRow(ctx, "SELECT current_database()").Scan(&db)
	return db, err
}

// superuser-gated; callers treat failure as unknown. text keeps the uint64 opaque.
func FetchSystemIdentifier(ctx context.Context, pool Querier) (string, error) {
	var id string
	err := pool.QueryRow(ctx, "SELECT system_identifier::text FROM pg_catalog.pg_control_system()").Scan(&id)
	return id, err
}

// QueryStatsAvailable runs CaptureQueryStats' first probe without reading
// rows; the preflight needs it per node
func QueryStatsAvailable(ctx context.Context, pool Querier) (bool, error) {
	var installed, hasInfoView, hasToplevel, renamedBlkTime bool
	if err := pool.QueryRow(ctx, q("fetch-pg-stat-statements-installed")).
		Scan(&installed, &hasInfoView, &hasToplevel, &renamedBlkTime); err != nil {
		return false, fmt.Errorf("check pg_stat_statements: %w", err)
	}
	return installed, nil
}
