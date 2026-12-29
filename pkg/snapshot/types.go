// Package snapshot is the snapshot wire contract: types + content-hash funcs.
// Stdlib-only so consumers can recompute content_hash without introspection.
package snapshot

import (
	"sort"
	"strings"
	"time"
)

// 0 means legacy. not hashed. 2 = digest covers reloptions.
// 3 = partition children left out of the digest, so a rotation is not DDL.
// Bumping re-hashes every partitioned schema once.
const FormatVersion = 3

// CaptureRuleVersion: which pg_stat_statements rows a capture kept, per the
// WHERE clause in internal/schema/sql/query_stats.sql plus dropUnsafeCopy.
// Bump on any change that can alter the selected set;
// TestCaptureRuleVersionMatchesSQL enforces it. 0 means legacy.
// 1 excluded comment-prefixed statements; 2 strips leading comments first.
// 3 folds per-role rows into one per queryid before the cap.
const CaptureRuleVersion = 3

type (
	// DDL-only schema snapshot; sizing/activity live in AnnotatedSchema
	SchemaSnapshot struct {
		FormatVersion    int             `json:"format_version"`
		PgVersion        string          `json:"pg_version"`
		Flavor           Flavor          `json:"flavor,omitempty"`
		Database         string          `json:"database"`
		SystemIdentifier string          `json:"system_identifier,omitempty"`
		Timestamp        time.Time       `json:"timestamp"`
		ContentHash      string          `json:"content_hash"`
		Source           *string         `json:"source,omitempty"`
		Tables           []Table         `json:"tables"`
		Enums            []EnumType      `json:"enums"`
		Domains          []DomainType    `json:"domains"`
		Composites       []CompositeType `json:"composites"`
		Views            []View          `json:"views"`
		Functions        []Function      `json:"functions"`
		Extensions       []Extension     `json:"extensions"`
		GUCs             []GucSetting    `json:"gucs"`
		// Derived metadata, outside ContentHash; DependenciesHash refreshes
		// the stored payload when only these edges changed.
		Dependencies     []Dependency `json:"dependencies,omitempty"`
		DependenciesHash string       `json:"dependencies_hash,omitempty"`
	}

	// Dependency is one pg_depend edge keyed by pg_identify_object identities.
	Dependency struct {
		Deptype            string `json:"deptype"`
		DependentClass     string `json:"dependent_class"`
		DependentType      string `json:"dependent_type"`
		DependentIdentity  string `json:"dependent_identity"`
		ReferencedClass    string `json:"referenced_class"`
		ReferencedType     string `json:"referenced_type"`
		ReferencedIdentity string `json:"referenced_identity"`
	}

	Table struct {
		OID           uint32         `json:"oid"`
		Schema        string         `json:"schema"`
		Name          string         `json:"name"`
		Columns       []Column       `json:"columns"`
		Constraints   []Constraint   `json:"constraints"`
		Indexes       []Index        `json:"indexes"`
		Comment       *string        `json:"comment,omitempty"`
		PartitionInfo *PartitionInfo `json:"partition_info,omitempty"`
		Policies      []RlsPolicy    `json:"policies"`
		Triggers      []Trigger      `json:"triggers"`
		RLSEnabled    bool           `json:"rls_enabled"`
		RLSForced     bool           `json:"rls_forced,omitempty"`
		Reloptions    []string       `json:"reloptions,omitempty"`
	}
)

func (t *Table) Qual() QualifiedName {
	return QualifiedName{Schema: t.Schema, Name: t.Name}
}

type Column struct {
	Name     string  `json:"name"`
	Ordinal  int16   `json:"ordinal"`
	TypeName string  `json:"type_name"`
	Nullable bool    `json:"nullable"`
	Default  *string `json:"default,omitempty"`
	// the expression behind Generated; pg keeps it in pg_attrdef, but it is
	// computed on read or write, never a value the caller may supply
	GenerationExpr   *string `json:"generation_expr,omitempty"`
	Identity         *string `json:"identity,omitempty"`
	Comment          *string `json:"comment,omitempty"`
	StatisticsTarget *int16  `json:"statistics_target,omitempty"`
	Generated        *string `json:"generated,omitempty"`
}

type Constraint struct {
	Name         string         `json:"name"`
	Kind         ConstraintKind `json:"kind"`
	Columns      []string       `json:"columns"`
	Definition   *string        `json:"definition,omitempty"`
	FKTable      *string        `json:"fk_table,omitempty"`
	FKColumns    []string       `json:"fk_columns"`
	BackingIndex *string        `json:"backing_index,omitempty"`
	Comment      *string        `json:"comment,omitempty"`
}

// rides on pg_get_constraintdef's trailing clause: no new field, hash unchanged
func (c Constraint) IsNotValid() bool {
	return c.definitionEndsWith(" NOT VALID")
}

// PG18: convalidated is false here too, but VALIDATE is not the way out.
func (c Constraint) IsNotEnforced() bool {
	return c.definitionEndsWith(" NOT ENFORCED")
}

func (c Constraint) definitionEndsWith(suffix string) bool {
	return c.Definition != nil && strings.HasSuffix(strings.TrimSpace(*c.Definition), suffix)
}

type ConstraintKind string

const (
	ConstraintPrimaryKey ConstraintKind = "primary_key"
	ConstraintForeignKey ConstraintKind = "foreign_key"
	ConstraintUnique     ConstraintKind = "unique"
	ConstraintCheck      ConstraintKind = "check"
	ConstraintExclusion  ConstraintKind = "exclusion"
)

func ConstraintKindFromPg(contype string) (ConstraintKind, bool) {
	switch contype {
	case "p":
		return ConstraintPrimaryKey, true
	case "f":
		return ConstraintForeignKey, true
	case "u":
		return ConstraintUnique, true
	case "c":
		return ConstraintCheck, true
	case "x":
		return ConstraintExclusion, true
	default:
		return "", false
	}
}

type Index struct {
	Name            string   `json:"name"`
	Columns         []string `json:"columns"`
	IncludeColumns  []string `json:"include_columns"`
	IndexType       string   `json:"index_type"`
	IsUnique        bool     `json:"is_unique"`
	IsPrimary       bool     `json:"is_primary"`
	Predicate       *string  `json:"predicate,omitempty"`
	Definition      string   `json:"definition"`
	IsValid         bool     `json:"is_valid"`
	IsReady         bool     `json:"is_ready"`
	BacksConstraint bool     `json:"backs_constraint,omitempty"`
	HasExpressions  bool     `json:"-"`
	// Physical partition-child indexes backing this partitioned parent.
	Children []IndexPartitionChild `json:"children,omitempty"`
}

// Column-level stats from pg_stats
type ColumnStats struct {
	NullFrac        *float64 `json:"null_frac,omitempty"`
	NDistinct       *float64 `json:"n_distinct,omitempty"`
	MostCommonVals  *string  `json:"most_common_vals,omitempty"`
	MostCommonFreqs *string  `json:"most_common_freqs,omitempty"`
	HistogramBounds *string  `json:"histogram_bounds,omitempty"`
	Correlation     *float64 `json:"correlation,omitempty"`
	AvgWidth        *int     `json:"avg_width,omitempty"` // pg_stats avg bytes/value; bloat row-width estimate
}

type PartitionInfo struct {
	Strategy PartitionStrategy `json:"strategy"`
	Key      string            `json:"key"`
	Children []PartitionChild  `json:"children"`
}

type PartitionStrategy string

const (
	PartitionRange PartitionStrategy = "range"
	PartitionList  PartitionStrategy = "list"
	PartitionHash  PartitionStrategy = "hash"
)

func PartitionStrategyFromPg(partstrat string) (PartitionStrategy, bool) {
	switch partstrat {
	case "r":
		return PartitionRange, true
	case "l":
		return PartitionList, true
	case "h":
		return PartitionHash, true
	default:
		return "", false
	}
}

type PartitionChild struct {
	Schema string `json:"schema"`
	Name   string `json:"name"`
	Bound  string `json:"bound"`
}

// One physical partition-level index inherited from a partitioned parent index.
type IndexPartitionChild struct {
	Schema string `json:"schema"`
	Table  string `json:"table"`
	Index  string `json:"index"`
}

type RlsPolicy struct {
	Name          string   `json:"name"`
	Command       string   `json:"command"`
	Permissive    bool     `json:"permissive"`
	Roles         []string `json:"roles"`
	UsingExpr     *string  `json:"using_expr,omitempty"`
	WithCheckExpr *string  `json:"with_check_expr,omitempty"`
}

type Trigger struct {
	Name       string `json:"name"`
	Definition string `json:"definition"`
	// "" = origin; omitempty keeps default triggers' digest unchanged.
	Enabled string `json:"enabled,omitempty"`
}

type EnumType struct {
	Schema string   `json:"schema"`
	Name   string   `json:"name"`
	Labels []string `json:"labels"`
}

type DomainType struct {
	Schema           string   `json:"schema"`
	Name             string   `json:"name"`
	BaseType         string   `json:"base_type"`
	Nullable         bool     `json:"nullable"`
	Default          *string  `json:"default,omitempty"`
	CheckConstraints []string `json:"check_constraints"`
}

type CompositeType struct {
	Schema string           `json:"schema"`
	Name   string           `json:"name"`
	Fields []CompositeField `json:"fields"`
}

type CompositeField struct {
	Name     string `json:"name"`
	TypeName string `json:"type_name"`
}

type View struct {
	Schema         string  `json:"schema"`
	Name           string  `json:"name"`
	Definition     string  `json:"definition"`
	IsMaterialized bool    `json:"is_materialized"`
	Comment        *string `json:"comment,omitempty"`
}

type Function struct {
	Schema          string     `json:"schema"`
	Name            string     `json:"name"`
	IdentityArgs    string     `json:"identity_args"`
	ReturnType      string     `json:"return_type"`
	Language        string     `json:"language"`
	Volatility      Volatility `json:"volatility"`
	SecurityDefiner bool       `json:"security_definer"`
	Comment         *string    `json:"comment,omitempty"`
}

type Volatility string

const (
	VolatilityImmutable Volatility = "immutable"
	VolatilityStable    Volatility = "stable"
	VolatilityVolatile  Volatility = "volatile"
)

func VolatilityFromPg(provolatile string) (Volatility, bool) {
	switch provolatile {
	case "i":
		return VolatilityImmutable, true
	case "s":
		return VolatilityStable, true
	case "v":
		return VolatilityVolatile, true
	default:
		return "", false
	}
}

type Extension struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Schema  string `json:"schema"`
}

type GucSetting struct {
	Name    string  `json:"name"`
	Setting string  `json:"setting"`
	Unit    *string `json:"unit,omitempty"`
}

type StaleStatsEntry struct {
	Node                string `json:"node"`
	Schema              string `json:"schema"`
	Table               string `json:"table"`
	LastAnalyzedDaysAgo *int64 `json:"last_analyzed_days_ago,omitempty"`
}

// Skip standbys: pg_statistic replicates via WAL but pg_stat_user_tables timestamps are per-node and autoanalyze never runs there.
func DetectStaleStats(a *AnnotatedSchema, staleDays int64) []StaleStatsEntry {
	if a == nil || a.Merged == nil {
		return nil
	}
	now := time.Now().UTC()
	threshold := time.Duration(staleDays) * 24 * time.Hour
	var entries []StaleStatsEntry

	for _, n := range a.Merged.Nodes {
		if n.Node.IsStandby {
			continue
		}
		for _, ts := range n.Tables {
			var lastAnalyzed *time.Time
			if ts.Activity.LastAnalyze != nil {
				lastAnalyzed = ts.Activity.LastAnalyze
			}
			if ts.Activity.LastAutoanalyze != nil {
				if lastAnalyzed == nil || ts.Activity.LastAutoanalyze.After(*lastAnalyzed) {
					lastAnalyzed = ts.Activity.LastAutoanalyze
				}
			}
			if lastAnalyzed == nil {
				entries = append(entries, StaleStatsEntry{
					Node: n.Node.Source, Schema: ts.Table.Schema, Table: ts.Table.Name,
				})
			} else if now.Sub(*lastAnalyzed) > threshold {
				days := int64(now.Sub(*lastAnalyzed).Hours() / 24)
				entries = append(entries, StaleStatsEntry{
					Node: n.Node.Source, Schema: ts.Table.Schema, Table: ts.Table.Name,
					LastAnalyzedDaysAgo: &days,
				})
			}
		}
	}
	// Worst-first so a downstream cap keeps the most stale; nil = never analyzed = most stale (might revisit later)
	sort.SliceStable(entries, func(i, j int) bool {
		di, dj := entries[i].LastAnalyzedDaysAgo, entries[j].LastAnalyzedDaysAgo
		switch {
		case di == nil && dj == nil:
			return false
		case di == nil:
			return true
		case dj == nil:
			return false
		default:
			return *di > *dj
		}
	})
	return entries
}

// JSON map keys must be strings, so (schema, name) keying uses entry slices
type QualifiedName struct {
	Schema string `json:"schema"`
	Name   string `json:"name"`
}

func (q QualifiedName) String() string {
	if q.Schema == "" {
		return q.Name
	}
	return q.Schema + "." + q.Name
}

// Sizing inputs the planner uses: row estimate, on-disk footprint
type TableSizing struct {
	Reltuples float64 `json:"reltuples"`
	Relpages  int64   `json:"relpages"`
	// all-visible heap pages; 0 is real, nil means captured before this field
	RelAllVisible     *int64 `json:"relallvisible,omitempty"`
	TableSize         int64  `json:"table_size"`
	TotalRelationSize int64  `json:"total_relation_size"`
	IndexesSize       int64  `json:"indexes_size"`
	ToastSize         int64  `json:"toast_size,omitempty"`
	// raw relfrozenxid/relminmxid (0 = partitioned parent); stable, so kept in the hash.
	// ages are derived against DatabaseXid/DatabaseMxid, not stored, to stay dedup-stable.
	RelfrozenXid int64 `json:"relfrozenxid,omitempty"`
	RelminMxid   int64 `json:"relminmxid,omitempty"`
}

// age(relfrozenxid) at capture, vs DatabaseXid (next-xid reference).
func (s TableSizing) FrozenXidAge(databaseXid int64) (int64, bool) {
	return counterAge(s.RelfrozenXid, databaseXid)
}

// mxid_age(relminmxid) at capture, vs DatabaseMxid (next-multixact reference).
func (s TableSizing) MinMxidAge(databaseMxid int64) (int64, bool) {
	return counterAge(s.RelminMxid, databaseMxid)
}

// Reproduces pg's age()/mxid_age(): wraparound-aware forward distance in 32-bit counter
// space. ok=false when value 0 (partitioned parent) or reference 0 (pre-feature snapshot).
// Guard stays at 0, not <=1: relminmxid 1 (FirstMultiXactId) is a real ageable value.
func counterAge(value, reference int64) (int64, bool) {
	if value == 0 || reference == 0 {
		return 0, false
	}
	const modulo = int64(1) << 32
	age := (reference%modulo - value%modulo) % modulo
	if age < 0 {
		age += modulo
	}
	return age, true
}

// Counters and vacuum/analyze timestamps from pg_stat_user_tables
type TableActivity struct {
	SeqScan     int64 `json:"seq_scan"`
	SeqTupRead  int64 `json:"seq_tup_read"`
	IdxScan     int64 `json:"idx_scan"`
	IdxTupFetch int64 `json:"idx_tup_fetch"`
	NTupIns     int64 `json:"n_tup_ins"`
	NTupUpd     int64 `json:"n_tup_upd"`
	NTupDel     int64 `json:"n_tup_del"`
	NTupHotUpd  int64 `json:"n_tup_hot_upd"`
	NLiveTup    int64 `json:"n_live_tup"`
	NDeadTup    int64 `json:"n_dead_tup"`
	// additive field; omitempty so snapshots taken before it existed stay
	// hash-compatible (a zero value serializes identically to its absence).
	NModSinceAnalyze int64      `json:"n_mod_since_analyze,omitempty"`
	LastVacuum       *time.Time `json:"last_vacuum,omitempty"`
	LastAutovacuum   *time.Time `json:"last_autovacuum,omitempty"`
	LastAnalyze      *time.Time `json:"last_analyze,omitempty"`
	LastAutoanalyze  *time.Time `json:"last_autoanalyze,omitempty"`
	VacuumCount      int64      `json:"vacuum_count"`
	AutovacuumCount  int64      `json:"autovacuum_count"`
	AnalyzeCount     int64      `json:"analyze_count"`
	AutoanalyzeCount int64      `json:"autoanalyze_count"`
}

type IndexSizing struct {
	Relpages  int64   `json:"relpages"`
	Reltuples float64 `json:"reltuples"`
	Size      int64   `json:"size"`
}

type IndexActivity struct {
	IdxScan     int64 `json:"idx_scan"`
	IdxTupRead  int64 `json:"idx_tup_read"`
	IdxTupFetch int64 `json:"idx_tup_fetch"`
}

// pg_stat_database counters for current_database(). Nil means the read failed or was
// never attempted, not a real zero. These are cluster facts riding a per-node,
// per-database doc: repeated once per database, and a standby's slot list is normally
// empty. ChecksumFailures is PG12+, below the supported floor, so no version probe.
type DatabaseActivity struct {
	Deadlocks        int64      `json:"deadlocks"`
	TempFiles        int64      `json:"temp_files"`
	TempBytes        int64      `json:"temp_bytes"`
	XactCommit       int64      `json:"xact_commit"`
	XactRollback     int64      `json:"xact_rollback"`
	BlksHit          int64      `json:"blks_hit"`
	BlksRead         int64      `json:"blks_read"`
	Conflicts        int64      `json:"conflicts"`
	ChecksumFailures *int64     `json:"checksum_failures,omitempty"`
	StatsReset       *time.Time `json:"stats_reset,omitempty"`
}

// One row of pg_replication_slots: an inactive/lost slot pins WAL until the disk fills.
// WalStatus is nil only below the supported floor; SafeWalSize is nil on any version
// under the default max_slot_wal_keep_size = -1 — nil is the modal case.
type ReplicationSlotActivity struct {
	SlotName    string  `json:"slot_name"`
	SlotType    string  `json:"slot_type"`
	Active      bool    `json:"active"`
	WalStatus   *string `json:"wal_status,omitempty"`
	SafeWalSize *int64  `json:"safe_wal_size,omitempty"`
}

// nil means "unknown", not "no lag"/"no state": an idle standby has NULL lag, a
// state='backup' walsender (pg_basebackup) has NULL LSNs, and without
// pg_read_all_stats every column but pid comes back NULL. ApplicationName is
// coalesced to "" in SQL so the unprivileged row still hashes stably. pid is
// volatile and omitted.
type ReplicationPeerActivity struct {
	ApplicationName string   `json:"application_name"`
	ClientAddr      *string  `json:"client_addr,omitempty"`
	State           *string  `json:"state,omitempty"`
	SyncState       *string  `json:"sync_state,omitempty"`
	SentLSN         *string  `json:"sent_lsn,omitempty"`
	WriteLSN        *string  `json:"write_lsn,omitempty"`
	FlushLSN        *string  `json:"flush_lsn,omitempty"`
	ReplayLSN       *string  `json:"replay_lsn,omitempty"`
	ReplayLagBytes  *int64   `json:"replay_lag_bytes,omitempty"`
	WriteLagMs      *float64 `json:"write_lag_ms,omitempty"`
	FlushLagMs      *float64 `json:"flush_lag_ms,omitempty"`
	ReplayLagMs     *float64 `json:"replay_lag_ms,omitempty"`
}

// One row of pg_stat_wal. Fields removed or added across majors are pointers,
// absent when the server does not have the column.
type (
	WalActivity struct {
		WalRecords       int64      `json:"wal_records"`
		WalFPI           int64      `json:"wal_fpi"`
		WalBytes         int64      `json:"wal_bytes"`
		WalBuffersFull   int64      `json:"wal_buffers_full"`
		StatsReset       *time.Time `json:"stats_reset,omitempty"`
		WalWrite         *int64     `json:"wal_write,omitempty"`
		WalSync          *int64     `json:"wal_sync,omitempty"`
		WalWriteTime     *float64   `json:"wal_write_time,omitempty"`
		WalSyncTime      *float64   `json:"wal_sync_time,omitempty"`
		WalFPIBytes      *int64     `json:"wal_fpi_bytes,omitempty"`
		TrackWalIOTiming *bool      `json:"track_wal_io_timing,omitempty"`
		WalSyncMethod    *string    `json:"wal_sync_method,omitempty"`
	}

	// One row of pg_stat_bgwriter; backend counters are PG16 and older.
	BgwriterActivity struct {
		BuffersClean        int64      `json:"buffers_clean"`
		MaxwrittenClean     int64      `json:"maxwritten_clean"`
		BuffersAlloc        int64      `json:"buffers_alloc"`
		StatsReset          *time.Time `json:"stats_reset,omitempty"`
		BuffersBackend      *int64     `json:"buffers_backend,omitempty"`
		BuffersBackendFsync *int64     `json:"buffers_backend_fsync,omitempty"`
	}
)

// Checkpoint counters; PG17 moved them from pg_stat_bgwriter to pg_stat_checkpointer
// under renamed columns, so View records which catalog answered.
type CheckpointerActivity struct {
	CheckpointsTimed int64  `json:"checkpoints_timed"`
	CheckpointsReq   int64  `json:"checkpoints_req"`
	View             string `json:"view"`
	// PG17+ CheckpointsTimed includes skipped checkpoints; NumDone (PG18+) is comparable.
	CheckpointWriteTime *float64   `json:"checkpoint_write_time,omitempty"`
	CheckpointSyncTime  *float64   `json:"checkpoint_sync_time,omitempty"`
	BuffersCheckpoint   *int64     `json:"buffers_checkpoint,omitempty"`
	RestartpointsTimed  *int64     `json:"restartpoints_timed,omitempty"`
	RestartpointsReq    *int64     `json:"restartpoints_req,omitempty"`
	RestartpointsDone   *int64     `json:"restartpoints_done,omitempty"`
	NumDone             *int64     `json:"num_done,omitempty"`
	SlruWritten         *int64     `json:"slru_written,omitempty"`
	StatsReset          *time.Time `json:"stats_reset,omitempty"`
}

// pg_stat_io rows (PG16+); row columns the server never populates are nil.
type (
	IoActivity struct {
		Rows          []IoActivityEntry `json:"rows,omitempty"`
		StatsReset    *time.Time        `json:"stats_reset,omitempty"`
		TrackIOTiming *bool             `json:"track_io_timing,omitempty"`
	}

	IoActivityEntry struct {
		BackendType   string   `json:"backend_type"`
		Object        string   `json:"object"`
		Context       string   `json:"context"`
		Reads         *int64   `json:"reads,omitempty"`
		ReadTime      *float64 `json:"read_time,omitempty"`
		Writes        *int64   `json:"writes,omitempty"`
		WriteTime     *float64 `json:"write_time,omitempty"`
		Writebacks    *int64   `json:"writebacks,omitempty"`
		WritebackTime *float64 `json:"writeback_time,omitempty"`
		Extends       *int64   `json:"extends,omitempty"`
		ExtendTime    *float64 `json:"extend_time,omitempty"`
		OpBytes       *int64   `json:"op_bytes,omitempty"`
		ReadBytes     *int64   `json:"read_bytes,omitempty"`
		WriteBytes    *int64   `json:"write_bytes,omitempty"`
		ExtendBytes   *int64   `json:"extend_bytes,omitempty"`
		Hits          *int64   `json:"hits,omitempty"`
		Evictions     *int64   `json:"evictions,omitempty"`
		Reuses        *int64   `json:"reuses,omitempty"`
		Fsyncs        *int64   `json:"fsyncs,omitempty"`
		FsyncTime     *float64 `json:"fsync_time,omitempty"`
	}
)

// The oldest xmin at capture, one row per holder. Nil means the read failed or
// predates this field; non-nil with no Holders means captured and none found.
type XminHorizon struct {
	Holders []XminHolder `json:"holders,omitempty"` // oldest first, capped at 10
}

// One process or object holding the xmin horizon. Several rows at the same xmin
// are normal: a writer's xid, a REPEATABLE READ snapshot taken while it was open,
// and a query that started meanwhile all pin it, and ending one does not move it.
type XminHolder struct {
	Kind   string `json:"kind"`   // backend | prepared | slot
	Source string `json:"source"` // backend_xid | backend_xmin | prepared_xid | slot_xmin
	Xmin   int64  `json:"xmin"`
	Age    int64  `json:"age"` // age(xmin) at capture, in xids, not seconds

	PID         *int64     `json:"pid,omitempty"`
	Database    string     `json:"database,omitempty"`
	User        string     `json:"user,omitempty"` // prepared: owner
	Application string     `json:"application,omitempty"`
	State       string     `json:"state,omitempty"` // slot: active | inactive
	Type        string     `json:"type,omitempty"`  // backend_type, or slot_type
	Name        string     `json:"name,omitempty"`  // slot name, or prepared gid
	Since       *time.Time `json:"since,omitempty"` // xact_start | prepared | inactive_since (PG17+)
}

// Identifies the node that produced an ActivityStatsSnapshot
type NodeIdentity struct {
	Source    string    `json:"source"`
	Label     *string   `json:"label,omitempty"`
	IsStandby bool      `json:"is_standby"`
	PgVersion string    `json:"pg_version"`
	Timestamp time.Time `json:"timestamp"`
	// distinguishes two members of one cluster; system_identifier cannot
	PostmasterStartTime *time.Time `json:"postmaster_start_time,omitempty"`
	ServerAddr          string     `json:"server_addr,omitempty"`
	// label declared a read pool at capture; outside the content hash, so
	// marking a row never makes it look new
	Pool bool `json:"pool,omitempty"`
}

type TableSizingEntry struct {
	Table  QualifiedName `json:"table"`
	Sizing TableSizing   `json:"sizing"`
	// see IndexSizingEntry.Bloat
	Bloat *BloatEstimate `json:"bloat,omitempty"`
}

type IndexSizingEntry struct {
	Table  QualifiedName `json:"table"`
	Index  string        `json:"index"`
	Sizing IndexSizing   `json:"sizing"`
	// derived at capture, kept out of the content hash; nil for non-btree/pre-ANALYZE
	Bloat *BloatEstimate `json:"bloat,omitempty"`
}

type BloatEstimate struct {
	BloatRatio    float64 `json:"bloat_ratio"`
	ExpectedPages int64   `json:"expected_pages"`
	ActualPages   int64   `json:"actual_pages"`
	// index-key width for index entries, heap row width for table entries
	AvgTupleWidth int   `json:"avg_tuple_width"`
	SizeBytes     int64 `json:"size_bytes"`
	Approximate   bool  `json:"approximate,omitempty"`
}

type (
	ColumnStatsEntry struct {
		Table  QualifiedName `json:"table"`
		Column string        `json:"column"`
		// true for the with-children pg_stats row; an inheritance parent can carry
		// both false (own heap) and true (own heap + children) for one column.
		// omitempty keeps pre-fix hashes stable.
		Inherited bool        `json:"inherited,omitempty"`
		Stats     ColumnStats `json:"stats"`
	}

	// Extended statistics data, kept as text for pg_restore_extended_stats.
	// Definition and StxKeys describe the source layout so injection can prove
	// the target's key order before restoring positional payloads.
	ExtendedStatsEntry struct {
		Table      QualifiedName `json:"table"`
		Statistics QualifiedName `json:"statistics"`
		Inherited  bool          `json:"inherited,omitempty"`
		// every column the object touches, expressions included
		Columns []string `json:"columns"`
		// pg_get_statisticsobjdef_columns: key list in stxkeys order
		Definition string `json:"definition,omitempty"`
		// pg_statistic_ext.stxkeys: positive attnums only, in key order.
		// Expressions follow as -1, -2, ... in Definition order.
		StxKeys      []int16 `json:"stxkeys,omitempty"`
		NDistinct    *string `json:"n_distinct,omitempty"`
		Dependencies *string `json:"dependencies,omitempty"`
		MCVValues    *string `json:"mcv_values,omitempty"`
		MCVFreqs     *string `json:"mcv_freqs,omitempty"`
		MCVBaseFreqs *string `json:"mcv_base_freqs,omitempty"`
	}

	TableActivityEntry struct {
		Table    QualifiedName `json:"table"`
		Activity TableActivity `json:"activity"`
	}

	IndexActivityEntry struct {
		Table    QualifiedName `json:"table"`
		Index    string        `json:"index"`
		Activity IndexActivity `json:"activity"`
	}
)

type (
	// Persisted planner inputs; schema_ref_hash binds rows to a SchemaSnapshot
	PlannerStatsSnapshot struct {
		FormatVersion int       `json:"format_version"`
		SchemaRefHash string    `json:"schema_ref_hash"`
		ContentHash   string    `json:"content_hash"`
		Database      string    `json:"database"`
		Timestamp     time.Time `json:"timestamp"`
		// Server banner at planner capture. Additive and outside the digest:
		// an upgrade between schema and planner captures must not mislabel the
		// stats, but must also not move historical hashes.
		PgVersion string `json:"pg_version,omitempty"`
		// next-xid/next-multixact at capture; reference points for deriving the per-table
		// ages. volatile, so excluded from ComputePlannerContentHash to preserve dedup.
		DatabaseXid   int64                `json:"database_xid,omitempty"`
		DatabaseMxid  int64                `json:"database_mxid,omitempty"`
		Tables        []TableSizingEntry   `json:"tables"`
		Indexes       []IndexSizingEntry   `json:"indexes"`
		Columns       []ColumnStatsEntry   `json:"columns"`
		ExtendedStats []ExtendedStatsEntry `json:"extended_stats,omitempty"`
		// Hashed here, not on the schema: the schema digest only moves on DDL, so a
		// postgresql.conf change never reaches a reader through it. SchemaSnapshot keeps its
		// own copy, the values as of the capture that wrote the row or a later pull's refresh.
		GUCs    []GucSetting `json:"gucs,omitempty"`
		Masking *MaskingInfo `json:"masking,omitempty"`
	}

	MaskingInfo struct {
		Applied             bool   `json:"applied"` // a policy was in effect
		ColumnsMasked       int    `json:"columns_masked,omitempty"`
		ExtendedStatsMasked int    `json:"extended_stats_masked,omitempty"`
		JSONBStripped       bool   `json:"jsonb_mcv_stripped"` // always-on capture-time strip, policy-independent
		PolicySHA256        string `json:"policy_sha256,omitempty"`
	}
)

type (
	// Persisted per-node activity counters
	ActivityStatsSnapshot struct {
		FormatVersion int                  `json:"format_version"`
		SchemaRefHash string               `json:"schema_ref_hash"`
		ContentHash   string               `json:"content_hash"`
		Node          NodeIdentity         `json:"node"`
		Tables        []TableActivityEntry `json:"tables"`
		Indexes       []IndexActivityEntry `json:"indexes"`
		// Database-scoped, best-effort: nil/empty on read failure rather than failing
		// the whole capture; omitempty keeps absence distinct from a real zero.
		Database *DatabaseActivity `json:"database,omitempty"`
		// omitempty drops a len==0 slice nil or not, so ReadOK carries "checked, zero
		// slots" vs "never checked". Never set ReplicationSlots without ReadOK=true —
		// ComputeActivityContentHash hashes them as a pair.
		ReplicationSlots       []ReplicationSlotActivity `json:"replication_slots,omitempty"`
		ReplicationSlotsReadOK *bool                     `json:"replication_slots_read_ok,omitempty"`
		// Hashed as a pair; never set ReplicationPeers without ReadOK=true.
		ReplicationPeers       []ReplicationPeerActivity `json:"replication_peers,omitempty"`
		ReplicationPeersReadOK *bool                     `json:"replication_peers_read_ok,omitempty"`
		Checkpointer           *CheckpointerActivity     `json:"checkpointer,omitempty"`
		XminHorizon            *XminHorizon              `json:"xmin_horizon,omitempty"`
		Wal                    *WalActivity              `json:"wal,omitempty"`
		Bgwriter               *BgwriterActivity         `json:"bgwriter,omitempty"`
		Io                     *IoActivity               `json:"io,omitempty"`
	}

	// Before grouping, these are one queryid's counters. New fields must also go
	// into ComputeQueryStatsContentHash's sort.
	QueryStatsMember struct {
		QueryID         int64   `json:"queryid"`
		Calls           int64   `json:"calls"`
		TotalExecTimeMs float64 `json:"total_exec_time_ms,omitempty"`
		Rows            int64   `json:"rows,omitempty"`
		// Temp blocks: the sorts and hashes that spilled out of work_mem. Always
		// available (no track_io_timing gate), unlike the shared block TIMINGS.
		// Pointers, and omitted when nil, so a blob written before these existed stays
		// byte-identical and reads as unknown rather than as "spilled nothing".
		TempBlksRead         *int64   `json:"temp_blks_read,omitempty"`
		TempBlksWritten      *int64   `json:"temp_blks_written,omitempty"`
		SharedBlksHit        *int64   `json:"shared_blks_hit,omitempty"`
		SharedBlksRead       *int64   `json:"shared_blks_read,omitempty"`
		SharedBlksDirtied    *int64   `json:"shared_blks_dirtied,omitempty"`
		SharedBlksWritten    *int64   `json:"shared_blks_written,omitempty"`
		SharedBlkReadTimeMs  *float64 `json:"shared_blk_read_time_ms,omitempty"`
		SharedBlkWriteTimeMs *float64 `json:"shared_blk_write_time_ms,omitempty"`
		StddevExecTimeMs     *float64 `json:"stddev_exec_time_ms,omitempty"`
	}

	// One qshape cluster: an ORM-collapsed query shape with per-node pg_stat_statements rollup
	QueryStatsEntry struct {
		Fingerprint     string             `json:"fingerprint"`
		Canonical       string             `json:"canonical"`
		Members         []QueryStatsMember `json:"members,omitempty"`
		Calls           int64              `json:"calls"`
		TotalExecTimeMs float64            `json:"total_exec_time_ms,omitempty"`
		Rows            int64              `json:"rows,omitempty"`
		// No mean: mean_exec_time averages since pg_stat_statements' own reset, not
		// any window the reader is looking at; derive from TotalExecTimeMs/Calls.
		// Summed over Members, nil unless every member carried them.
		TempBlksRead    *int64 `json:"temp_blks_read,omitempty"`
		TempBlksWritten *int64 `json:"temp_blks_written,omitempty"`
		// Only captures predating the toplevel filter populate these.
		NestedCalls      int64   `json:"nested_calls,omitempty"`
		NestedExecTimeMs float64 `json:"nested_exec_time_ms,omitempty"`
		// Labels from the query's leading comment, classified through qshape's tag
		// policy. RegresqlMeta is unscreened free text, unlike Owners — untrusted.
		Owners         map[string]string          `json:"owners,omitempty"`
		RegresqlMeta   map[string]string          `json:"regresql_meta,omitempty"`
		DynamicTagKeys []DynamicTagKeyObservation `json:"dynamic_tag_keys,omitempty"`
	}

	// Key-only observation of a withheld tag key (deny-listed or literal-shaped value).
	DynamicTagKeyObservation struct {
		Key                  string `json:"key"`
		ValueCardinalitySeen int    `json:"value_cardinality_seen"`
	}

	// One pg_stat_statements_info read. The view is pgss 1.9+; below that the
	// whole struct is absent (nil), never zero — a zero would invent a reset epoch.
	QueryStatsInfo struct {
		StatsReset time.Time `json:"stats_reset"`
		Dealloc    int64     `json:"dealloc"`
	}

	// Persisted per-node pg_stat_statements rollup, fingerprinted via qshape
	QueryStatsSnapshot struct {
		FormatVersion int    `json:"format_version"`
		SchemaRefHash string `json:"schema_ref_hash"`
		ContentHash   string `json:"content_hash"`
		// qshape.GroupingVersion at capture; 0 for rows predating this field.
		QshapeVersion int `json:"qshape_version,omitempty"`
		// CaptureRuleVersion at capture; 0 for rows predating this field.
		CaptureRuleVersion int `json:"capture_rule_version,omitempty"`
		// raw rows the row-capped fetch returned, pre-grouping; len(Queries) can't
		// say by how much the capture missed.
		RawRows int `json:"raw_rows,omitempty"`
		// LIMIT applied to the pg_stat_statements fetch; 0 on rows predating this
		// field, which captured at the fixed 500-row default.
		RowCap int `json:"row_cap,omitempty"`
		// pg_stat_statements.max at capture — the number that explains a dealloc;
		// nil when the role can't read it.
		PgssMax       *int    `json:"pgss_max,omitempty"`
		PgssTrack     *string `json:"pgss_track,omitempty"`
		TrackIOTiming *bool   `json:"track_io_timing,omitempty"`
		// pg_stat_statements.track_planning (1.8+); nis is absent
		PgssTrackPlanning *bool `json:"pgss_track_planning,omitempty"`
		// block_size, which is what turns the temp-block counts into bytes. A
		// compile-time GUC, almost always 8192; nil when the role could not read it,
		// and a consumer then reports blocks rather than assuming.
		BlockSize *int `json:"block_size,omitempty"`
		// caps the query text pgss/pg_stat_activity store; longer queries truncate.
		TrackActivityQuerySize *int `json:"track_activity_query_size,omitempty"`
		// true when the fetch filtered on pgss's toplevel flag (1.9+, PG14+);
		// absent means unfiltered (pre-filter captures and pgss < 1.9).
		ToplevelOnly bool `json:"toplevel_only,omitempty"`
		// info view read around the row-capped fetch; pgss isn't MVCC-consistent
		// with it, so differing values mean the capture straddled a reset.
		InfoBefore *QueryStatsInfo   `json:"info_before,omitempty"`
		InfoAfter  *QueryStatsInfo   `json:"info_after,omitempty"`
		Node       NodeIdentity      `json:"node"`
		Queries    []QueryStatsEntry `json:"queries"`
	}
)
