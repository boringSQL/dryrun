package mcp

import (
	"encoding/json"
)

// Typed output envelopes for tools with a stable result shape. Their output
// schemas are generated via mcp.WithOutputSchema[T]; jsonschema-go emits
// additionalProperties:false, so these must be the exact wire shape.
type (
	tablePartitionSummary struct {
		Strategy string `json:"strategy"`
		Key      string `json:"key"`
		Children int    `json:"children"`
	}

	// Columns are on the table asked about, RefColumns on Table.
	relatedEdge struct {
		// Table is the quoted SQL identity, for pasting. TableSchema/TableName
		// are the catalog identity: a consumer joining these edges to anything
		// else needs them, and un-quoting Table gets mixed-case and dotted
		// names wrong.
		Table            string   `json:"table"`
		TableSchema      string   `json:"table_schema"`
		TableName        string   `json:"table_name"`
		Constraint       string   `json:"constraint"`
		Columns          []string `json:"columns"`
		RefColumns       []string `json:"ref_columns"`
		OnDelete         string   `json:"on_delete,omitempty"`
		OnUpdate         string   `json:"on_update,omitempty"`
		NotValid         bool     `json:"not_valid,omitempty"`
		Join             string   `json:"join,omitempty"`
		PartitionsFolded int      `json:"partitions_folded,omitempty"`

		// unquoted identity, for a follow-up call that has to resolve it
		target   edgeTarget
		deferred bool
	}

	findRelatedResult struct {
		Table           string        `json:"table"`
		Outgoing        []relatedEdge `json:"outgoing"`
		OutgoingCount   int           `json:"outgoing_count"`
		OutgoingOmitted int           `json:"outgoing_omitted,omitempty"`
		Incoming        []relatedEdge `json:"incoming"`
		IncomingCount   int           `json:"incoming_count"`
		IncomingOmitted int           `json:"incoming_omitted,omitempty"`
		Meta            *toolMeta     `json:"_meta,omitempty"`
	}

	// One object find_objects matched. Object is the qualified identity
	// (schema.table, or schema.table.column for a column or index); Table is
	// the owning table, so a caller can go straight to describe_table.
	objectMatch struct {
		Kind   string `json:"kind"`
		Schema string `json:"schema"`
		Name   string `json:"name"`
		Object string `json:"object"`
		Table  string `json:"table,omitempty"`
		// type name, index definition, function signature, enum labels
		Detail  string  `json:"detail,omitempty"`
		Comment *string `json:"comment,omitempty"`
		// which field the query hit: name, comment, definition or labels
		MatchedOn    string                 `json:"matched_on,omitempty"`
		RowsEstimate *int64                 `json:"rows_estimate,omitempty"`
		SizeBytes    *int64                 `json:"size_bytes,omitempty"`
		Partitioned  *tablePartitionSummary `json:"partitioned,omitempty"`
	}

	// Count is the pre-paging total, Objects the returned page.
	findObjectsResult struct {
		Query   string        `json:"query,omitempty"`
		Kind    string        `json:"kind,omitempty"`
		Objects []objectMatch `json:"objects"`
		Count   int           `json:"count"`
		Offset  int           `json:"offset,omitempty"`
		Meta    *toolMeta     `json:"_meta,omitempty"`
	}

	// Key-only observation of a withheld tag key (deny-listed or literal-shaped value).
	dynamicTagKey struct {
		Key                  string `json:"key"`
		ValueCardinalitySeen int    `json:"value_cardinality_seen"`
	}

	// One pg_stat_statements shape, tagged with its capture node; never merged
	// across nodes. PctOfTotalExecTime is computed pre-pagination, against
	// that node's own total exec time — not pooled across nodes.
	// Owners/RegresqlMeta/DynamicTagKeys come from the query's leading comment via
	// qshape's tag policy; RegresqlMeta is unscreened free text, not a vetted label.
	queryStatsEntry struct {
		Node       string `json:"node"`
		CapturedAt string `json:"captured_at"`
		// Different values mean different captured populations: not comparable.
		CaptureRuleVersion int               `json:"capture_rule_version,omitempty"`
		SchemaRefHash      string            `json:"schema_ref_hash"`
		Fingerprint        string            `json:"fingerprint"`
		Canonical          string            `json:"canonical"`
		CanonicalTruncated bool              `json:"canonical_truncated,omitempty"`
		Calls              int64             `json:"calls"`
		TotalExecTimeMs    float64           `json:"total_exec_time_ms,omitempty"`
		MeanExecTimeMs     float64           `json:"mean_exec_time_ms,omitempty"`
		Rows               int64             `json:"rows,omitempty"`
		RowsPerCall        float64           `json:"rows_per_call,omitempty"`
		PctOfTotalExecTime float64           `json:"pct_of_total_exec_time,omitempty"`
		NestedExecTimeMs   float64           `json:"nested_exec_time_ms,omitempty"`
		TopLevelExecTimeMs float64           `json:"toplevel_exec_time_ms,omitempty"`
		Owners             map[string]string `json:"owners,omitempty"`
		RegresqlMeta       map[string]string `json:"regresql_meta,omitempty"`
		DynamicTagKeys     []dynamicTagKey   `json:"dynamic_tag_keys,omitempty"`
	}

	// Count is the pre-paging total (after the min_calls/node filters), Queries the returned page.
	listTopQueriesResult struct {
		Queries []queryStatsEntry `json:"queries"`
		Count   int               `json:"count"`
		Offset  int               `json:"offset,omitempty"`
		Unknown bool              `json:"unknown,omitempty"`
		Reason  string            `json:"reason,omitempty"`
		Meta    *toolMeta         `json:"_meta,omitempty"`
	}
)

// Hand-written shallow schemas for tools whose payloads are dynamic maps
// (field filtering, per-kind shapes). Generated struct schemas would set
// additionalProperties:false and reject them at output validation, so these
// stay permissive and document the stable keys only.
var (
	metaProperty = `"_meta": {
		"type": "object",
		"description": "pg_version/database/mode envelope, plus schema_captured_at, planner_captured_at and activity_captured_at (oldest node, named in activity_oldest_node) where the answer comes from a snapshot; stats_pending_reschema: true marks a re-schema window (the timestamps above are the prior hash's, pending re-capture); ` + historyFieldDoc + ` May carry hint (prose) and next (pre-validated follow-up calls)."
	}`

	describeTableOutputSchema = json.RawMessage(`{
		"type": "object",
		"description": "Table detail. Sections vary with detail= and fields=: columns, indexes, constraints, stats, bloat, column_profiles, node_breakdown, partition_summary, partition_child_sizing. detail=stats and detail=full add vacuum (dead tuples, trigger points, effective autovacuum knobs, last vacuum/analyze) for a table over 10k rows, or one of unknown size (reltuples -1; trigger points and progress are 0). detail=relations returns schema, name and relations only -- outgoing and incoming foreign keys, each with a pasteable JOIN and its ON DELETE/ON UPDATE action. fields=[ddl] adds ddl (the CREATE TABLE and what finishes it), ddl_omitted (what the snapshot cannot reproduce) and, where the render failed, ddl_error. fields=[dependents] adds views and materialized views that read this table directly or through another view, with depth, the table columns at depth 1, and via (parent views) for deeper hops; available=false marks a snapshot taken before dependency capture.",
		"properties": {
			"schema": {"type": "string"},
			"name": {"type": "string"},
			"columns": {"type": "array"},
			"indexes": {"type": "array"},
			"constraints": {"type": "array"},
			"vacuum": {"type": "object"},
			"relations": {"type": "object"},
			"dependents": {"type": "object"},
			"column_profiles": {"type": "array"},
			"ddl": {"type": "string"},
			"ddl_omitted": {"type": "array"},
			"ddl_error": {"type": "string"},
			` + metaProperty + `
		},
		"additionalProperties": true
	}`)

	detectOutputSchema = json.RawMessage(`{
		"type": "object",
		"description": "kind=all: one {entries, count, truncated?, omitted?, not_measured?, note?} block per category (stale_stats, unused_indexes, anomalies, bloated_indexes, bloated_tables, vacuum_health); not_measured is true when the snapshot lacks the stream the detector needs. Single kind: the entries under the kind's key plus count/truncated/omitted at the top level; offset echoes the page start when paged.",
		"properties": {
			"count": {"type": "integer"},
			"truncated": {"type": "boolean"},
			"omitted": {"type": "integer"},
			"offset": {"type": "integer"},
			` + metaProperty + `
		},
		"additionalProperties": true
	}`)

	lintSchemaOutputSchema = json.RawMessage(`{
		"type": "object",
		"description": "Requested sections only: conventions (rule_groups; items dropped in summary view) and audit (full report, or by_rule counts in summary view).",
		"properties": {
			"conventions": {"type": "object"},
			"audit": {"type": "object"},
			` + metaProperty + `
		},
		"additionalProperties": true
	}`)

	checkMigrationOutputSchema = json.RawMessage(`{
		"type": "object",
		"description": "checks holds one entry per DDL operation identified in the input: operation, safety, lock_type/lock_duration, and recommendation always; rationale (reason, plus note where one applies) is the same finding as structured fields rather than prose; safer_sql where a mechanical rewrite exists. table, version_behavior and rollback_ddl are omitted when not applicable to that operation. Empty only when the input contains no DDL statements at all. framework names the migration file format detected in ddl (plain, goose, dbmate or tern) and direction which half was analyzed. unvalidated_constraints lists NOT VALID constraints already on the table (from the snapshot or earlier in the input), once per table; SET NOT NULL and VALIDATE CONSTRAINT verdicts use constraint validity from the snapshot and earlier statements. lock_note appears once, on the first check that takes ACCESS EXCLUSIVE when no SET lock_timeout precedes it: the lock queue behind a long-running transaction, not the DDL itself, is what stalls a table. sizing_context is present only when the verdict assumed the worst-case table size because the sizing was missing or untrustworthy: no_snapshot, missing_planner, stale_planner or missing_sizing; it is absent when a known-small table softened the verdict or the verdict does not depend on table size. migration_sql bundles the analyzed half as one runnable file -- unsafe statements replaced by safer_sql, safe ones (e.g. SET, DROP INDEX, DROP CONSTRAINT) passed through unchanged, and the other half of a goose/dbmate/tern file preserved verbatim; present only when at least one check is unsafe and every unsafe check has a rewrite. A statement type check_migration cannot analyze, a BEGIN/COMMIT/ROLLBACK (which the file cannot safely wrap a rewrite in), or a tern file whose rewrite needs CONCURRENTLY (which tern cannot run) suppresses migration_sql rather than emitting a file that would fail.",
		"properties": {
			"checks": {"type": "array"},
			"migration_sql": {"type": "string"},
			"framework": {"type": "string"},
			"direction": {"type": "string"},
			` + metaProperty + `
		},
		"additionalProperties": true
	}`)

	snapshotDiffOutputSchema = json.RawMessage(`{
		"type": "object",
		"description": "Diff between two snapshots: refs, headline summary, ranked per-object deltas for the requested kind, correlated planner/activity drift, and per-node query-shape drift (query_delta) whose means are over the window rather than since pg_stat_statements last reset; entries carry buffer counters and blocks-per-call means, with block_size once per node delta. Query deltas carry caveat_codes (short_window, weekend, one_off_heavy) that qualify how far a window's numbers can be read without refusing them; summary.query_caveat_codes lists them across nodes. Full view adds raw per-row deltas; flat query shapes are omitted (counted in flat_entries) and canonical SQL is cut at 300 bytes with a trailing ellipsis.",
		"properties": {
			` + metaProperty + `
		},
		"additionalProperties": true
	}`)

	snapshotLogOutputSchema = json.RawMessage(`{
		"type": "object",
		"description": "Schema versions newest first, each with hash, latest~N ref_name, taken_at, lived_seconds, optional delta against its predecessor (absent when oldest or delta_omitted), and the captures clustered under it (at, nodes with offset_seconds, summaries computed on demand without writing history). older counts matching versions beyond this page; truncated_by is limit or bytes with limit_applied; orphans are captures bound to no stored schema and appear on the first page only. Empty versions means no matching schema versions; orphans may still be present when schemas were pruned.",
		"properties": {
			"versions": {"type": "array"},
			"orphans": {"type": "array"},
			"older": {"type": "integer"},
			"truncated_by": {"type": "string"},
			"limit_applied": {"type": "integer"},
			` + metaProperty + `
		},
		"additionalProperties": true
	}`)

	snapshotNodesOutputSchema = json.RawMessage(`{
		"type": "object",
		"description": "Node inventory from local history: nodes and count, each with label, role (unknown when unrecorded), pg_version, streams, last_capture (empty when corrupt/unknown), activity_rows, query_rows, members/fingerprinted_rows (fingerprinted_rows=0 means members is unknown; 1 is a provisional single sighting), oscillating, pool, regressions, orphan_rows, corrupt_rows, role_flipped and stale; warnings lists the anomalies the CLI prints beside the table.",
		"properties": {
			"nodes": {"type": "array"},
			"count": {"type": "integer"},
			"warnings": {"type": "array"},
			` + metaProperty + `
		},
		"additionalProperties": true
	}`)
)
