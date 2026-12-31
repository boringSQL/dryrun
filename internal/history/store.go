package history

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/boringsql/dryrun/internal/schema"
)

// PRAGMA user_version; 1-2 were the rust codebase, need to restart from 3.
// Purely additive tables (CREATE TABLE IF NOT EXISTS, no rename/drop) don't bump this.
// 4: UNIQUE(project_id, database_id, content_hash) on query_stats
// 5: captured_locally on every row table, so --due ignores pulled rows
// 6: planner_stats rebuilt, UNIQUE scoped to (project_id, database_id, content_hash)
const HistorySchemaVersion = 6

type (
	Compat int

	Store struct {
		db     *sql.DB
		compat Compat
	}

	SnapshotSummary struct {
		ID               int64        `json:"id"`
		Kind             SnapshotKind `json:"kind"`
		DBURLHash        string       `json:"db_url_hash,omitempty"`
		Timestamp        time.Time    `json:"timestamp"`
		PayloadTimestamp time.Time    `json:"-"`
		ContentHash      string       `json:"content_hash"`
		DependenciesHash string       `json:"dependencies_hash,omitempty"`
		Database         string       `json:"database,omitempty"`
		SchemaRefHash    string       `json:"schema_ref_hash,omitempty"`
		NodeLabel        string       `json:"node_label,omitempty"`
		ProjectID        *string      `json:"project_id,omitempty"`
		DatabaseID       *string      `json:"database_id,omitempty"`
	}
)

const (
	CompatOK    Compat = iota // this build's format
	CompatNewer               // written by a newer dryrun
)

func (c Compat) String() string {
	if c == CompatNewer {
		return "newer"
	}
	return "ok"
}

func (s *Store) Compat() Compat { return s.compat }

// Opens (or creates) sqlite history db at path; refuses a foreign (rust-era) file
func Open(path string) (*Store, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("cannot create directory: %w", err)
	}

	// the MCP server polls this file while the CLI writes it; the pragma rides
	// the DSN so every pooled connection gets it, not just the first one
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, fmt.Errorf("cannot open history db: %w", err)
	}

	s := &Store{db: db}

	// old rust db: refuse before migrate() can bolt columns onto a schema we don't own
	foreign, err := isForeignStore(db)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if foreign {
		_ = db.Close()
		return nil, fmt.Errorf("history db %s was created by an older dryrun and cannot be read; "+
			"move it aside and re-run 'dryrun init' or 'dryrun snapshot pull'", path)
	}

	// journal_mode rewrites the file — must run after the legacy-db check above
	journal := enableWAL(db)

	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	s.compat = stampVersion(db)

	slog.Debug("history store opened", "path", path, "compat", s.compat, "journal", journal)
	return s, nil
}

// WAL keeps mcp-serve reads off SQLITE_BUSY during captures; a fs that refuses
// the switch stays on the rollback journal.
func enableWAL(db *sql.DB) string {
	var journal string
	if err := db.QueryRow(hq("pragma-journal-mode-wal")).Scan(&journal); err != nil {
		slog.Debug("history db stays on the rollback journal", "err", err)
		if err := db.QueryRow(hq("pragma-journal-mode")).Scan(&journal); err != nil {
			return "unknown"
		}
	}
	return journal
}

// true if this looks like an old rust history.db, not ours
func isForeignStore(db *sql.DB) (bool, error) {
	var name string
	err := db.QueryRow(hq("foreign-store-snapshots")).Scan(&name)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect history db: %w", err)
	}

	rows, err := db.Query(hq("pragma-table-info-snapshots"))
	if err != nil {
		return false, fmt.Errorf("inspect snapshots table: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			cid     int
			cname   string
			ctype   string
			notnull int
			dflt    sql.NullString
			pk      int
		)
		if err := rows.Scan(&cid, &cname, &ctype, &notnull, &dflt, &pk); err != nil {
			return false, err
		}
		if cname == "db_url_hash" {
			return false, nil
		}
	}
	return true, rows.Err()
}

// save our schema version into the db
func stampVersion(db *sql.DB) Compat {
	var v int
	if err := db.QueryRow(hq("pragma-user-version")).Scan(&v); err != nil {
		return CompatOK
	}
	if v > HistorySchemaVersion {
		return CompatNewer
	}
	if v != HistorySchemaVersion {
		_, _ = db.Exec(hq("pragma-set-user-version"))
	}
	return CompatOK
}

// Opens $DRYRUN_HISTORY_DB, else .dryrun/history.db in cwd
func OpenDefault() (*Store, error) {
	path, err := DefaultHistoryPath()
	if err != nil {
		return nil, err
	}
	return Open(path)
}

type (
	// tableDesc collapses the four near-identical snapshot tables into one shape.
	// snapshots carries database_name/db_url_hash and self-refs its content hash;
	// the stats tables carry schema_ref_hash and (activity/query) node_source.
	tableDesc struct {
		tag        SnapshotKindTag
		table      string
		payloadCol string // snapshot_json or payload_json
		perNode    bool   // true for activity & query
		detailNoun string // error-message noun
	}

	rowScanner interface {
		Scan(...any) error
	}
)

var (
	allKinds = []tableDesc{
		{tag: KindSchema, table: "snapshots", payloadCol: "snapshot_json", detailNoun: "schema"},
		{tag: KindPlanner, table: "planner_stats", payloadCol: "payload_json", detailNoun: "planner"},
		{tag: KindActivity, table: "activity_stats", payloadCol: "payload_json", perNode: true, detailNoun: "activity"},
		{tag: KindQuery, table: "query_stats", payloadCol: "payload_json", perNode: true, detailNoun: "query stats"},
	}
)

// descFor maps a kind tag to its descriptor; callers pass in a known tag.
func descFor(tag SnapshotKindTag) (tableDesc, bool) {
	if int(tag) >= 0 && int(tag) < len(allKinds) && allKinds[tag].tag == tag {
		return allKinds[tag], true
	}
	return tableDesc{}, false
}

// mustDesc is descFor for call sites holding a compile-time-known tag.
func mustDesc(tag SnapshotKindTag) tableDesc {
	return allKinds[tag]
}

// scanSummary reads the projection above; callers rely on a bad timestamp
// surfacing.
func scanSummary(rows rowScanner, tag SnapshotKindTag) (SnapshotSummary, error) {
	var (
		ss        SnapshotSummary
		tsStr     string
		label     string
		pid       sql.NullString
		did       sql.NullString
		depsHash  sql.NullString
		payloadTS sql.NullString
	)
	if err := rows.Scan(&ss.ID, &ss.DBURLHash, &tsStr, &ss.ContentHash, &ss.Database,
		&ss.SchemaRefHash, &label, &pid, &did, &depsHash, &payloadTS); err != nil {
		return ss, err
	}
	ss.DependenciesHash = depsHash.String
	t, err := time.Parse(time.RFC3339, tsStr)
	if err != nil {
		return ss, fmt.Errorf("bad timestamp %q: %w", tsStr, err)
	}
	ss.Timestamp = t
	// older writes carry no payload time; the version time stands in
	ss.PayloadTimestamp = t
	if at, ok := parseHistoryTS(payloadTS.String); ok {
		ss.PayloadTimestamp = at
	}
	switch tag {
	case KindSchema:
		ss.Kind = SchemaKind()
	case KindPlanner:
		ss.Kind = PlannerKind()
	case KindActivity:
		ss.Kind = ActivityKind(label)
		ss.NodeLabel = label
	case KindQuery:
		ss.Kind = QueryKind(label)
		ss.NodeLabel = label
	}
	if pid.Valid {
		v := pid.String
		ss.ProjectID = &v
	}
	if did.Valid {
		v := did.String
		ss.DatabaseID = &v
	}
	return ss, nil
}

// refPayload resolves a SnapshotRef to the raw payload JSON of one row. The
// caller unmarshals into its own concrete type.
func (s *Store) refPayload(ctx context.Context, key SnapshotKey, d tableDesc, nodeLabel string, at SnapshotRef) (string, error) {
	pid := string(key.ProjectID)
	did := string(key.DatabaseID)

	suffix := d.tag.String()
	args := []any{pid, did}
	if d.perNode && nodeLabel != "" {
		suffix += "-node"
		args = append(args, nodeLabel)
	}

	var (
		jsonStr string
		err     error
		detail  string
	)
	switch at.Kind {
	case RefLatest:
		detail = "latest " + d.detailNoun
		err = s.db.QueryRowContext(ctx, hq("ref-latest-"+suffix), args...).Scan(&jsonStr)
	case RefAt:
		detail = fmt.Sprintf("%s at-or-before %s", d.detailNoun, at.At.Format(time.RFC3339))
		args = append(args, formatHistoryTS(at.At))
		err = s.db.QueryRowContext(ctx, hq("ref-at-"+suffix), args...).Scan(&jsonStr)
	case RefHash:
		detail = fmt.Sprintf("%s hash %s", d.detailNoun, at.Hash)
		// git-style prefix match; content twins resolve newest-wins
		var hash string
		if hash, err = resolveHashPrefix(ctx, s.db, at.Hash,
			hq("ref-prefix-"+suffix),
			append(append([]any{}, args...), likePrefix(at.Hash))...); err == nil {
			err = s.db.QueryRowContext(ctx, hq("ref-hash-"+suffix),
				append(args, hash)...).Scan(&jsonStr)
		}
	case RefIndex:
		detail = fmt.Sprintf("%s latest~%d", d.detailNoun, at.Index)
		args = append(args, at.Index)
		err = s.db.QueryRowContext(ctx, hq("ref-index-"+suffix), args...).Scan(&jsonStr)
	default:
		return "", fmt.Errorf("unknown SnapshotRef kind: %d", at.Kind)
	}

	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("%w (%s)", ErrSnapshotNotFound, detail)
	}
	if err != nil {
		return "", err
	}
	return jsonStr, nil
}

// listKind scans newest-first summaries of one kind, optionally node-scoped.
func (s *Store) listKind(ctx context.Context, key SnapshotKey, d tableDesc, nodeLabel string, rng TimeRange) ([]SnapshotSummary, error) {
	suffix := d.tag.String()
	args := []any{string(key.ProjectID), string(key.DatabaseID)}
	if d.perNode && nodeLabel != "" {
		suffix += "-node"
		args = append(args, nodeLabel)
	}
	from, to := "", "9999-12-31T23:59:59Z"
	if rng.From != nil {
		from = formatHistoryTS(*rng.From)
	}
	if rng.To != nil {
		to = formatHistoryTS(*rng.To)
	}
	args = append(args, from, to)

	rows, err := s.db.QueryContext(ctx, hq("list-"+suffix), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []SnapshotSummary
	for rows.Next() {
		ss, err := scanSummary(rows, d.tag)
		if err != nil {
			return nil, err
		}
		out = append(out, ss)
	}
	return out, rows.Err()
}

// latestKind reads one row instead of scanning the whole history.
func (s *Store) latestKind(ctx context.Context, key SnapshotKey, d tableDesc, nodeLabel string) (*SnapshotSummary, error) {
	suffix := d.tag.String()
	args := []any{string(key.ProjectID), string(key.DatabaseID)}
	if d.perNode && nodeLabel != "" {
		suffix += "-node"
		args = append(args, nodeLabel)
	}

	ss, err := scanSummary(s.db.QueryRowContext(ctx, hq("latest-summary-"+suffix), args...), d.tag)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &ss, nil
}

// resolvePrefixMatches gathers prefix matches across the requested tables
// (defaults to all four), newest-first, and collapses content twins.
func (s *Store) resolvePrefixMatches(ctx context.Context, key SnapshotKey, hashPrefix string, kinds ...tableDesc) ([]SnapshotSummary, error) {
	if len(kinds) == 0 {
		kinds = allKinds
	}
	pid := string(key.ProjectID)
	did := string(key.DatabaseID)
	like := likePrefix(hashPrefix)

	var matches []SnapshotSummary
	for _, d := range kinds {
		err := func() error {
			rows, err := s.db.QueryContext(ctx, hq("resolve-prefix-"+d.tag.String()),
				pid, did, like)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				ss, serr := scanSummary(rows, d.tag)
				if serr != nil {
					return serr
				}
				matches = append(matches, ss)
			}
			return rows.Err()
		}()
		if err != nil {
			return nil, err
		}
	}
	return dedupeContentTwins(matches), nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) migrate() error {
	// A newer dryrun may have dropped constraints this build still creates, so
	// touching its schema either fails the open or silently re-imposes them.
	// Open() classifies it CompatNewer right after this returns.
	var userVersion int
	if err := s.db.QueryRow(hq("pragma-user-version")).Scan(&userVersion); err == nil && userVersion > HistorySchemaVersion {
		return nil
	}

	_, err := s.db.Exec(hq("migrate-schema"))
	if err != nil {
		return fmt.Errorf("migration failed: %w", err)
	}

	// in-place upgrade for legacy history.db: columns added nullable; legacy rows stay NULL
	for _, name := range []string{
		"migrate-add-column-snapshots-project-id",
		"migrate-add-column-snapshots-database-id",
	} {
		if err := s.execIfMissingColumn(name); err != nil {
			return err
		}
	}
	// no ALTER for db_url_hash: isForeignStore refuses any snapshots table without it
	if _, err := s.db.Exec(hq("migrate-index-snapshots-db-url-hash")); err != nil {
		return fmt.Errorf("migration failed (idx_snapshots_db_url_hash): %w", err)
	}

	// v4 -> v5: existing rows backfill as local via DEFAULT 1
	for _, name := range []string{
		"migrate-add-column-snapshots-captured-locally",
		"migrate-add-column-planner-stats-captured-locally",
		"migrate-add-column-activity-stats-captured-locally",
		"migrate-add-column-query-stats-captured-locally",
	} {
		if err := s.execIfMissingColumn(name); err != nil {
			return err
		}
	}

	// v5 -> v6: inline UNIQUE(schema_ref_hash, content_hash) ignored the
	// database; SQLite can't drop it, so rebuild the table scoped per database.
	if userVersion < HistorySchemaVersion {
		if err := s.rebuildPlannerStats(); err != nil {
			return err
		}
	}

	// v3 -> v4: pre-constraint DBs can hold duplicate query_stats hashes (an idle
	// node captured twice). Keep the first observation, matching what
	// INSERT OR IGNORE does from here on. NULL-keyed rows are skipped: a unique
	// index treats their keys as distinct, so deduping them would over-delete.
	if userVersion < HistorySchemaVersion {
		res, err := s.db.Exec(hq("migrate-dedupe-query-stats"))
		if err != nil {
			return fmt.Errorf("migration failed (query_stats dedupe): %w", err)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			slog.Info("history migration removed duplicate query stats", "rows", n)
		}

		// Pre-members rows can't be rehashed and would collide on push; drop
		// them. Empty captures survive; json_valid guards corrupt payloads.
		res, err = s.db.Exec(hq("migrate-drop-pre-members-query-stats"))
		if err != nil {
			return fmt.Errorf("migration failed (query_stats pre-members): %w", err)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			slog.Info("history migration removed pre-members query stats", "rows", n)
		}
	}
	if _, err := s.db.Exec(hq("migrate-index-query-stats-content-key")); err != nil {
		return fmt.Errorf("migration failed (query_stats_by_content_key): %w", err)
	}
	if _, err := s.db.Exec(hq("migrate-index-planner-stats-content-key")); err != nil {
		return fmt.Errorf("migration failed (planner_stats_by_content_key): %w", err)
	}

	// Best-effort read-only index: a read-only or busy history.db must still open.
	// Ascending timestamp + rowid tail yields "timestamp DESC, id DESC" without a sort.
	for _, name := range []string{"migrate-index-activity-label", "migrate-index-query-label"} {
		if _, err := s.db.Exec(hq(name)); err != nil {
			slog.Debug("label index not created", "query", name, "err", err)
		}
	}
	return nil
}

// execIfMissingColumn is the idempotence guard for legacy upgrades.
func (s *Store) execIfMissingColumn(queryName string) error {
	_, err := s.db.Exec(hq(queryName))
	if err != nil && !strings.Contains(err.Error(), "duplicate column name") {
		return fmt.Errorf("migration failed (%s): %w", queryName, err)
	}
	return nil
}

// rebuildPlannerStats rebuilds planner_stats scoped per database, deduping rows
// that would violate the new key (first observation wins, like INSERT OR IGNORE).
func (s *Store) rebuildPlannerStats() error {
	// origin 'u' is an inline constraint's autoindex; our explicit index is 'c'.
	var inlineUnique int
	if err := s.db.QueryRow(hq("rebuild-planner-inspect-inline-unique")).Scan(&inlineUnique); err != nil {
		return fmt.Errorf("migration failed (inspect planner_stats): %w", err)
	}
	if inlineUnique == 0 {
		return nil
	}

	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("migration failed (planner_stats rebuild): %w", err)
	}
	defer tx.Rollback()

	for _, name := range []string{
		"rebuild-planner-rename-old",
		"rebuild-planner-create-table",
		"rebuild-planner-create-content-index",
		"rebuild-planner-copy-rows",
		"rebuild-planner-drop-old",
		"rebuild-planner-create-key-index",
		"rebuild-planner-create-schema-ref-index",
	} {
		if _, err := tx.Exec(hq(name)); err != nil {
			return fmt.Errorf("migration failed (planner_stats rebuild): %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("migration failed (planner_stats rebuild): %w", err)
	}
	return nil
}

// synthetic db_url_hash for SnapshotStore rows that lack a real db_url
func syntheticDBURLHash(key SnapshotKey) string {
	h := sha256.Sum256([]byte("dryrun-key:" + string(key.ProjectID) + ":" + string(key.DatabaseID)))
	return fmt.Sprintf("%x", h)[:16]
}

// schema-specific wrapper; mirror of Rust's `put_schema` default method.
func (s *Store) PutSchema(ctx context.Context, key SnapshotKey, snap *schema.SchemaSnapshot) (PutOutcome, error) {
	return s.putSchema(ctx, key, snap, true)
}

// capturedLocally is false on the pull path; see Store.Put.
func (s *Store) putSchema(ctx context.Context, key SnapshotKey, snap *schema.SchemaSnapshot, capturedLocally bool) (PutOutcome, error) {
	pid := string(key.ProjectID)
	did := string(key.DatabaseID)

	var (
		latestID   int64
		latestHash string
	)
	err := s.db.QueryRowContext(ctx, hq("put-schema-read-latest"), pid, did).Scan(&latestID, &latestHash)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return PutInserted, fmt.Errorf("cannot read latest snapshot: %w", err)
	}

	sameHash := err == nil && latestHash == snap.ContentHash
	if sameHash {
		refresh := false
		if !capturedLocally {
			if refresh, err = s.canRefreshSchemaPayload(ctx, latestID, snap); err != nil {
				return PutInserted, err
			}
		} else if snap.DependenciesHash != "" {
			// Derived metadata: refresh without creating a new schema version.
			if refresh, err = s.dependenciesChanged(ctx, latestID, snap.DependenciesHash); err != nil {
				return PutInserted, err
			}
		}
		if !refresh {
			slog.Debug("schema unchanged, skipping put", "hash", snap.ContentHash)
			return PutDeduped, nil
		}
	}
	if sameHash && !capturedLocally && snap.DependenciesHash == "" {
		if err := s.reuseStoredDependencies(ctx, latestID, snap); err != nil {
			return PutInserted, err
		}
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return PutInserted, fmt.Errorf("cannot serialize snapshot: %w", err)
	}

	if sameHash {
		// the digest omits partition children and GUCs, so one hash can carry a
		// newer payload. The column keeps saying when this version appeared:
		// snapshot log joins stats to versions on it, and --due reads it.
		// The hash guard keeps a concurrent capture that moved latest between
		// the read above and this update from losing its payload.
		res, err := s.db.ExecContext(ctx, hq("put-schema-update"),
			string(data), snap.Database, latestID, snap.ContentHash,
		)
		if err != nil {
			return PutInserted, fmt.Errorf("cannot refresh snapshot: %w", err)
		}
		if n, err := res.RowsAffected(); err == nil && n == 0 {
			return PutDeduped, nil
		}
		// The digest omits fields the refreshed payload can change; a cached
		// summary for this hash is now stale.
		s.invalidateSchemaSummary(ctx, key, snap.ContentHash)
		slog.Info("snapshot refreshed", "hash", snap.ContentHash, "project", pid, "database", did)
		return PutInserted, nil
	}

	_, err = s.db.ExecContext(ctx, hq("put-schema-insert"),
		syntheticDBURLHash(key), formatHistoryTS(snap.Timestamp),
		snap.ContentHash, snap.Database, string(data), pid, did, localFlag(capturedLocally),
	)
	if err != nil {
		return PutInserted, fmt.Errorf("cannot save snapshot: %w", err)
	}

	slog.Info("snapshot put", "hash", snap.ContentHash, "project", pid, "database", did)
	return PutInserted, nil
}

// May snap replace row id's payload? Stored values that won't parse count as
// older, since the incoming payload is well formed. Another cluster with the same
// DDL isn't a newer capture of this one.
func (s *Store) canRefreshSchemaPayload(ctx context.Context, id int64, snap *schema.SchemaSnapshot) (bool, error) {
	var (
		storedAt, storedSystem, storedDeps sql.NullString
		storedVersion                      any
	)
	err := s.db.QueryRowContext(ctx, hq("can-refresh-schema-payload"), id).
		Scan(&storedAt, &storedVersion, &storedSystem, &storedDeps)
	if err != nil {
		return false, fmt.Errorf("cannot read latest snapshot: %w", err)
	}
	switch v := storedVersion.(type) {
	case int64:
		if int64(snap.FormatVersion) < v {
			return false, nil
		}
	case float64: // valid JSON, e.g. 3.0 written by another tool
		if float64(snap.FormatVersion) < v {
			return false, nil
		}
	}
	if storedSystem.String != "" && snap.SystemIdentifier != "" && storedSystem.String != snap.SystemIdentifier {
		slog.Warn("schema from another cluster has the same content hash; keeping the stored payload until the hash changes",
			"hash", snap.ContentHash, "stored_system_identifier", storedSystem.String, "incoming_system_identifier", snap.SystemIdentifier)
		return false, nil
	}
	if !storedAt.Valid {
		return true, nil
	}
	at, err := time.Parse(time.RFC3339Nano, storedAt.String)
	if err != nil {
		return true, nil
	}
	if snap.DependenciesHash != "" && (!storedDeps.Valid || storedDeps.String != snap.DependenciesHash) {
		if !storedDeps.Valid || storedDeps.String == "" {
			// missing edges may be filled at the same timestamp
			return !snap.Timestamp.Before(at), nil
		}
		// never replace newer edges with older ones
		return snap.Timestamp.After(at), nil
	}
	return snap.Timestamp.After(at), nil
}

// dependenciesChanged reports whether the stored payload has older edges.
func (s *Store) dependenciesChanged(ctx context.Context, id int64, hash string) (bool, error) {
	var stored sql.NullString
	err := s.db.QueryRowContext(ctx, hq("dependencies-changed"), id).Scan(&stored)
	if err != nil {
		return false, fmt.Errorf("cannot read stored dependency hash: %w", err)
	}
	return !stored.Valid || stored.String != hash, nil
}

// reuseStoredDependencies keeps edges when a newer payload has none.
func (s *Store) reuseStoredDependencies(ctx context.Context, id int64, snap *schema.SchemaSnapshot) error {
	var rawDeps, hash sql.NullString
	err := s.db.QueryRowContext(ctx, hq("stored-dependencies"), id).Scan(&rawDeps, &hash)
	if err != nil {
		return fmt.Errorf("cannot read stored dependencies: %w", err)
	}
	if !hash.Valid || hash.String == "" {
		return nil
	}
	snap.DependenciesHash = hash.String
	if !rawDeps.Valid || rawDeps.String == "" {
		return nil
	}
	if err := json.Unmarshal([]byte(rawDeps.String), &snap.Dependencies); err != nil {
		return fmt.Errorf("cannot decode stored dependencies: %w", err)
	}
	return nil
}

func localFlag(capturedLocally bool) int {
	if capturedLocally {
		return 1
	}
	return 0
}

var ErrSnapshotNotFound = errors.New("snapshot not found")

func (s *Store) GetSchema(ctx context.Context, key SnapshotKey, at SnapshotRef) (*schema.SchemaSnapshot, error) {
	if err := at.validate(); err != nil {
		return nil, err
	}
	jsonStr, err := s.refPayload(ctx, key, mustDesc(KindSchema), "", at)
	if err != nil {
		return nil, err
	}
	var snap schema.SchemaSnapshot
	if err := json.Unmarshal([]byte(jsonStr), &snap); err != nil {
		return nil, fmt.Errorf("corrupt snapshot JSON: %w", err)
	}
	return &snap, nil
}

// by row, for callers holding a listing: a refreshed twin's payload differs from
// its older twin's, and an index would shift under a concurrent capture
func (s *Store) GetSchemaByID(ctx context.Context, key SnapshotKey, id int64) (*schema.SchemaSnapshot, error) {
	var jsonStr string
	err := s.db.QueryRowContext(ctx, hq("get-schema-by-id"),
		string(key.ProjectID), string(key.DatabaseID), id,
	).Scan(&jsonStr)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w (id %d)", ErrSnapshotNotFound, id)
	}
	if err != nil {
		return nil, err
	}
	var snap schema.SchemaSnapshot
	if err := json.Unmarshal([]byte(jsonStr), &snap); err != nil {
		return nil, fmt.Errorf("corrupt snapshot JSON: %w", err)
	}
	return &snap, nil
}

// GetSchemaByExactHash resolves a full content hash from an internal join
// (e.g. schema_ref_hash). No prefix matching; on content twins it picks the
// newest row.
func (s *Store) GetSchemaByExactHash(ctx context.Context, key SnapshotKey, hash string) (*schema.SchemaSnapshot, error) {
	return s.schemaByExactHash(ctx, key, hash, nil)
}

// GetSchemaByExactHashAtOrBefore is GetSchemaByExactHash with a twin rule that
// matches assignVersions: the newest twin at or before ts. Twins can carry
// different payloads (a pull refreshes in place), so a stats row belongs with
// the payload that was current when it was captured. A stat older than every
// twin (clock skew, a schema stamped after its stats in the same capture) gets
// the oldest twin.
func (s *Store) GetSchemaByExactHashAtOrBefore(ctx context.Context, key SnapshotKey, hash string, ts time.Time) (*schema.SchemaSnapshot, error) {
	return s.schemaByExactHash(ctx, key, hash, &ts)
}

func (s *Store) schemaByExactHash(ctx context.Context, key SnapshotKey, hash string, atOrBefore *time.Time) (*schema.SchemaSnapshot, error) {
	if hash == "" {
		return nil, fmt.Errorf("%w (empty schema hash)", ErrSnapshotNotFound)
	}
	pid := string(key.ProjectID)
	did := string(key.DatabaseID)

	var jsonStr string
	var err error
	if atOrBefore != nil {
		err = s.db.QueryRowContext(ctx, hq("schema-by-exact-hash-at"),
			pid, did, hash, formatHistoryTS(*atOrBefore)).Scan(&jsonStr)
		if errors.Is(err, sql.ErrNoRows) {
			err = s.db.QueryRowContext(ctx, hq("schema-by-exact-hash-oldest"),
				pid, did, hash).Scan(&jsonStr)
		}
	} else {
		err = s.db.QueryRowContext(ctx, hq("schema-by-exact-hash"),
			pid, did, hash).Scan(&jsonStr)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w (hash %s)", ErrSnapshotNotFound, hash)
	}
	if err != nil {
		return nil, err
	}

	var snap schema.SchemaSnapshot
	if err := json.Unmarshal([]byte(jsonStr), &snap); err != nil {
		return nil, fmt.Errorf("corrupt snapshot JSON: %w", err)
	}
	return &snap, nil
}

func (s *Store) ListSchema(ctx context.Context, key SnapshotKey, rng TimeRange) ([]SnapshotSummary, error) {
	return s.listKind(ctx, key, mustDesc(KindSchema), "", rng)
}

// LatestSchema reads one row instead of scanning the history.
func (s *Store) LatestSchema(ctx context.Context, key SnapshotKey) (*SnapshotSummary, error) {
	return s.latestKind(ctx, key, mustDesc(KindSchema), "")
}

// dedupeContentTwins keeps the newest row per (kind, node, content_hash): rows
// with one hash are one addressable snapshot. Input must be newest-first.
func dedupeContentTwins(matches []SnapshotSummary) []SnapshotSummary {
	seen := make(map[string]struct{}, len(matches))
	out := make([]SnapshotSummary, 0, len(matches))
	for _, m := range matches {
		k := fmt.Sprintf("%d\x00%s\x00%s", m.Kind.Tag, m.Kind.NodeLabel, m.ContentHash)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, m)
	}
	return out
}

// ResolveSchemaSnapshot maps a content-hash prefix to one schema row.
// More than one distinct match is rejected.
func (s *Store) ResolveSchemaSnapshot(ctx context.Context, key SnapshotKey, hashPrefix string) (SnapshotSummary, error) {
	matches, err := s.resolvePrefixMatches(ctx, key, hashPrefix, mustDesc(KindSchema))
	if err != nil {
		return SnapshotSummary{}, err
	}
	switch len(matches) {
	case 0:
		return SnapshotSummary{}, fmt.Errorf("%w (hash %s)", ErrSnapshotNotFound, hashPrefix)
	case 1:
		return matches[0], nil
	default:
		return SnapshotSummary{}, fmt.Errorf("ambiguous snapshot hash prefix %q (matches multiple snapshots; use a longer prefix or --latest)", hashPrefix)
	}
}

// ResolveSnapshot maps a content-hash prefix to one snapshot of any kind
// (schema, planner, activity, query), the same set `snapshot list` prints.
// More than one match across the four tables is rejected so a delete can't
// be misdirected. The returned summary carries its Kind.
func (s *Store) ResolveSnapshot(ctx context.Context, key SnapshotKey, hashPrefix string) (SnapshotSummary, error) {
	matches, err := s.resolvePrefixMatches(ctx, key, hashPrefix)
	if err != nil {
		return SnapshotSummary{}, err
	}
	switch len(matches) {
	case 0:
		return SnapshotSummary{}, fmt.Errorf("%w (hash %s)", ErrSnapshotNotFound, hashPrefix)
	case 1:
		return matches[0], nil
	default:
		return SnapshotSummary{}, fmt.Errorf("ambiguous snapshot hash prefix %q (matches multiple snapshots; use a longer prefix or --latest)", hashPrefix)
	}
}

type (
	CascadeCounts struct {
		Planner    int
		Activity   int
		QueryStats int
		Blocked    bool // a surviving content twin keeps these rows; nothing cascades
	}
)

func (c CascadeCounts) Total() int { return c.Planner + c.Activity + c.QueryStats }

// CountCascade counts the stats rows bound to this snapshot, so the delete
// prompt can say how many go with it. Non-schema kinds never cascade, so they
// count zero. Blocked means a content twin survives the delete and keeps the
// rows: the counts then describe what stays, not what goes.
//
// Advisory only, and read outside the delete transaction: `snap` is assumed to
// have been resolved from this store, and a capture landing between the count
// and the delete can add a twin, turning a promised cascade into a blocked one.
// The delete recounts inside its transaction and reports the actuals.
func (s *Store) CountCascade(ctx context.Context, key SnapshotKey, snap SnapshotSummary) (CascadeCounts, error) {
	if snap.Kind.Tag != KindSchema {
		return CascadeCounts{}, nil
	}
	twins, err := s.CountContentTwins(ctx, key, snap)
	if err != nil {
		return CascadeCounts{}, err
	}

	out := CascadeCounts{Blocked: twins > 1}
	for _, t := range []struct {
		query string
		into  *int
	}{
		{"count-cascade-planner", &out.Planner},
		{"count-cascade-activity", &out.Activity},
		{"count-cascade-query", &out.QueryStats},
	} {
		if err := s.db.QueryRowContext(ctx, hq(t.query),
			string(key.ProjectID), string(key.DatabaseID), snap.ContentHash,
		).Scan(t.into); err != nil {
			return CascadeCounts{}, err
		}
	}
	return out, nil
}

// CountContentTwins counts rows of this kind carrying the content hash,
// so delete can report removing 1 of N rows with that hash.
func (s *Store) CountContentTwins(ctx context.Context, key SnapshotKey, snap SnapshotSummary) (int, error) {
	d, ok := descFor(snap.Kind.Tag)
	if !ok {
		return 0, fmt.Errorf("unknown SnapshotKind tag: %d", snap.Kind.Tag)
	}
	args := []any{string(key.ProjectID), string(key.DatabaseID), snap.ContentHash}
	if d.perNode {
		args = append(args, snap.Kind.NodeLabel)
	}
	var n int
	err := s.db.QueryRowContext(ctx, hq("count-twins-"+d.tag.String()), args...).Scan(&n)
	return n, err
}

type DeletedSnapshot struct {
	Snapshot          SnapshotSummary
	PlannerRemoved    int64
	ActivityRemoved   int64
	QueryStatsRemoved int64
	Cascaded          bool // false when a content twin kept the bound stats
}

// DeleteSnapshot removes one snapshot of any kind. Schema rows cascade to their
// bound stats (see DeleteSchemaSnapshot); planner/activity/query rows delete alone.
func (s *Store) DeleteSnapshot(ctx context.Context, key SnapshotKey, snap SnapshotSummary) (DeletedSnapshot, error) {
	if snap.Kind.Tag == KindSchema {
		return s.DeleteSchemaSnapshot(ctx, key, snap)
	}
	d, ok := descFor(snap.Kind.Tag)
	if !ok {
		return DeletedSnapshot{}, fmt.Errorf("unknown SnapshotKind tag: %d", snap.Kind.Tag)
	}
	return s.deleteStatsRow(ctx, key, snap, d.tag)
}

func (s *Store) deleteStatsRow(ctx context.Context, key SnapshotKey, snap SnapshotSummary, tag SnapshotKindTag) (DeletedSnapshot, error) {
	pid := string(key.ProjectID)
	did := string(key.DatabaseID)
	res, err := s.db.ExecContext(ctx, hq("delete-row-"+tag.String()),
		snap.ID, pid, did)
	if err != nil {
		return DeletedSnapshot{}, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return DeletedSnapshot{}, fmt.Errorf("%w (id %d)", ErrSnapshotNotFound, snap.ID)
	}
	if err := deleteStatsSummary(ctx, s.db, key, snap.Kind, snap.ContentHash, snap.Timestamp); err != nil {
		slog.Warn("could not delete stream summary", "kind", snap.Kind.String(),
			"hash", snap.ContentHash, "err", err)
	}
	slog.Info("snapshot deleted", "kind", snap.Kind.String(), "hash", snap.ContentHash,
		"project", pid, "database", did)
	return DeletedSnapshot{Snapshot: snap}, nil
}

// DeleteSchemaSnapshot removes one schema row by rowid and, unless a content
// twin remains, the planner/activity/query stats bound to it. Atomic.
func (s *Store) DeleteSchemaSnapshot(ctx context.Context, key SnapshotKey, snap SnapshotSummary) (DeletedSnapshot, error) {
	pid := string(key.ProjectID)
	did := string(key.DatabaseID)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return DeletedSnapshot{}, err
	}
	defer tx.Rollback()

	// cascade off the hash from the deleted row, not the caller struct
	var hash string
	err = tx.QueryRowContext(ctx, hq("delete-schema-row-returning-hash"),
		snap.ID, pid, did).Scan(&hash)
	if errors.Is(err, sql.ErrNoRows) {
		return DeletedSnapshot{}, fmt.Errorf("%w (id %d)", ErrSnapshotNotFound, snap.ID)
	}
	if err != nil {
		return DeletedSnapshot{}, err
	}

	out := DeletedSnapshot{Snapshot: snap}

	// a surviving content twin still binds these stats
	var twins int
	if err := tx.QueryRowContext(ctx, hq("count-schema-twins"),
		pid, did, hash).Scan(&twins); err != nil {
		return DeletedSnapshot{}, err
	}
	if twins == 0 {
		pr, err := tx.ExecContext(ctx, hq("delete-cascade-planner"), pid, did, hash)
		if err != nil {
			return DeletedSnapshot{}, err
		}
		ar, err := tx.ExecContext(ctx, hq("delete-cascade-activity"), pid, did, hash)
		if err != nil {
			return DeletedSnapshot{}, err
		}
		qr, err := tx.ExecContext(ctx, hq("delete-cascade-query"), pid, did, hash)
		if err != nil {
			return DeletedSnapshot{}, err
		}
		out.PlannerRemoved, _ = pr.RowsAffected()
		out.ActivityRemoved, _ = ar.RowsAffected()
		out.QueryStatsRemoved, _ = qr.RowsAffected()
		out.Cascaded = true
		if err := deleteSchemaSummaries(ctx, tx, key, hash); err != nil {
			slog.Warn("could not delete stream summaries for schema", "hash", hash, "err", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return DeletedSnapshot{}, err
	}
	slog.Info("snapshot deleted", "hash", hash, "project", pid, "database", did,
		"planner_removed", out.PlannerRemoved, "activity_removed", out.ActivityRemoved,
		"query_stats_removed", out.QueryStatsRemoved)
	return out, nil
}

// rows with NULL project/database are legacy and not exportable as keyed streams
func (s *Store) ListKeys(ctx context.Context) ([]SnapshotKey, error) {
	rows, err := s.db.QueryContext(ctx, hq("list-keys"))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []SnapshotKey
	for rows.Next() {
		var pid, did string
		if err := rows.Scan(&pid, &did); err != nil {
			return nil, err
		}
		out = append(out, SnapshotKey{ProjectID: ProjectId(pid), DatabaseID: DatabaseId(did)})
	}
	return out, rows.Err()
}

// Put is the sync/pull entry point, so rows land captured_locally=0; local
// capture uses the typed PutX methods.
func (s *Store) Put(ctx context.Context, key SnapshotKey, snap StoredSnapshot) (PutOutcome, error) {
	switch {
	case snap.AsSchema() != nil:
		return s.putSchema(ctx, key, snap.AsSchema(), false)
	case snap.AsPlanner() != nil:
		return s.putPlanner(ctx, key, snap.AsPlanner(), false)
	case snap.AsActivity() != nil:
		return s.putActivity(ctx, key, snap.AsActivity(), false)
	case snap.AsQueryStats() != nil:
		return s.putQueryStats(ctx, key, snap.AsQueryStats(), false)
	}
	return PutInserted, fmt.Errorf("empty StoredSnapshot")
}

func (s *Store) Get(ctx context.Context, key SnapshotKey, kind SnapshotKind, at SnapshotRef) (StoredSnapshot, error) {
	if err := at.validate(); err != nil {
		return StoredSnapshot{}, err
	}
	switch kind.Tag {
	case KindSchema:
		snap, err := s.GetSchema(ctx, key, at)
		if err != nil {
			return StoredSnapshot{}, err
		}
		return WrapSchema(snap), nil
	case KindPlanner:
		p, err := s.getPlannerRef(ctx, key, at)
		if err != nil {
			return StoredSnapshot{}, err
		}
		return WrapPlanner(p), nil
	case KindActivity:
		a, err := s.getActivityRef(ctx, key, kind.NodeLabel, at)
		if err != nil {
			return StoredSnapshot{}, err
		}
		return WrapActivity(a), nil
	case KindQuery:
		q, err := s.getQueryStatsRef(ctx, key, kind.NodeLabel, at)
		if err != nil {
			return StoredSnapshot{}, err
		}
		return WrapQueryStats(q), nil
	}
	return StoredSnapshot{}, fmt.Errorf("unknown SnapshotKind tag: %d", kind.Tag)
}

func (s *Store) List(ctx context.Context, key SnapshotKey, kind SnapshotKind, rng TimeRange) ([]SnapshotSummary, error) {
	switch kind.Tag {
	case KindSchema:
		return s.ListSchema(ctx, key, rng)
	case KindPlanner:
		return s.listPlanner(ctx, key, rng)
	case KindActivity:
		return s.listActivity(ctx, key, kind.NodeLabel, rng)
	case KindQuery:
		return s.listQueryStats(ctx, key, kind.NodeLabel, rng)
	}
	return nil, fmt.Errorf("unknown SnapshotKind tag: %d", kind.Tag)
}

func (s *Store) Latest(ctx context.Context, key SnapshotKey, kind SnapshotKind) (*SnapshotSummary, error) {
	d, ok := descFor(kind.Tag)
	if !ok {
		return nil, fmt.Errorf("unknown SnapshotKind tag: %d", kind.Tag)
	}
	return s.latestKind(ctx, key, d, kind.NodeLabel)
}

func (s *Store) ListKinds(ctx context.Context, key SnapshotKey) ([]SnapshotKind, error) {
	pid := string(key.ProjectID)
	did := string(key.DatabaseID)

	var out []SnapshotKind
	for _, d := range allKinds {
		if !d.perNode {
			var n int
			if err := s.db.QueryRowContext(ctx, hq("list-kinds-count-"+d.tag.String()), pid, did).Scan(&n); err != nil {
				return nil, err
			}
			if n > 0 {
				out = append(out, SnapshotKind{Tag: d.tag})
			}
			continue
		}

		err := func() error {
			rows, err := s.db.QueryContext(ctx, hq("list-kinds-nodes-"+d.tag.String()), pid, did)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var label string
				if err := rows.Scan(&label); err != nil {
					return err
				}
				out = append(out, SnapshotKind{Tag: d.tag, NodeLabel: label})
			}
			return rows.Err()
		}()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Maps a content-hash prefix to its kind for the `snapshot diff` same-kind guard.
func (s *Store) ResolveKind(ctx context.Context, key SnapshotKey, hashPrefix string) (SnapshotKind, error) {
	matches, err := s.resolvePrefixMatches(ctx, key, hashPrefix)
	if err != nil {
		return SnapshotKind{}, err
	}
	// Dedupe by kind identity: several rows of the same node are one kind.
	seen := make(map[string]struct{}, len(matches))
	var kinds []SnapshotKind
	for _, m := range matches {
		k := fmt.Sprintf("%d\x00%s", m.Kind.Tag, m.Kind.NodeLabel)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		kinds = append(kinds, SnapshotKind{Tag: m.Kind.Tag, NodeLabel: m.Kind.NodeLabel})
	}

	switch len(kinds) {
	case 0:
		return SnapshotKind{}, fmt.Errorf("%w (hash %s)", ErrSnapshotNotFound, hashPrefix)
	case 1:
		return kinds[0], nil
	default:
		return SnapshotKind{}, fmt.Errorf("ambiguous snapshot hash prefix %q (matches multiple kinds)", hashPrefix)
	}
}

// compile-time check that *Store satisfies SnapshotStore
var _ SnapshotStore = (*Store)(nil)

const (
	// HistoryDBEnv overrides the history db location for every command.
	HistoryDBEnv = "DRYRUN_HISTORY_DB"
)

func DefaultHistoryPath() (string, error) {
	if p := os.Getenv(HistoryDBEnv); p != "" {
		// refuse relatives: an unexpanded ~ from an MCP config would land in the client's cwd
		if !filepath.IsAbs(p) {
			return "", fmt.Errorf("%s must be an absolute path, got %q", HistoryDBEnv, p)
		}
		return filepath.Clean(p), nil
	}
	dir, err := DefaultDataDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "history.db"), nil
}

func DefaultDataDir() (string, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("cannot determine working directory: %w", err)
	}
	return filepath.Join(cwd, ".dryrun"), nil
}
