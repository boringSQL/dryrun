package history

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/boringsql/dryrun/internal/schema"
)

const (
	// a miss parses every payload scanned; unfingerprinted rows count, filtering
	// them in SQL costs the same json_extract
	memberBaselineScan = 100
	// a pool's server list has no early exit and runs on the MCP tick (2s): a
	// 2.4MB payload costs ~11ms per row just to read its boot time
	poolMemberScan = 40
	// backstop only: the 7-day window bounds the scan; this keeps a pathological
	// store from scanning forever. Never reached at any sane cadence.
	poolMemberSyncScan = 5000
)

// IsPool: the label's fingerprinted captures up to upTo alternate between
// servers, or its newest row declares a pool and a second server exists.
// A one-way change on an undeclared label is a restart, not a pool.
func (s *Store) IsPool(ctx context.Context, key SnapshotKey, label string, upTo time.Time) (bool, error) {
	fps, err := s.fingerprintWindow(ctx, key, label, upTo)
	if err != nil {
		return false, err
	}
	_, oscillating := summariseMembers(fps)
	return oscillating, nil
}

// MemberBaseline is the newest capture of kind's label from the server started
// at `started`, before `before` and no later than notAfter. Timestamps are
// whole seconds, so a same-second capture never qualifies.
func (s *Store) MemberBaseline(ctx context.Context, key SnapshotKey, kind SnapshotKind, started, before, notAfter time.Time) (StoredSnapshot, bool, error) {
	var table string
	switch kind.Tag {
	case KindActivity:
		table = "activity_stats"
	case KindQuery:
		table = "query_stats"
	default:
		return StoredSnapshot{}, false, fmt.Errorf("%s is not a per-node stream", kind)
	}

	id, _, found, err := s.memberBaselineRef(ctx, key, table, kind.NodeLabel, started, before, notAfter)
	if err != nil || !found {
		return StoredSnapshot{}, false, err
	}

	var payload string
	err = s.db.QueryRowContext(ctx, "SELECT payload_json FROM "+table+" WHERE id = ?", id).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return StoredSnapshot{}, false, nil
	}
	if err != nil {
		return StoredSnapshot{}, false, err
	}

	if kind.Tag == KindActivity {
		var a schema.ActivityStatsSnapshot
		if err := json.Unmarshal([]byte(payload), &a); err != nil {
			return StoredSnapshot{}, false, fmt.Errorf("corrupt activity stats JSON: %w", err)
		}
		return WrapActivity(&a), true, nil
	}
	var q schema.QueryStatsSnapshot
	if err := json.Unmarshal([]byte(payload), &q); err != nil {
		return StoredSnapshot{}, false, fmt.Errorf("corrupt query stats JSON: %w", err)
	}
	return WrapQueryStats(&q), true, nil
}

// QueryBaselineHash resolves PairBaseline's baseline without decoding payloads.
func (s *Store) QueryBaselineHash(ctx context.Context, key SnapshotKey, label string, from, to SnapshotSummary) (string, error) {
	toStart, err := s.queryPostmasterStart(ctx, key, to.ID)
	if err != nil {
		return "", err
	}
	if toStart == nil {
		return from.ContentHash, nil
	}
	fromStart, err := s.queryPostmasterStart(ctx, key, from.ID)
	if err != nil {
		return "", err
	}
	if fromStart != nil && fromStart.Equal(*toStart) {
		return from.ContentHash, nil
	}
	upTo := to.Timestamp
	if from.Timestamp.After(upTo) {
		upTo = from.Timestamp
	}
	pool, err := s.IsPool(ctx, key, label, upTo)
	if err != nil {
		return "", err
	}
	if !pool {
		return from.ContentHash, nil
	}
	if !from.Timestamp.Before(to.Timestamp) {
		return "", nil
	}
	_, hash, found, err := s.memberBaselineRef(ctx, key, "query_stats", label, *toStart, to.Timestamp, from.Timestamp)
	if err != nil || !found {
		return "", err
	}
	return hash, nil
}

func (s *Store) queryPostmasterStart(ctx context.Context, key SnapshotKey, id int64) (*time.Time, error) {
	var raw sql.NullString
	err := s.db.QueryRowContext(ctx,
		`SELECT `+nodeJSONExpr("", "$.node.postmaster_start_time")+`
		   FROM query_stats WHERE project_id = ? AND database_id = ? AND id = ?`,
		string(key.ProjectID), string(key.DatabaseID), id,
	).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !raw.Valid || raw.String == "" {
		return nil, nil
	}
	at, err := time.Parse(time.RFC3339Nano, raw.String)
	if err != nil {
		return nil, fmt.Errorf("query capture %d has invalid postmaster start time: %w", id, err)
	}
	return &at, nil
}

// Start times are compared parsed, not as text: the payload keeps the zone
// offset the driver returned, so one instant can be spelled several ways.
func (s *Store) memberBaselineRef(ctx context.Context, key SnapshotKey, table, label string, started, before, notAfter time.Time) (int64, string, bool, error) {
	// whole-second timestamps: "before `before`" is "at or before the previous
	// second", keeping one indexable upper bound
	bound := before.Truncate(time.Second).Add(-time.Second)
	if notAfter.Before(bound) {
		bound = notAfter
	}
	rows, err := s.db.QueryContext(ctx, memberBaselineSQL(table),
		string(key.ProjectID), string(key.DatabaseID), label, formatHistoryTS(bound), memberBaselineScan)
	if err != nil {
		return 0, "", false, err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			id   int64
			hash string
			st   sql.NullString
		)
		if err := rows.Scan(&id, &hash, &st); err != nil {
			return 0, "", false, err
		}
		if !st.Valid {
			continue
		}
		if at, perr := time.Parse(time.RFC3339Nano, st.String); perr == nil && at.Equal(started) {
			return id, hash, true, nil
		}
	}
	return 0, "", false, rows.Err()
}

func memberBaselineSQL(table string) string {
	return `SELECT id, content_hash, ` + nodeJSONExpr("", "$.node.postmaster_start_time") + `
	          FROM ` + table + `
	         WHERE project_id = ? AND database_id = ? AND node_source = ? AND timestamp <= ?
	         ORDER BY timestamp DESC, id DESC LIMIT ?`
}

// A rotating label's second-newest capture is usually another server's; pair the newest with its own server's earlier one, or none.
func (s *Store) previousWithinMember(ctx context.Context, key SnapshotKey, prev []schema.QueryStatsSnapshot) ([]schema.QueryStatsSnapshot, error) {
	if len(prev) == 0 {
		return prev, nil
	}
	latest, err := s.LatestQueryStats(ctx, key)
	if err != nil {
		return nil, err
	}
	newest := make(map[string]schema.QueryStatsSnapshot, len(latest))
	for _, l := range latest {
		newest[l.Node.Source] = l
	}

	out := make([]schema.QueryStatsSnapshot, 0, len(prev))
	for _, p := range prev {
		l, ok := newest[p.Node.Source]
		started := l.Node.PostmasterStartTime
		// same server already, or nothing to pair on
		if !ok || started == nil || (p.Node.PostmasterStartTime != nil && p.Node.PostmasterStartTime.Equal(*started)) {
			out = append(out, p)
			continue
		}
		// leave out on failure: keeping p is the cross-server comparison this avoids
		pool, err := s.IsPool(ctx, key, l.Node.Source, l.Node.Timestamp)
		if err != nil {
			if ctxErr(err) {
				return nil, err
			}
			slog.Debug("pool check failed; previous capture left out", "node", l.Node.Source, "error", err)
			continue
		}
		if !pool {
			out = append(out, p)
			continue
		}
		base, found, err := s.MemberBaseline(ctx, key, QueryKind(l.Node.Source), *started, l.Node.Timestamp, l.Node.Timestamp)
		if err != nil {
			if ctxErr(err) {
				return nil, err
			}
			slog.Debug("member baseline failed; previous capture left out", "node", l.Node.Source, "error", err)
			continue
		}
		if found {
			out = append(out, *base.AsQueryStats())
		}
	}
	return out, nil
}

// The window is the member age below the label's newest row, found with a MAX
// first: a row cap would bound retention in captures, so a quiet server would
// drop out after a busy day, not after 7 days. The cap that remains is a
// backstop for a pathological store; 7 days at a 15m cadence is 672 rows.
func (s *Store) ListPoolMembers(ctx context.Context, key SnapshotKey, kind SnapshotKind) ([]SnapshotSummary, error) {
	d, ok := descFor(kind.Tag)
	if !ok || !d.perNode {
		return nil, fmt.Errorf("%s is not a per-node stream", kind)
	}
	keyArgs := []any{string(key.ProjectID), string(key.DatabaseID), kind.NodeLabel}
	var newestTS sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT MAX(timestamp) FROM `+d.table+
		` WHERE project_id = ? AND database_id = ? AND node_source = ?`, keyArgs...).Scan(&newestTS)
	if err != nil {
		return nil, err
	}
	newest, parsed := parseHistoryTS(newestTS.String)
	if !newestTS.Valid || !parsed {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, poolMembersSQL(d.table),
		string(key.ProjectID), string(key.DatabaseID), kind.NodeLabel,
		formatHistoryTS(newest.Add(-poolMemberMaxAge)), poolMemberSyncScan)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var (
		out   []SnapshotSummary
		seen  []time.Time
		first = true
	)
	for rows.Next() {
		var (
			ts, hash, ref string
			st            sql.NullString
			pool          sql.NullInt64
		)
		if err := rows.Scan(&ts, &hash, &ref, &st, &pool); err != nil {
			return nil, err
		}
		at, perr := time.Parse(time.RFC3339, ts)
		if perr != nil {
			continue
		}
		var started time.Time
		if st.Valid {
			if p, perr := time.Parse(time.RFC3339Nano, st.String); perr == nil {
				started = p
			}
		}
		if first {
			first = false
			// the newest row decides: a label that stopped being a pool sends none
			if pool.Int64 != 1 || started.IsZero() {
				return nil, rows.Err()
			}
			seen = append(seen, started)
			continue
		}
		// an unmarked row would evict the remote's servers on the way in
		if pool.Int64 != 1 || started.IsZero() || containsTime(seen, started) {
			continue
		}
		seen = append(seen, started)
		out = append(out, SnapshotSummary{
			Kind: SnapshotKind{Tag: kind.Tag, NodeLabel: kind.NodeLabel}, Timestamp: at,
			ContentHash: hash, SchemaRefHash: ref, NodeLabel: kind.NodeLabel,
		})
	}
	return out, rows.Err()
}

func poolMembersSQL(table string) string {
	return `SELECT timestamp, content_hash, schema_ref_hash, ` + nodeJSONExpr("", "$.node.postmaster_start_time") + `, ` + nodeJSONExpr("", "$.node.pool") + `
	          FROM ` + table + `
	         WHERE project_id = ? AND database_id = ? AND node_source = ?
	           AND timestamp >= ?
	         ORDER BY timestamp DESC, id DESC LIMIT ?`
}

func ctxErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// adds the other servers' newest rows for a rotating label; a restart inside
// the window counts twice until it ages out: inflates, never hides use
func (s *Store) activityMembers(ctx context.Context, key SnapshotKey, newest schema.ActivityStatsSnapshot) ([]schema.ActivityStatsSnapshot, error) {
	started := newest.Node.PostmasterStartTime
	if started == nil {
		return nil, nil
	}
	// a declared pool answers from its own rows: the fingerprint window is about
	// ten captures, far shorter than the bundle keeps a server
	declared := newest.Node.Pool
	age, scan := poolMemberMaxAge, poolMemberScan
	var others []time.Time
	if !declared {
		fps, err := s.fingerprintWindow(ctx, key, newest.Node.Source, newest.Node.Timestamp)
		if err != nil {
			return nil, err
		}
		if _, oscillating := summariseMembers(fps); !oscillating {
			return nil, nil
		}
		for _, f := range fps {
			if f.StartedAt.Equal(*started) || containsTime(others, f.StartedAt) {
				continue
			}
			others = append(others, f.StartedAt)
		}
		age, scan = nodeFingerprintAge, memberBaselineScan
	}

	// lower bound: a server last seen months ago must not count
	rows, err := s.db.QueryContext(ctx, activityMembersSQL(),
		string(key.ProjectID), string(key.DatabaseID), newest.Node.Source,
		formatHistoryTS(newest.Node.Timestamp.Add(-age)), formatHistoryTS(newest.Node.Timestamp),
		scan)
	if err != nil {
		return nil, err
	}
	var (
		ids   []int64
		found []time.Time
	)
	for rows.Next() {
		var (
			id int64
			st sql.NullString
		)
		if err := rows.Scan(&id, &st); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if !st.Valid {
			continue
		}
		at, perr := time.Parse(time.RFC3339Nano, st.String)
		if perr != nil || at.Equal(*started) || containsTime(found, at) || (!declared && !containsTime(others, at)) {
			continue
		}
		ids = append(ids, id)
		found = append(found, at)
		// every later row parses a full payload for nothing
		if !declared && len(found) == len(others) {
			break
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()

	out := make([]schema.ActivityStatsSnapshot, 0, len(ids))
	for _, id := range ids {
		var payload string
		err := s.db.QueryRowContext(ctx, "SELECT payload_json FROM activity_stats WHERE id = ?", id).Scan(&payload)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var a schema.ActivityStatsSnapshot
		// one unreadable row loses that server, not the others
		if err := json.Unmarshal([]byte(payload), &a); err != nil {
			slog.Debug("corrupt pool server activity skipped", "id", id, "error", err)
			continue
		}
		out = append(out, a)
	}
	return out, nil
}

func activityMembersSQL() string {
	return `SELECT id, ` + nodeJSONExpr("", "$.node.postmaster_start_time") + `
	          FROM activity_stats
	         WHERE project_id = ? AND database_id = ? AND node_source = ?
	           AND timestamp >= ? AND timestamp <= ?
	         ORDER BY timestamp DESC, id DESC LIMIT ?`
}

func containsTime(ts []time.Time, t time.Time) bool {
	for _, x := range ts {
		if x.Equal(t) {
			return true
		}
	}
	return false
}
