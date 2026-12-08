package history

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/boringsql/dryrun/internal/schema"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

// bundleBackend is the transport seam under bundleStore. A backend only reads
// and writes bundles; dedup, orphan detection and selection live above it.
type bundleBackend interface {
	// list returns every versioned bundle for key, newest first, decoded lean.
	list(ctx context.Context, key SnapshotKey) ([]listedBundle, error)
	// load returns the bundle bound to schemaRef, or found=false if none.
	load(ctx context.Context, key SnapshotKey, schemaRef string) (*Bundle, bool, error)
	// save persists b under its schema's version, creating or replacing.
	save(ctx context.Context, key SnapshotKey, b *Bundle) error
	// listKeys returns every key holding at least one bundle.
	listKeys(ctx context.Context) ([]SnapshotKey, error)
}

type listedBundle struct {
	b    *Bundle
	full func(context.Context) (*Bundle, error)
}

// bundleStore is the backend-independent half of every SnapshotStore: the four
// put paths, ref selection, summaries and kinds.
type bundleStore struct {
	backend bundleBackend
	mu      sync.Mutex
	// cache of backend.list per key; saves drop it. Cached bundles are shared,
	// so callers must not mutate what Get/List hand out.
	cacheMu sync.Mutex
	cache   map[SnapshotKey]*listing
}

type listing struct {
	bundles            []*Bundle
	full               map[*Bundle]func(context.Context) (*Bundle, error)
	lastLean, lastFull *Bundle
}

var _ SnapshotStore = (*bundleStore)(nil)

// Bundle is the on-disk JSON shape.
type Bundle struct {
	Schema   *schema.SchemaSnapshot                   `json:"schema"`
	Planner  *schema.PlannerStatsSnapshot             `json:"planner"`
	Activity map[string]*schema.ActivityStatsSnapshot `json:"activity"`
	Query    map[string]*schema.QueryStatsSnapshot    `json:"query,omitempty"`
	// a pool label's other servers, newest row each; the maps above stay the
	// label's newest row, which is all an older dryrun reads
	ActivityMembers map[string][]*schema.ActivityStatsSnapshot `json:"activity_members,omitempty"`
	QueryMembers    map[string][]*schema.QueryStatsSnapshot    `json:"query_members,omitempty"`
	// one entry per canonical row; pruned on every save so a replay stays bounded
	Summaries []*snapshot.StreamSummary `json:"summaries,omitempty"`
	// When the payload was captured; Schema.Timestamp keys the bundle and stays
	// put on an in-place refresh.
	PayloadTimestamp time.Time `json:"payload_timestamp"`
}

// schemaPayloadTime is the capture time; the key stays at the version time so
// saves rewrite the same file.
func (b *Bundle) schemaPayloadTime() time.Time {
	if b.PayloadTimestamp.IsZero() {
		return b.Schema.Timestamp
	}
	return b.PayloadTimestamp
}

var (
	// putting planner or activity without a matching schema bundle is rejected;
	// the bundle is keyed by schema_ref_hash and must exist first.
	ErrOrphanSnapshot = errors.New("no schema bundle matches schema_ref_hash")
)

// Put serializes read-modify-write: two concurrent merges into one schema
// bundle would otherwise clobber each other's fields.
func (s *bundleStore) Put(ctx context.Context, key SnapshotKey, snap StoredSnapshot) (PutOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch {
	case snap.AsSchema() != nil:
		return s.putSchema(ctx, key, snap.AsSchema())
	case snap.AsPlanner() != nil:
		return s.putPlanner(ctx, key, snap.AsPlanner())
	case snap.AsActivity() != nil:
		return s.putActivity(ctx, key, snap.AsActivity())
	case snap.AsQueryStats() != nil:
		return s.putQueryStats(ctx, key, snap.AsQueryStats())
	}
	return PutInserted, fmt.Errorf("empty StoredSnapshot")
}

func (s *bundleStore) putSchema(ctx context.Context, key SnapshotKey, snap *schema.SchemaSnapshot) (PutOutcome, error) {
	existing, ok, err := s.backend.load(ctx, key, snap.ContentHash)
	if err != nil {
		return PutInserted, err
	}
	if !ok {
		b := &Bundle{Schema: snap, Activity: map[string]*schema.ActivityStatsSnapshot{}}
		if err := s.save(ctx, key, b); err != nil {
			return PutInserted, err
		}
		return PutInserted, nil
	}

	incoming := *snap
	if incoming.DependenciesHash == "" && existing.Schema.DependenciesHash != "" {
		incoming.Dependencies = existing.Schema.Dependencies
		incoming.DependenciesHash = existing.Schema.DependenciesHash
	}
	// the digest omits GUCs and partition children, so a newer body can share
	// the hash; missing edges may fill at the same instant
	at := existing.schemaPayloadTime()
	fill := incoming.DependenciesHash != "" && existing.Schema.DependenciesHash == ""
	if !incoming.Timestamp.After(at) && !(fill && !incoming.Timestamp.Before(at)) {
		return PutDeduped, nil
	}
	// overwrite the same versioned bundle, not a new twin
	incoming.Timestamp = existing.Schema.Timestamp
	// the payload changed under one hash; a cached summary describes the old body
	existing.Summaries = dropSummaryKind(existing.Summaries, KindSchema.String())
	existing.Schema = &incoming
	existing.PayloadTimestamp = snap.Timestamp
	if err := s.save(ctx, key, existing); err != nil {
		return PutInserted, err
	}
	return PutInserted, nil
}

// save clears the key's cache even on error, since a failed save may have written.
// Summaries whose row is no longer in the bundle are dropped, which is what keeps
// a replay from accumulating bodies for rows the destination overwrote, and they
// are sorted canonically so the same set encodes to the same bytes for OCI dedup.
func (s *bundleStore) save(ctx context.Context, key SnapshotKey, b *Bundle) error {
	pruneBundleSummaries(b)
	sort.Slice(b.Summaries, func(i, j int) bool {
		a, c := b.Summaries[i], b.Summaries[j]
		if a.Kind != c.Kind {
			return a.Kind < c.Kind
		}
		if a.Node != c.Node {
			return a.Node < c.Node
		}
		return a.ContentHash < c.ContentHash
	})
	err := s.backend.save(ctx, key, b)
	s.cacheMu.Lock()
	delete(s.cache, key)
	s.cacheMu.Unlock()
	return err
}

// bundles returns the cached backend.list for key, loading it once until the next save.
func (s *bundleStore) bundles(ctx context.Context, key SnapshotKey) (*listing, error) {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	if l, ok := s.cache[key]; ok {
		return l, nil
	}
	listed, err := s.backend.list(ctx, key)
	if err != nil {
		return nil, err
	}
	l := &listing{
		bundles: make([]*Bundle, len(listed)),
		full:    make(map[*Bundle]func(context.Context) (*Bundle, error), len(listed)),
	}
	for i, lb := range listed {
		l.bundles[i] = lb.b
		if lb.full != nil {
			l.full[lb.b] = lb.full
		}
	}
	if s.cache == nil {
		s.cache = map[SnapshotKey]*listing{}
	}
	s.cache[key] = l
	return l, nil
}

func (s *bundleStore) fullBundle(ctx context.Context, l *listing, lean *Bundle) (*Bundle, error) {
	full, ok := l.full[lean]
	if !ok {
		return lean, nil
	}
	s.cacheMu.Lock()
	if l.lastLean == lean {
		b := l.lastFull
		s.cacheMu.Unlock()
		return b, nil
	}
	s.cacheMu.Unlock()
	b, err := full(ctx)
	if err != nil {
		return nil, err
	}
	s.cacheMu.Lock()
	l.lastLean, l.lastFull = lean, b
	s.cacheMu.Unlock()
	return b, nil
}

func bundleChanged(noun, hash string) error {
	return fmt.Errorf("%w (%s hash %s: bundle changed since it was listed)", ErrSnapshotNotFound, noun, hash)
}

// merge loads the bundle bound to schemaRefHash, applies the change, and saves
// it back. apply reports whether the bundle changed; unchanged is a dedup.
func (s *bundleStore) merge(ctx context.Context, key SnapshotKey, schemaRefHash string, apply func(*Bundle) bool) (PutOutcome, error) {
	b, ok, err := s.backend.load(ctx, key, schemaRefHash)
	if err != nil {
		return PutInserted, err
	}
	if !ok {
		return PutInserted, fmt.Errorf("%w: schema_ref=%s", ErrOrphanSnapshot, schemaRefHash)
	}
	if !apply(b) {
		return PutDeduped, nil
	}
	if err := s.save(ctx, key, b); err != nil {
		return PutInserted, err
	}
	return PutInserted, nil
}

func (s *bundleStore) putPlanner(ctx context.Context, key SnapshotKey, p *schema.PlannerStatsSnapshot) (PutOutcome, error) {
	return s.merge(ctx, key, p.SchemaRefHash, func(b *Bundle) bool {
		if b.Planner != nil && b.Planner.ContentHash == p.ContentHash {
			return false
		}
		b.Planner = p
		return true
	})
}

func (s *bundleStore) putActivity(ctx context.Context, key SnapshotKey, a *schema.ActivityStatsSnapshot) (PutOutcome, error) {
	return s.merge(ctx, key, a.SchemaRefHash, func(b *Bundle) bool {
		if b.Activity == nil {
			b.Activity = map[string]*schema.ActivityStatsSnapshot{}
		}
		if b.ActivityMembers == nil {
			b.ActivityMembers = map[string][]*schema.ActivityStatsSnapshot{}
		}
		return mergeNodeRow(b.Activity, b.ActivityMembers, a,
			func(a *schema.ActivityStatsSnapshot) schema.NodeIdentity { return a.Node },
			func(a *schema.ActivityStatsSnapshot) string { return a.ContentHash })
	})
}

func (s *bundleStore) putQueryStats(ctx context.Context, key SnapshotKey, q *schema.QueryStatsSnapshot) (PutOutcome, error) {
	return s.merge(ctx, key, q.SchemaRefHash, func(b *Bundle) bool {
		if b.Query == nil {
			b.Query = map[string]*schema.QueryStatsSnapshot{}
		}
		if b.QueryMembers == nil {
			b.QueryMembers = map[string][]*schema.QueryStatsSnapshot{}
		}
		return mergeNodeRow(b.Query, b.QueryMembers, q,
			func(q *schema.QueryStatsSnapshot) schema.NodeIdentity { return q.Node },
			func(q *schema.QueryStatsSnapshot) string { return q.ContentHash })
	})
}

func (s *bundleStore) Get(ctx context.Context, key SnapshotKey, kind SnapshotKind, at SnapshotRef) (StoredSnapshot, error) {
	l, err := s.bundles(ctx, key)
	if err != nil {
		return StoredSnapshot{}, err
	}

	switch kind.Tag {
	case KindSchema:
		b, err := pickSchemaBundle(l.bundles, at)
		if err != nil {
			return StoredSnapshot{}, err
		}
		// readers need the payload time the key no longer carries
		snap := *b.Schema
		snap.Timestamp = b.schemaPayloadTime()
		return WrapSchema(&snap), nil
	case KindPlanner:
		b, err := pickPlannerBundle(l.bundles, at)
		if err != nil {
			return StoredSnapshot{}, err
		}
		full, err := s.fullBundle(ctx, l, b)
		if err != nil {
			return StoredSnapshot{}, err
		}
		if full.Planner == nil || full.Planner.ContentHash != b.Planner.ContentHash {
			return StoredSnapshot{}, bundleChanged("planner", b.Planner.ContentHash)
		}
		return WrapPlanner(full.Planner), nil
	case KindActivity:
		_, a, err := pickActivity(l.bundles, kind.NodeLabel, at)
		if err != nil {
			return StoredSnapshot{}, err
		}
		return WrapActivity(a), nil
	case KindQuery:
		b, q, err := pickQueryStats(l.bundles, kind.NodeLabel, at)
		if err != nil {
			return StoredSnapshot{}, err
		}
		full, err := s.fullBundle(ctx, l, b)
		if err != nil {
			return StoredSnapshot{}, err
		}
		if full == b {
			return WrapQueryStats(q), nil
		}
		fq, ok := findNodeRow(full.Query, full.QueryMembers, q.ContentHash,
			func(q *schema.QueryStatsSnapshot) string { return q.ContentHash })
		if !ok {
			return StoredSnapshot{}, bundleChanged("query stats", q.ContentHash)
		}
		return WrapQueryStats(fq), nil
	}
	return StoredSnapshot{}, fmt.Errorf("unknown SnapshotKind tag: %d", kind.Tag)
}

func findNodeRow[T any](heads map[string]T, members map[string][]T, hash string, hashOf func(T) string) (T, bool) {
	for _, v := range heads {
		if hashOf(v) == hash {
			return v, true
		}
	}
	for _, rows := range members {
		for _, v := range rows {
			if hashOf(v) == hash {
				return v, true
			}
		}
	}
	var zero T
	return zero, false
}

func (s *bundleStore) List(ctx context.Context, key SnapshotKey, kind SnapshotKind, rng TimeRange) ([]SnapshotSummary, error) {
	l, err := s.bundles(ctx, key)
	if err != nil {
		return nil, err
	}

	var out []SnapshotSummary
	for _, b := range l.bundles {
		ss, err := bundleSummaries(b, kind, rng)
		if err != nil {
			return nil, err
		}
		out = append(out, ss...)
	}
	// hash tiebreak: equal timestamps would otherwise make latest~N nondeterministic
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].Timestamp.Equal(out[j].Timestamp) {
			return out[i].Timestamp.After(out[j].Timestamp)
		}
		return out[i].ContentHash < out[j].ContentHash
	})
	return out, nil
}

func (s *bundleStore) Latest(ctx context.Context, key SnapshotKey, kind SnapshotKind) (*SnapshotSummary, error) {
	list, err := s.List(ctx, key, kind, TimeRange{})
	if err != nil || len(list) == 0 {
		return nil, err
	}
	first := list[0]
	return &first, nil
}

func (s *bundleStore) ListKinds(ctx context.Context, key SnapshotKey) ([]SnapshotKind, error) {
	l, err := s.bundles(ctx, key)
	if err != nil {
		return nil, err
	}
	return bundleKinds(l.bundles), nil
}

func (s *bundleStore) ListKeys(ctx context.Context) ([]SnapshotKey, error) {
	return s.backend.listKeys(ctx)
}

func (s *bundleStore) ListPoolMembers(ctx context.Context, key SnapshotKey, kind SnapshotKind) ([]SnapshotSummary, error) {
	l, err := s.bundles(ctx, key)
	if err != nil {
		return nil, err
	}
	switch kind.Tag {
	case KindActivity:
		return poolMembers(l.bundles, kind,
			func(b *Bundle) map[string]*schema.ActivityStatsSnapshot { return b.Activity },
			func(b *Bundle) map[string][]*schema.ActivityStatsSnapshot { return b.ActivityMembers },
			func(a *schema.ActivityStatsSnapshot) schema.NodeIdentity { return a.Node },
			func(a *schema.ActivityStatsSnapshot) string { return a.ContentHash },
			func(a *schema.ActivityStatsSnapshot) string { return a.SchemaRefHash }), nil
	case KindQuery:
		return poolMembers(l.bundles, kind,
			func(b *Bundle) map[string]*schema.QueryStatsSnapshot { return b.Query },
			func(b *Bundle) map[string][]*schema.QueryStatsSnapshot { return b.QueryMembers },
			func(q *schema.QueryStatsSnapshot) schema.NodeIdentity { return q.Node },
			func(q *schema.QueryStatsSnapshot) string { return q.ContentHash },
			func(q *schema.QueryStatsSnapshot) string { return q.SchemaRefHash }), nil
	}
	return nil, fmt.Errorf("%s is not a per-node stream", kind)
}

// PutSummaries loads each affected bundle once, applies the batch and saves it
// once: a summary batch can touch twenty-megabyte bundles, so per-row
// read-modify-write would make a sync re-upload them many times.
func (s *bundleStore) PutSummaries(ctx context.Context, key SnapshotKey, summaries []*snapshot.StreamSummary) error {
	grouped := make(map[string][]*snapshot.StreamSummary)
	for _, ss := range summaries {
		if ss == nil {
			continue
		}
		grouped[ss.SchemaRef] = append(grouped[ss.SchemaRef], ss)
	}
	if len(grouped) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for ref, batch := range grouped {
		b, ok, err := s.backend.load(ctx, key, ref)
		if err != nil {
			return err
		}
		if !ok {
			// a summary caches a stored row; no bundle, nothing to cache
			continue
		}
		changed := false
		for _, ss := range batch {
			if bundleHasRow(b, ss) {
				changed = mergeBundleSummary(b, ss) || changed
			}
		}
		if !changed && !pruneBundleSummaries(b) {
			continue
		}
		if err := s.save(ctx, key, b); err != nil {
			return err
		}
	}
	return nil
}

func (s *bundleStore) ListSummaries(ctx context.Context, key SnapshotKey, rng TimeRange) ([]*snapshot.StreamSummary, error) {
	l, err := s.bundles(ctx, key)
	if err != nil {
		return nil, err
	}
	var out []*snapshot.StreamSummary
	for _, b := range l.bundles {
		for _, ss := range b.Summaries {
			if ss != nil && inRange(ss.TakenAt, rng) {
				// cached bundles are shared; the struct is copied but the body
				// pointers still alias the cache, so callers must not mutate them
				cp := *ss
				out = append(out, &cp)
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].TakenAt.Equal(out[j].TakenAt) {
			return out[i].TakenAt.After(out[j].TakenAt)
		}
		if out[i].Kind != out[j].Kind {
			return out[i].Kind < out[j].Kind
		}
		if out[i].Node != out[j].Node {
			return out[i].Node < out[j].Node
		}
		return out[i].ContentHash < out[j].ContentHash
	})
	return out, nil
}

// mergeBundleSummary replaces an entry when the incoming version is newer, or
// the same version carries a strictly newer source. Equal version and source is
// deduped, so a laptop recompute cannot clobber the destination's canonical body.
// A missing SourceAt compares as TakenAt, matching the local store.
func mergeBundleSummary(b *Bundle, ss *snapshot.StreamSummary) bool {
	source := ss.SourceAt
	if source.IsZero() {
		source = ss.TakenAt
	}
	for i, cur := range b.Summaries {
		if cur == nil || cur.Kind != ss.Kind || cur.Node != ss.Node || cur.ContentHash != ss.ContentHash {
			continue
		}
		curSource := cur.SourceAt
		if curSource.IsZero() {
			curSource = cur.TakenAt
		}
		if ss.Version > cur.Version || (ss.Version == cur.Version && source.After(curSource)) {
			b.Summaries[i] = ss
			return true
		}
		return false
	}
	b.Summaries = append(b.Summaries, ss)
	return true
}

func dropSummaryKind(summaries []*snapshot.StreamSummary, kind string) []*snapshot.StreamSummary {
	kept := summaries[:0]
	for _, ss := range summaries {
		if ss == nil || ss.Kind != kind {
			kept = append(kept, ss)
		}
	}
	return kept
}

// pruneBundleSummaries keeps only entries whose full (kind, node, hash) tuple
// still exists in the bundle; the hash alone would keep a sibling's body alive.
func pruneBundleSummaries(b *Bundle) bool {
	if len(b.Summaries) == 0 {
		return false
	}
	kept := make([]*snapshot.StreamSummary, 0, len(b.Summaries))
	for _, ss := range b.Summaries {
		if ss != nil && bundleHasRow(b, ss) {
			kept = append(kept, ss)
		}
	}
	if len(kept) == len(b.Summaries) {
		return false
	}
	b.Summaries = kept
	return true
}

func bundleHasRow(b *Bundle, ss *snapshot.StreamSummary) bool {
	switch ss.Kind {
	case KindSchema.String():
		return b.Schema != nil && b.Schema.ContentHash == ss.ContentHash
	case KindPlanner.String():
		return b.Planner != nil && b.Planner.ContentHash == ss.ContentHash
	case KindActivity.String():
		return hasNodeRow(b.Activity, b.ActivityMembers, ss.Node, ss.ContentHash,
			func(a *schema.ActivityStatsSnapshot) string {
				if a == nil {
					return ""
				}
				return a.ContentHash
			})
	case KindQuery.String():
		return hasNodeRow(b.Query, b.QueryMembers, ss.Node, ss.ContentHash,
			func(q *schema.QueryStatsSnapshot) string {
				if q == nil {
					return ""
				}
				return q.ContentHash
			})
	}
	return false
}

func hasNodeRow[T any](heads map[string]T, members map[string][]T, label, hash string, hashOf func(T) string) bool {
	if hash == "" {
		return false
	}
	if v, ok := heads[label]; ok && hashOf(v) == hash {
		return true
	}
	for _, v := range members[label] {
		if hashOf(v) == hash {
			return true
		}
	}
	return false
}

// per-bundle summaries for one kind; shared by every backend so they report identically
func bundleSummaries(b *Bundle, kind SnapshotKind, rng TimeRange) ([]SnapshotSummary, error) {
	var out []SnapshotSummary
	switch kind.Tag {
	case KindSchema:
		s := b.Schema
		if inRange(s.Timestamp, rng) {
			out = append(out, SnapshotSummary{
				Kind: SchemaKind(), Timestamp: s.Timestamp,
				PayloadTimestamp: b.schemaPayloadTime(),
				ContentHash:      s.ContentHash, SchemaRefHash: s.ContentHash,
				DependenciesHash: s.DependenciesHash, Database: s.Database,
			})
		}
	case KindPlanner:
		if b.Planner != nil && inRange(b.Planner.Timestamp, rng) {
			out = append(out, SnapshotSummary{
				Kind: PlannerKind(), Timestamp: b.Planner.Timestamp,
				ContentHash: b.Planner.ContentHash, SchemaRefHash: b.Planner.SchemaRefHash,
				Database: b.Planner.Database,
			})
		}
	case KindActivity:
		for label, a := range b.Activity {
			if kind.NodeLabel != "" && kind.NodeLabel != label {
				continue
			}
			if !inRange(a.Node.Timestamp, rng) {
				continue
			}
			out = append(out, SnapshotSummary{
				Kind: ActivityKind(label), Timestamp: a.Node.Timestamp,
				ContentHash: a.ContentHash, SchemaRefHash: a.SchemaRefHash,
				NodeLabel: label,
			})
		}
		for label, rows := range b.ActivityMembers {
			if kind.NodeLabel != "" && kind.NodeLabel != label {
				continue
			}
			// a replay can leave members under an unmarked head; the newest row decides
			if head, ok := b.Activity[label]; !ok || !head.Node.Pool {
				continue
			}
			for _, a := range rows {
				if !inRange(a.Node.Timestamp, rng) {
					continue
				}
				out = append(out, SnapshotSummary{
					Kind: ActivityKind(label), Timestamp: a.Node.Timestamp,
					ContentHash: a.ContentHash, SchemaRefHash: a.SchemaRefHash,
					NodeLabel: label,
				})
			}
		}
	case KindQuery:
		for label, q := range b.Query {
			if kind.NodeLabel != "" && kind.NodeLabel != label {
				continue
			}
			if !inRange(q.Node.Timestamp, rng) {
				continue
			}
			out = append(out, SnapshotSummary{
				Kind: QueryKind(label), Timestamp: q.Node.Timestamp,
				ContentHash: q.ContentHash, SchemaRefHash: q.SchemaRefHash,
				NodeLabel: label,
			})
		}
		for label, rows := range b.QueryMembers {
			if kind.NodeLabel != "" && kind.NodeLabel != label {
				continue
			}
			if head, ok := b.Query[label]; !ok || !head.Node.Pool {
				continue
			}
			for _, q := range rows {
				if !inRange(q.Node.Timestamp, rng) {
					continue
				}
				out = append(out, SnapshotSummary{
					Kind: QueryKind(label), Timestamp: q.Node.Timestamp,
					ContentHash: q.ContentHash, SchemaRefHash: q.SchemaRefHash,
					NodeLabel: label,
				})
			}
		}
	default:
		return nil, fmt.Errorf("unknown SnapshotKind tag: %d", kind.Tag)
	}
	return out, nil
}

func bundleKinds(bundles []*Bundle) []SnapshotKind {
	var hasSchema, hasPlanner bool
	labels := map[string]struct{}{}
	queryLabels := map[string]struct{}{}
	for _, b := range bundles {
		if b.Schema != nil {
			hasSchema = true
		}
		if b.Planner != nil {
			hasPlanner = true
		}
		for label := range b.Activity {
			labels[label] = struct{}{}
		}
		for label := range b.Query {
			queryLabels[label] = struct{}{}
		}
	}

	var out []SnapshotKind
	if hasSchema {
		out = append(out, SchemaKind())
	}
	if hasPlanner {
		out = append(out, PlannerKind())
	}
	sortedLabels := make([]string, 0, len(labels))
	for label := range labels {
		sortedLabels = append(sortedLabels, label)
	}
	sort.Strings(sortedLabels)
	for _, label := range sortedLabels {
		out = append(out, ActivityKind(label))
	}
	sortedQueryLabels := make([]string, 0, len(queryLabels))
	for label := range queryLabels {
		sortedQueryLabels = append(sortedQueryLabels, label)
	}
	sort.Strings(sortedQueryLabels)
	for _, label := range sortedQueryLabels {
		out = append(out, QueryKind(label))
	}
	return out
}

func pickSchemaBundle(bundles []*Bundle, at SnapshotRef) (*Bundle, error) {
	return pickBundle(bundles, at, "", func(b *Bundle) (time.Time, string, bool) {
		return b.Schema.Timestamp, b.Schema.ContentHash, true
	})
}

func pickPlannerBundle(bundles []*Bundle, at SnapshotRef) (*Bundle, error) {
	return pickBundle(bundles, at, "planner", func(b *Bundle) (time.Time, string, bool) {
		if b.Planner == nil {
			return time.Time{}, "", false
		}
		return b.Planner.Timestamp, b.Planner.ContentHash, true
	})
}

func pickActivity(bundles []*Bundle, nodeLabel string, at SnapshotRef) (*Bundle, *schema.ActivityStatsSnapshot, error) {
	return pickNode(bundles, nodeLabel, at, "activity",
		func(b *Bundle) map[string]*schema.ActivityStatsSnapshot { return b.Activity },
		func(b *Bundle) map[string][]*schema.ActivityStatsSnapshot { return b.ActivityMembers },
		func(a *schema.ActivityStatsSnapshot) time.Time { return a.Node.Timestamp },
		func(a *schema.ActivityStatsSnapshot) string { return a.ContentHash })
}

func pickQueryStats(bundles []*Bundle, nodeLabel string, at SnapshotRef) (*Bundle, *schema.QueryStatsSnapshot, error) {
	return pickNode(bundles, nodeLabel, at, "query stats",
		func(b *Bundle) map[string]*schema.QueryStatsSnapshot { return b.Query },
		func(b *Bundle) map[string][]*schema.QueryStatsSnapshot { return b.QueryMembers },
		func(q *schema.QueryStatsSnapshot) time.Time { return q.Node.Timestamp },
		func(q *schema.QueryStatsSnapshot) string { return q.ContentHash })
}

// pickBundle walks bundles newest-first and returns the first whose slot is
// filled and matches at. slot reports a bundle's candidate (ts, hash), or
// ok=false when the bundle carries none (e.g. no planner yet).
func pickBundle(bundles []*Bundle, at SnapshotRef, noun string, slot func(*Bundle) (ts time.Time, hash string, ok bool)) (*Bundle, error) {
	switch at.Kind {
	case RefLatest, RefAt, RefHash:
		for _, b := range bundles {
			ts, hash, ok := slot(b)
			if !ok || (at.Kind == RefAt && ts.After(at.At)) || (at.Kind == RefHash && hash != at.Hash) {
				continue
			}
			return b, nil
		}
	case RefIndex:
		skip := at.Index
		for _, b := range bundles {
			if _, _, ok := slot(b); !ok {
				continue
			}
			if skip == 0 {
				return b, nil
			}
			skip--
		}
	}
	return nil, refMiss(at, noun)
}

// pickNode is pickBundle for the per-node maps (activity, query stats). With
// an empty nodeLabel any node matches; map order then picks it, as before.
func pickNode[T any](bundles []*Bundle, nodeLabel string, at SnapshotRef, noun string,
	snaps func(*Bundle) map[string]T, members func(*Bundle) map[string][]T, tsOf func(T) time.Time, hashOf func(T) string) (*Bundle, T, error) {

	selectOne := func(b *Bundle) (T, bool) {
		m := snaps(b)
		if nodeLabel != "" {
			v, ok := m[nodeLabel]
			return v, ok
		}
		for _, v := range m {
			return v, true
		}
		var zero T
		return zero, false
	}

	switch at.Kind {
	case RefLatest, RefAt:
		for _, b := range bundles {
			v, ok := selectOne(b)
			if !ok || (at.Kind == RefAt && tsOf(v).After(at.At)) {
				continue
			}
			return b, v, nil
		}
	case RefHash:
		for _, b := range bundles {
			for label, v := range snaps(b) {
				if nodeLabel != "" && nodeLabel != label {
					continue
				}
				if hashOf(v) == at.Hash {
					return b, v, nil
				}
			}
			// only a hash reaches a member row: latest and at-or-before mean the label's newest
			for label, rows := range members(b) {
				if nodeLabel != "" && nodeLabel != label {
					continue
				}
				for _, v := range rows {
					if hashOf(v) == at.Hash {
						return b, v, nil
					}
				}
			}
		}
	case RefIndex:
		skip := at.Index
		for _, b := range bundles {
			v, ok := selectOne(b)
			if !ok {
				continue
			}
			if skip == 0 {
				return b, v, nil
			}
			skip--
		}
	}
	var zero T
	return nil, zero, refMiss(at, noun)
}

// refMiss formats the not-found error; noun is "" for schema, else the kind
// name, keeping each kind's historical message text.
func refMiss(at SnapshotRef, noun string) error {
	switch at.Kind {
	case RefLatest:
		if noun == "" {
			return fmt.Errorf("%w (latest)", ErrSnapshotNotFound)
		}
		return fmt.Errorf("%w (latest %s)", ErrSnapshotNotFound, noun)
	case RefAt:
		if noun == "" {
			return fmt.Errorf("%w (at-or-before %s)", ErrSnapshotNotFound, at.At.Format(time.RFC3339))
		}
		return fmt.Errorf("%w (%s at-or-before %s)", ErrSnapshotNotFound, noun, at.At.Format(time.RFC3339))
	case RefHash:
		if noun == "" {
			return fmt.Errorf("%w (hash %s)", ErrSnapshotNotFound, at.Hash)
		}
		return fmt.Errorf("%w (%s hash %s)", ErrSnapshotNotFound, noun, at.Hash)
	case RefIndex:
		if noun == "" {
			return fmt.Errorf("%w (latest~%d)", ErrSnapshotNotFound, at.Index)
		}
		return fmt.Errorf("%w (%s latest~%d)", ErrSnapshotNotFound, noun, at.Index)
	}
	return fmt.Errorf("unknown SnapshotRef kind: %d", at.Kind)
}

func inRange(ts time.Time, rng TimeRange) bool {
	if rng.From != nil && ts.Before(*rng.From) {
		return false
	}
	if rng.To != nil && !ts.Before(*rng.To) {
		return false
	}
	return true
}
