package history

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/boringsql/dryrun/internal/schema"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

// distinct named types so the compiler catches accidental swaps
type (
	ProjectId  string
	DatabaseId string
)

type SnapshotKey struct {
	ProjectID  ProjectId
	DatabaseID DatabaseId
}

type RefKind int

const (
	RefLatest RefKind = iota
	RefAt
	RefHash
	RefIndex
)

// discriminated union: Kind selects which of At/Hash/Index is meaningful
type SnapshotRef struct {
	Kind  RefKind
	At    time.Time
	Hash  string
	Index int
}

func NewRefLatest() SnapshotRef       { return SnapshotRef{Kind: RefLatest} }
func NewRefHash(h string) SnapshotRef { return SnapshotRef{Kind: RefHash, Hash: h} }

// nth-newest (0 == latest). Positional, so content twins stay addressable where
// a hash prefix would be ambiguous. "nth" is over the backend's own List
// ordering and is NOT portable across backends: history.db counts rows (twins
// take a slot each), while the bundle stores count distinct
// captures. Only *Store mints these today.
func NewRefIndex(n int) SnapshotRef { return SnapshotRef{Kind: RefIndex, Index: n} }

// Index is an offset into a newest-first list, so a negative one addresses
// nothing; reject it centrally rather than let each backend index its slice.
func (r SnapshotRef) validate() error {
	if r.Kind == RefIndex && r.Index < 0 {
		return fmt.Errorf("%w (negative index %d)", ErrSnapshotNotFound, r.Index)
	}
	return nil
}

type TimeRange struct {
	From *time.Time
	To   *time.Time
}

type PutOutcome int

const (
	PutInserted PutOutcome = iota
	PutDeduped
)

type SnapshotKindTag int

const (
	KindSchema SnapshotKindTag = iota
	KindPlanner
	KindActivity
	KindQuery
)

// Activity/query rows live per-node; NodeLabel is empty for schema/planner.
type SnapshotKind struct {
	Tag       SnapshotKindTag
	NodeLabel string
}

func SchemaKind() SnapshotKind  { return SnapshotKind{Tag: KindSchema} }
func PlannerKind() SnapshotKind { return SnapshotKind{Tag: KindPlanner} }
func ActivityKind(label string) SnapshotKind {
	return SnapshotKind{Tag: KindActivity, NodeLabel: label}
}
func QueryKind(label string) SnapshotKind { return SnapshotKind{Tag: KindQuery, NodeLabel: label} }

func (t SnapshotKindTag) String() string {
	switch t {
	case KindSchema:
		return "schema"
	case KindPlanner:
		return "planner"
	case KindActivity:
		return "activity"
	case KindQuery:
		return "query"
	}
	return fmt.Sprintf("kind(%d)", int(t))
}

func (k SnapshotKind) String() string {
	if k.NodeLabel != "" && (k.Tag == KindActivity || k.Tag == KindQuery) {
		return k.Tag.String() + ":" + k.NodeLabel
	}
	return k.Tag.String()
}

// not MarshalText: slog and map keys would silently drop the node
func (k SnapshotKind) MarshalJSON() ([]byte, error) {
	return json.Marshal(k.Tag.String())
}

// StoredSnapshot is a tagged union over the four concrete snapshot bodies.
// Exactly one of schema/planner/activity/query is non-nil for a valid instance.
type StoredSnapshot struct {
	schema   *schema.SchemaSnapshot
	planner  *schema.PlannerStatsSnapshot
	activity *schema.ActivityStatsSnapshot
	query    *schema.QueryStatsSnapshot
}

func WrapSchema(s *schema.SchemaSnapshot) StoredSnapshot {
	return StoredSnapshot{schema: s}
}
func WrapPlanner(p *schema.PlannerStatsSnapshot) StoredSnapshot {
	return StoredSnapshot{planner: p}
}
func WrapActivity(a *schema.ActivityStatsSnapshot) StoredSnapshot {
	return StoredSnapshot{activity: a}
}
func WrapQueryStats(q *schema.QueryStatsSnapshot) StoredSnapshot {
	return StoredSnapshot{query: q}
}

func (s StoredSnapshot) Kind() SnapshotKind {
	switch {
	case s.schema != nil:
		return SchemaKind()
	case s.planner != nil:
		return PlannerKind()
	case s.activity != nil:
		return ActivityKind(s.activity.Node.Source)
	case s.query != nil:
		return QueryKind(s.query.Node.Source)
	}
	return SnapshotKind{}
}

func (s StoredSnapshot) Timestamp() time.Time {
	switch {
	case s.schema != nil:
		return s.schema.Timestamp
	case s.planner != nil:
		return s.planner.Timestamp
	case s.activity != nil:
		return s.activity.Node.Timestamp
	case s.query != nil:
		return s.query.Node.Timestamp
	}
	return time.Time{}
}

// zero for schema and planner, which are not per node
func (s StoredSnapshot) Node() schema.NodeIdentity {
	switch {
	case s.activity != nil:
		return s.activity.Node
	case s.query != nil:
		return s.query.Node
	}
	return schema.NodeIdentity{}
}

func (s StoredSnapshot) ContentHash() string {
	switch {
	case s.schema != nil:
		return s.schema.ContentHash
	case s.planner != nil:
		return s.planner.ContentHash
	case s.activity != nil:
		return s.activity.ContentHash
	case s.query != nil:
		return s.query.ContentHash
	}
	return ""
}

// schema bundles join planner/activity/query via this hash; for schema itself
// it's the content hash (a schema is its own ref).
func (s StoredSnapshot) SchemaRefHash() string {
	switch {
	case s.schema != nil:
		return s.schema.ContentHash
	case s.planner != nil:
		return s.planner.SchemaRefHash
	case s.activity != nil:
		return s.activity.SchemaRefHash
	case s.query != nil:
		return s.query.SchemaRefHash
	}
	return ""
}

func (s StoredSnapshot) Database() string {
	switch {
	case s.schema != nil:
		return s.schema.Database
	case s.planner != nil:
		return s.planner.Database
	}
	return ""
}

func (s StoredSnapshot) AsSchema() *schema.SchemaSnapshot          { return s.schema }
func (s StoredSnapshot) AsPlanner() *schema.PlannerStatsSnapshot   { return s.planner }
func (s StoredSnapshot) AsActivity() *schema.ActivityStatsSnapshot { return s.activity }
func (s StoredSnapshot) AsQueryStats() *schema.QueryStatsSnapshot  { return s.query }

type SnapshotStore interface {
	Put(ctx context.Context, key SnapshotKey, snap StoredSnapshot) (PutOutcome, error)
	Get(ctx context.Context, key SnapshotKey, kind SnapshotKind, at SnapshotRef) (StoredSnapshot, error)
	List(ctx context.Context, key SnapshotKey, kind SnapshotKind, rng TimeRange) ([]SnapshotSummary, error)
	Latest(ctx context.Context, key SnapshotKey, kind SnapshotKind) (*SnapshotSummary, error)
	ListKinds(ctx context.Context, key SnapshotKey) ([]SnapshotKind, error)
	ListKeys(ctx context.Context) ([]SnapshotKey, error)
	// other servers of a pool label, newest row each, across schema versions.
	// Empty for a label not declared a pool, so a restart never drags its old
	// server along.
	ListPoolMembers(ctx context.Context, key SnapshotKey, kind SnapshotKind) ([]SnapshotSummary, error)
	// summaries are a cache over stored rows; a missing entry is never an error
	PutSummaries(ctx context.Context, key SnapshotKey, summaries []*snapshot.StreamSummary) error
	ListSummaries(ctx context.Context, key SnapshotKey, rng TimeRange) ([]*snapshot.StreamSummary, error)
}
