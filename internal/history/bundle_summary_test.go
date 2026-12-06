package history

import (
	"context"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/boringsql/dryrun/internal/schema"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

func putBundleSummaries(t *testing.T, s SnapshotStore, k SnapshotKey, ss ...*snapshot.StreamSummary) {
	t.Helper()
	if err := s.PutSummaries(context.Background(), k, ss); err != nil {
		t.Fatalf("put summaries: %v", err)
	}
}

func listBundleSummaries(t *testing.T, s SnapshotStore, k SnapshotKey) map[string]*snapshot.StreamSummary {
	t.Helper()
	got, err := s.ListSummaries(context.Background(), k, TimeRange{})
	if err != nil {
		t.Fatalf("list summaries: %v", err)
	}
	out := make(map[string]*snapshot.StreamSummary, len(got))
	for _, ss := range got {
		out[ss.Kind+"|"+ss.Node+"|"+ss.ContentHash] = ss
	}
	return out
}

type bundleSeed struct{ ref, planner, activity, query, deps string }

// seedSummaryBundle writes one bundle; empty hashes skip a kind.
func seedSummaryBundle(t *testing.T, s SnapshotStore, k SnapshotKey, seed bundleSeed, base time.Time) {
	t.Helper()
	schemaSnap := testSnapshot(seed.ref, "appdb")
	schemaSnap.Timestamp = base
	schemaSnap.DependenciesHash = seed.deps
	puts := []StoredSnapshot{WrapSchema(schemaSnap)}
	if seed.planner != "" {
		p := plannerFixture(seed.ref, seed.planner, "appdb")
		p.Timestamp = base
		puts = append(puts, WrapPlanner(p))
	}
	if seed.activity != "" {
		a := activityFixture(seed.ref, seed.activity, "primary", false)
		a.Node.Timestamp = base
		puts = append(puts, WrapActivity(a))
	}
	if seed.query != "" {
		q := queryStatsFixture(seed.ref, seed.query, "primary")
		q.Node.Timestamp = base
		puts = append(puts, WrapQueryStats(q))
	}
	for _, put := range puts {
		if _, err := s.Put(context.Background(), k, put); err != nil {
			t.Fatalf("seed %s: %v", put.Kind(), err)
		}
	}
}

// A summary belongs to the bundle its schema ref names. Node labels and pool
// members must survive the JSON wire, including a body only a member row owns.
func TestBundleSummariesRoundTrip(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	s, err := NewFilesystemStore(root)
	if err != nil {
		t.Fatal(err)
	}
	k := key("acme", "primary")
	t0 := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	bootA, bootB := t0.Add(-72*time.Hour), t0.Add(-48*time.Hour)

	seedSummaryBundle(t, s, k, bundleSeed{ref: "sref", planner: "pl-1", query: "qs-1"}, t0)
	for _, a := range []*schema.ActivityStatsSnapshot{
		poolBundleActivity("act-a1", t0, bootA, true),
		poolBundleActivity("act-b1", t0.Add(time.Minute), bootB, true),
		poolBundleActivity("act-a2", t0.Add(2*time.Minute), bootA, true),
	} {
		if _, err := s.Put(ctx, k, WrapActivity(a)); err != nil {
			t.Fatal(err)
		}
	}

	want := []*snapshot.StreamSummary{
		summaryFixture(KindSchema.String(), "", "sref", "sref", t0, t0),
		summaryFixture(KindPlanner.String(), "", "pl-1", "sref", t0, t0),
		summaryFixture(KindActivity.String(), "pool", "act-a2", "sref", t0.Add(2*time.Minute), t0.Add(2*time.Minute)),
		summaryFixture(KindActivity.String(), "pool", "act-b1", "sref", t0.Add(time.Minute), t0.Add(time.Minute)),
		summaryFixture(KindQuery.String(), "primary", "qs-1", "sref", t0, t0),
	}
	putBundleSummaries(t, s, k, want...)

	check := func(s SnapshotStore) {
		t.Helper()
		got := listBundleSummaries(t, s, k)
		if len(got) != len(want) {
			t.Fatalf("summaries = %d, want %d", len(got), len(want))
		}
		for _, ss := range want {
			key := ss.Kind + "|" + ss.Node + "|" + ss.ContentHash
			row, ok := got[key]
			if !ok {
				t.Fatalf("missing %s", key)
			}
			if row.Node != ss.Node || row.SchemaRef != ss.SchemaRef {
				t.Errorf("%s = node %q ref %q, want %q/%q", key, row.Node, row.SchemaRef, ss.Node, ss.SchemaRef)
			}
		}
	}
	// the reopened store decodes from disk, lean for the listing
	reopened, err := NewFilesystemStore(root)
	if err != nil {
		t.Fatal(err)
	}
	check(reopened)
}

// Newer version wins; equal version needs a strictly newer source to replace.
func TestBundleSummariesReplacementRules(t *testing.T) {
	s, _ := countingFsStore(t)
	k := key("acme", "primary")
	base := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	seedSummaryBundle(t, s, k, bundleSeed{ref: "sref", planner: "pl-1"}, base)

	write := func(version int, source time.Time, more int) {
		t.Helper()
		ss := summaryFixture(KindPlanner.String(), "", "pl-1", "sref", base, source)
		ss.Version = version
		ss.Planner.More = more
		putBundleSummaries(t, s, k, ss)
	}
	more := func() (int, int) {
		t.Helper()
		got := listBundleSummaries(t, s, k)["planner||pl-1"]
		if got == nil {
			t.Fatal("planner summary missing")
		}
		return got.Version, got.Planner.More
	}

	write(snapshot.SummaryVersion, base, 1)
	write(snapshot.SummaryVersion, base, 2) // equal version and source: keep the first body
	if v, m := more(); v != snapshot.SummaryVersion || m != 1 {
		t.Fatalf("equal version/source replaced the body: v%d more=%d", v, m)
	}

	write(snapshot.SummaryVersion, base.Add(time.Hour), 3)
	if v, m := more(); v != snapshot.SummaryVersion || m != 3 {
		t.Fatalf("newer source did not replace: v%d more=%d", v, m)
	}

	write(snapshot.SummaryVersion-1, base.Add(2*time.Hour), 4)
	if v, m := more(); v != snapshot.SummaryVersion || m != 3 {
		t.Fatalf("older version downgraded a summary: v%d more=%d", v, m)
	}

	write(snapshot.SummaryVersion+1, base.Add(-time.Hour), 5)
	if v, m := more(); v != snapshot.SummaryVersion+1 || m != 5 {
		t.Fatalf("newer version did not replace: v%d more=%d", v, m)
	}

	// a missing SourceAt compares as TakenAt, like the local store
	write(snapshot.SummaryVersion+1, time.Time{}, 6)
	if v, m := more(); v != snapshot.SummaryVersion+1 || m != 6 {
		t.Fatalf("zero SourceAt did not fall back to TakenAt: v%d more=%d", v, m)
	}
	write(snapshot.SummaryVersion+1, time.Time{}, 7)
	if v, m := more(); v != snapshot.SummaryVersion+1 || m != 6 {
		t.Fatalf("equal version and effective source replaced the body: v%d more=%d", v, m)
	}
}

// A batch groups by bundle: two schema refs mean two loads and two saves even
// when one ref carries several summaries.
func TestBundleSummariesBatchSavesEachBundleOnce(t *testing.T) {
	s, cb := countingFsStore(t)
	k := key("acme", "primary")
	base := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	seedSummaryBundle(t, s, k, bundleSeed{ref: "sref-a", planner: "pl-a", activity: "act-a"}, base)
	seedSummaryBundle(t, s, k, bundleSeed{ref: "sref-b", planner: "pl-b"}, base)
	cb.saves, cb.loads = 0, 0

	putBundleSummaries(t, s, k,
		summaryFixture(KindPlanner.String(), "", "pl-a", "sref-a", base, base),
		summaryFixture(KindActivity.String(), "primary", "act-a", "sref-a", base, base),
		summaryFixture(KindPlanner.String(), "", "pl-b", "sref-b", base, base),
	)
	if cb.saves != 2 || cb.loads != 2 {
		t.Fatalf("loads/saves = %d/%d, want one each per bundle (2/2)", cb.loads, cb.saves)
	}
	if got := listBundleSummaries(t, s, k); len(got) != 3 {
		t.Fatalf("summaries = %d, want 3", len(got))
	}
}

// TakenAt filters and newest-first order, To exclusive — same semantics as the
// local store's ListSummaries.
func TestBundleListSummariesFiltersTakenAt(t *testing.T) {
	ctx := context.Background()
	s, _ := countingFsStore(t)
	k := key("acme", "primary")
	base := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	seedSummaryBundle(t, s, k, bundleSeed{ref: "sref", planner: "pl-1", activity: "act-1", query: "qs-1"}, base)
	putBundleSummaries(t, s, k,
		summaryFixture(KindPlanner.String(), "", "pl-1", "sref", base, base),
		summaryFixture(KindActivity.String(), "primary", "act-1", "sref", base.Add(time.Hour), base.Add(time.Hour)),
		summaryFixture(KindQuery.String(), "primary", "qs-1", "sref", base.Add(2*time.Hour), base.Add(2*time.Hour)),
	)

	from := base.Add(time.Hour)
	got, err := s.ListSummaries(ctx, k, TimeRange{From: &from})
	if err != nil || len(got) != 2 || got[0].Kind != "query" || got[1].Kind != "activity" {
		t.Fatalf("From: %+v, %v", got, err)
	}
	to := base.Add(2 * time.Hour)
	got, err = s.ListSummaries(ctx, k, TimeRange{To: &to})
	if err != nil || len(got) != 2 || got[0].Kind != "activity" || got[1].Kind != "planner" {
		t.Fatalf("To: %+v, %v", got, err)
	}
}

// Put and PutSummaries share the bundle lock; a concurrent merge must not drop
// a summary written by the other path.
func TestBundleStoreConcurrentPutAndSummaries(t *testing.T) {
	ctx := context.Background()
	s, err := NewFilesystemStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	k := key("acme", "primary")
	base := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	seedSummaryBundle(t, s, k, bundleSeed{
		ref: "sref", planner: "pl-1", activity: "act-1", query: "qs-1",
	}, base)

	done := make(chan error, 3)
	go func() {
		done <- s.PutSummaries(ctx, k, []*snapshot.StreamSummary{
			summaryFixture(KindPlanner.String(), "", "pl-1", "sref", base, base),
		})
	}()
	go func() {
		done <- s.PutSummaries(ctx, k, []*snapshot.StreamSummary{
			summaryFixture(KindQuery.String(), "primary", "qs-1", "sref", base, base),
		})
	}()
	go func() {
		extra := activityFixture("sref", "act-2", "replica", false)
		extra.Node.Timestamp = base.Add(time.Minute)
		_, err := s.Put(ctx, k, WrapActivity(extra))
		done <- err
	}()
	for i := 0; i < 3; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}

	got := listBundleSummaries(t, s, k)
	if len(got) != 2 || got["planner||pl-1"] == nil || got["query|primary|qs-1"] == nil {
		t.Fatalf("summaries lost by concurrent writes: %+v", got)
	}
	if _, err := s.Get(ctx, k, ActivityKind("replica"), NewRefLatest()); err != nil {
		t.Fatalf("concurrent activity put lost: %v", err)
	}
}

// save() is the invariant point: a row the bundle no longer holds takes its
// summary with it, so --full and pool eviction cannot accumulate bodies.
func TestBundleSaveDropsOrphanSummaries(t *testing.T) {
	ctx := context.Background()
	s, err := NewFilesystemStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	k := key("acme", "primary")
	base := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	seedSummaryBundle(t, s, k, bundleSeed{
		ref: "sref", planner: "pl-1", activity: "act-1", query: "qs-1", deps: "dep-1",
	}, base)
	putBundleSummaries(t, s, k,
		summaryFixture(KindPlanner.String(), "", "pl-1", "sref", base, base),
		summaryFixture(KindActivity.String(), "primary", "act-1", "sref", base, base),
		summaryFixture(KindQuery.String(), "primary", "qs-1", "sref", base, base),
	)

	replaced := plannerFixture("sref", "pl-2", "appdb")
	replaced.Timestamp = base.Add(time.Minute)
	if _, err := s.Put(ctx, k, WrapPlanner(replaced)); err != nil {
		t.Fatal(err)
	}
	got := listBundleSummaries(t, s, k)
	if len(got) != 2 || got["planner||pl-1"] != nil {
		t.Fatalf("planner replacement kept its summary: %+v", got)
	}

	replacedActivity := activityFixture("sref", "act-2", "primary", false)
	replacedActivity.Node.Timestamp = base.Add(time.Minute)
	if _, err := s.Put(ctx, k, WrapActivity(replacedActivity)); err != nil {
		t.Fatal(err)
	}
	if got := listBundleSummaries(t, s, k); len(got) != 1 || got["query|primary|qs-1"] == nil {
		t.Fatalf("activity replacement kept its summary: %+v", got)
	}

	replacedQuery := queryStatsFixture("sref", "qs-2", "primary")
	replacedQuery.Node.Timestamp = base.Add(time.Minute)
	if _, err := s.Put(ctx, k, WrapQueryStats(replacedQuery)); err != nil {
		t.Fatal(err)
	}
	if got := listBundleSummaries(t, s, k); len(got) != 0 {
		t.Fatalf("query replacement kept its summary: %+v", got)
	}

	// an in-place schema refresh invalidates its summary even though the hash survives
	putBundleSummaries(t, s, k, summaryFixture(KindSchema.String(), "", "sref", "sref", base, base))
	refresh := testSnapshot("sref", "appdb")
	refresh.Timestamp = base.Add(time.Minute)
	refresh.DependenciesHash = "dep-2"
	if _, err := s.Put(ctx, k, WrapSchema(refresh)); err != nil {
		t.Fatal(err)
	}
	if got := listBundleSummaries(t, s, k); len(got) != 0 {
		t.Fatalf("schema refresh kept its summary: %+v", got)
	}
}

// Old bundles have no summaries field and newer ones can carry fields this
// binary does not know; both must decode.
func TestBundleDecodeToleratesSummaryCompatibility(t *testing.T) {
	pre, err := EncodeBundle(&Bundle{Schema: testSnapshot("old-schema", "appdb")})
	if err != nil {
		t.Fatal(err)
	}
	unknown := compressBundleJSON(t, []byte(`{"schema":{"content_hash":"future"},"unknown_field":{"a":1}}`))

	for name, decode := range map[string]func([]byte) (*Bundle, error){
		"full": DecodeBundle,
		"lean": decodeLeanBundle,
	} {
		b, err := decode(pre)
		if err != nil {
			t.Fatalf("%s decode of a pre-summary bundle: %v", name, err)
		}
		if len(b.Summaries) != 0 {
			t.Errorf("%s decode invented summaries: %+v", name, b.Summaries)
		}

		b, err = decode(unknown)
		if err != nil {
			t.Fatalf("%s decode with an unknown field: %v", name, err)
		}
		if b.Schema == nil || b.Schema.ContentHash != "future" {
			t.Errorf("%s decode lost the known field: %+v", name, b.Schema)
		}
	}
}

func compressBundleJSON(t *testing.T, plain []byte) []byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	return enc.EncodeAll(plain, nil)
}
