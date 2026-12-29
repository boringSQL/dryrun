package mcp

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/pkg/lint"
)

type (
	testLogVersion struct {
		Hash     string            `json:"hash"`
		RefName  string            `json:"ref_name"`
		Delta    json.RawMessage   `json:"delta"`
		Captures []json.RawMessage `json:"captures"`
	}
	testLogResult struct {
		Versions []testLogVersion `json:"versions"`
		Older    int              `json:"older"`
		Meta     map[string]any   `json:"_meta"`
	}
	testNodesResult struct {
		Nodes []struct {
			Label         string   `json:"label"`
			Role          string   `json:"role"`
			LastCapture   string   `json:"last_capture"`
			Members       int      `json:"members"`
			Fingerprinted int      `json:"fingerprinted_rows"`
			Stale         bool     `json:"stale"`
			Streams       []string `json:"streams"`
		} `json:"nodes"`
		Count    int            `json:"count"`
		Warnings []string       `json:"warnings"`
		Meta     map[string]any `json:"_meta"`
	}
)

func decodeStructured(t *testing.T, res *mcp.CallToolResult, v any) {
	t.Helper()
	b, err := json.Marshal(res.StructuredContent)
	if err != nil {
		t.Fatalf("marshal structured content: %v", err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatalf("decode structured content: %v\n%s", err, b)
	}
}

func TestSnapshotLogListsVersionsAndHonorsLimit(t *testing.T) {
	hist := historyStore(t)
	base := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	for i, table := range []string{"one", "two", "three"} {
		put(t, hist, datedSnap(t, base.Add(time.Duration(i)*time.Hour), table))
	}
	srv := serverWithHistory(t, minimalSnapshot(), hist)

	res, err := srv.handleSnapshotLog(context.Background(), reqWith(map[string]any{"limit": float64(2)}))
	if err != nil {
		t.Fatalf("handleSnapshotLog: %v", err)
	}
	var out testLogResult
	decodeStructured(t, res, &out)
	if len(out.Versions) != 2 {
		t.Fatalf("versions = %d, want 2 (limit)", len(out.Versions))
	}
	if out.Older != 1 {
		t.Errorf("older = %d, want 1", out.Older)
	}
	first := out.Versions[0]
	if first.Hash != "three" || first.RefName != "latest" {
		t.Errorf("first version = %+v, want hash three at latest", first)
	}
	if len(first.Delta) == 0 || string(first.Delta) == "null" {
		t.Errorf("first version should carry its delta against the predecessor: %s", first.Delta)
	}
	second := out.Versions[1]
	if second.Hash != "two" || second.RefName != "latest~1" {
		t.Errorf("second version = %+v, want hash two at latest~1", second)
	}
	if hint, _ := out.Meta["hint"].(string); hint == "" {
		t.Errorf("expected a hint on the result, got %+v", out.Meta)
	}
}

func TestSnapshotLogTableFilterAndErrors(t *testing.T) {
	hist := historyStore(t)
	base := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	put(t, hist, datedSnap(t, base, "one"))
	put(t, hist, datedSnap(t, base.Add(time.Hour), "two"))
	srv := serverWithHistory(t, minimalSnapshot(), hist)

	res, err := srv.handleSnapshotLog(context.Background(), reqWith(map[string]any{"table": "two"}))
	if err != nil {
		t.Fatalf("handleSnapshotLog: %v", err)
	}
	var out testLogResult
	decodeStructured(t, res, &out)
	if len(out.Versions) != 1 || out.Versions[0].Hash != "two" {
		t.Errorf("table filter = %+v, want only the two version", out.Versions)
	}

	badSince, err := srv.handleSnapshotLog(context.Background(), reqWith(map[string]any{"since": "not-a-duration"}))
	if err != nil {
		t.Fatalf("bad since handler error: %v", err)
	}
	if !badSince.IsError {
		t.Errorf("bad since should be an error result")
	}

	badKind, err := srv.handleSnapshotLog(context.Background(), reqWith(map[string]any{"kind": "nope"}))
	if err != nil {
		t.Fatalf("bad kind handler error: %v", err)
	}
	if !badKind.IsError {
		t.Errorf("bad kind should be an error result")
	}

	// kind is normalized, and schema captures are not node-scoped: this pair
	// matches nothing rather than returning unfiltered schema versions.
	schemaNode, err := srv.handleSnapshotLog(context.Background(), reqWith(map[string]any{"kind": " schema ", "node": "ghost"}))
	if err != nil {
		t.Fatalf("schema+node handler error: %v", err)
	}
	var empty testLogResult
	decodeStructured(t, schemaNode, &empty)
	if len(empty.Versions) != 0 {
		t.Errorf("kind=schema with node filter returned %d versions, want 0", len(empty.Versions))
	}
}

func TestSnapshotLogWithoutHistoryExplainsHowToStart(t *testing.T) {
	srv := NewOfflineServer(minimalSnapshot(), lint.DefaultConfig())
	res, err := srv.handleSnapshotLog(context.Background(), reqWith(nil))
	if err != nil {
		t.Fatalf("handleSnapshotLog: %v", err)
	}
	if !res.IsError {
		t.Fatalf("expected error result without history")
	}
	text := res.Content[0].(mcp.TextContent).Text
	if !strings.Contains(text, "No snapshot history found") || !strings.Contains(text, "dryrun init") {
		t.Errorf("missing-history message lacks guidance: %q", text)
	}
}

func TestSnapshotNodesListsInventoryWarningsAndStaleness(t *testing.T) {
	hist := historyStore(t)
	old := time.Now().UTC().Add(-8 * 24 * time.Hour)
	if _, err := hist.PutActivity(context.Background(), testKey, activityAt(old, "primary")); err != nil {
		t.Fatal(err)
	}
	srv := serverWithHistory(t, minimalSnapshot(), hist)

	res, err := srv.handleSnapshotNodes(context.Background(), reqWith(nil))
	if err != nil {
		t.Fatalf("handleSnapshotNodes: %v", err)
	}
	var out testNodesResult
	decodeStructured(t, res, &out)
	if out.Count != 1 || len(out.Nodes) != 1 {
		t.Fatalf("nodes = %+v, want one", out.Nodes)
	}
	n := out.Nodes[0]
	if n.Label != "primary" || !n.Stale {
		t.Errorf("node = %+v, want primary and stale", n)
	}
	if len(n.Streams) != 1 || n.Streams[0] != "activity" {
		t.Errorf("streams = %v, want [activity]", n.Streams)
	}
	if n.Role != history.NodeRolePrimary {
		t.Errorf("role = %q, want primary", n.Role)
	}
	if n.LastCapture == "" || strings.HasPrefix(n.LastCapture, "0001-") {
		t.Errorf("last_capture = %q, want a real timestamp", n.LastCapture)
	}
	if n.Fingerprinted != 0 || n.Members != 0 {
		t.Errorf("fingerprinted=%d members=%d, want 0/0 unknown", n.Fingerprinted, n.Members)
	}
	joined := strings.Join(out.Warnings, "\n")
	if !strings.Contains(joined, "nothing captured in 8 days") {
		t.Errorf("warnings lost the staleness anomaly: %q", joined)
	}

	unknown := snapshotNodeFrom(history.NodeSummary{Label: "p", Role: history.NodeRoleUnknown, Streams: nil}, false)
	if unknown.Role != "unknown" || unknown.Streams == nil || unknown.LastCapture != "" {
		t.Errorf("unknown-role node = %+v, want role unknown, non-nil streams, empty last_capture", unknown)
	}
}

// Drives both tools through the production-shaped server (input and output
// schema validation on), so a payload that drifts from its declared schema
// fails here rather than in a client.
func TestSnapshotHistoryToolsThroughClient(t *testing.T) {
	hist := historyStore(t)
	base := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	put(t, hist, datedSnap(t, base, "one"))
	put(t, hist, datedSnap(t, base.Add(time.Hour), "two"))
	if _, err := hist.PutActivity(context.Background(), testKey, activityAt(base.Add(time.Hour), "primary")); err != nil {
		t.Fatal(err)
	}
	c := serveOffline(t, serverWithHistory(t, datedSnap(t, base.Add(time.Hour), "two"), hist))

	if got := callTool(t, c, "snapshot_log", map[string]any{"limit": float64(1)}); !strings.Contains(got, "latest") {
		t.Errorf("snapshot_log text = %q", got)
	}
	if got := callTool(t, c, "snapshot_nodes", nil); !strings.Contains(got, "primary") {
		t.Errorf("snapshot_nodes text = %q", got)
	}
}

func TestSnapshotLogOffsetPagesWithNextCall(t *testing.T) {
	hist := historyStore(t)
	base := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	for i, table := range []string{"one", "two", "three", "four"} {
		put(t, hist, datedSnap(t, base.Add(time.Duration(i)*time.Hour), table))
	}
	srv := serverWithHistory(t, minimalSnapshot(), hist)

	res, err := srv.handleSnapshotLog(context.Background(), reqWith(map[string]any{"limit": float64(2)}))
	if err != nil {
		t.Fatalf("handleSnapshotLog: %v", err)
	}
	var first testLogResult
	decodeStructured(t, res, &first)
	if len(first.Versions) != 2 || first.Older != 2 {
		t.Fatalf("first page versions=%d older=%d, want 2/2", len(first.Versions), first.Older)
	}
	nextRaw, ok := first.Meta["next"].([]any)
	if !ok || len(nextRaw) != 1 {
		t.Fatalf("_meta.next = %#v, want one snapshot_log call", first.Meta["next"])
	}
	call := nextRaw[0].(map[string]any)
	args := call["args"].(map[string]any)
	if call["tool"] != "snapshot_log" || args["offset"] != float64(2) || args["limit"] != float64(2) {
		t.Fatalf("next call = %#v, want offset 2 limit 2", call)
	}

	res2, err := srv.handleSnapshotLog(context.Background(), reqWith(args))
	if err != nil {
		t.Fatalf("handleSnapshotLog page 2: %v", err)
	}
	var second testLogResult
	decodeStructured(t, res2, &second)
	if len(second.Versions) != 2 || second.Older != 0 || second.Versions[0].Hash != "two" {
		t.Errorf("second page = %+v, want two/one and older 0", second)
	}
}

func TestSnapshotLogDoesNotPersistSummaries(t *testing.T) {
	hist := historyStore(t)
	base := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	put(t, hist, datedSnap(t, base, "one"))
	act := activityAt(base.Add(time.Minute), "primary")
	act.SchemaRefHash = "one"
	if _, err := hist.PutActivity(context.Background(), testKey, act); err != nil {
		t.Fatal(err)
	}
	srv := serverWithHistory(t, datedSnap(t, base, "one"), hist)

	res, err := srv.handleSnapshotLog(context.Background(), reqWith(nil))
	if err != nil {
		t.Fatalf("handleSnapshotLog: %v", err)
	}
	var out testLogResult
	decodeStructured(t, res, &out)
	if len(out.Versions) != 1 || len(out.Versions[0].Captures) != 1 {
		t.Fatalf("versions/captures = %d/%d, want 1/1", len(out.Versions), len(out.Versions[0].Captures))
	}
	stored, err := hist.ListSummaries(context.Background(), testKey, history.TimeRange{})
	if err != nil {
		t.Fatal(err)
	}
	if len(stored) != 0 {
		t.Errorf("MCP snapshot_log persisted %d summaries into history.db, want 0", len(stored))
	}
}
