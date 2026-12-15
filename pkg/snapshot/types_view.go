package snapshot

import (
	"fmt"
	"strconv"
	"strings"
)

// Not persisted: in-memory join of one SchemaSnapshot, one PlannerStatsSnapshot
// and N ActivityStatsSnapshot rows sharing the same schema_ref_hash
type AnnotatedSchema struct {
	Schema     *SchemaSnapshot
	Planner    *PlannerStatsSnapshot
	Merged     *MergedActivity
	QueryStats []QueryStatsSnapshot
}

// one entry per node, except a label that rotates between servers: one per server
type MergedActivity struct {
	Nodes []NodeActivity
}

// true when several servers share this label, so listings must tell them apart
func (m *MergedActivity) LabelRepeats(source string) bool {
	if m == nil {
		return false
	}
	seen := 0
	for i := range m.Nodes {
		if m.Nodes[i].Node.Source == source {
			seen++
		}
	}
	return seen > 1
}

type NodeActivity struct {
	Node        NodeIdentity
	Tables      []TableActivityEntry
	Indexes     []IndexActivityEntry
	XminHorizon *XminHorizon
}

// Oldest is the first holder; the capture keeps them oldest first.
func (h *XminHorizon) Oldest() *XminHolder {
	if h == nil || len(h.Holders) == 0 {
		return nil
	}
	return &h.Holders[0]
}

// Shared counts holders at the same xmin, the one asked about included.
func (h *XminHorizon) Shared(xmin int64) int {
	n := 0
	if h == nil {
		return 0
	}
	for i := range h.Holders {
		if h.Holders[i].Xmin == xmin {
			n++
		}
	}
	return n
}

// Describe renders a holder for the vacuum finding sentence. A backend's State
// is empty without pg_read_all_stats; a slot's is always set by the capture.
func (h *XminHolder) Describe() string {
	if h == nil {
		return ""
	}
	since := ""
	if h.Since != nil {
		since = " since " + h.Since.UTC().Format("2006-01-02 15:04")
	}
	switch h.Kind {
	case "slot":
		return fmt.Sprintf("%s slot %q%s", h.State, h.Name, since)
	case "prepared":
		out := fmt.Sprintf("prepared transaction %q", h.Name)
		if h.User != "" {
			out += " (owner " + h.User + ")"
		}
		return out + since
	}
	out := "backend"
	if h.State != "" {
		out = h.State + " backend"
	}
	var bits []string
	if h.PID != nil {
		bits = append(bits, "pid "+strconv.FormatInt(*h.PID, 10))
	}
	if h.User != "" {
		bits = append(bits, "user "+h.User)
	}
	if h.Application != "" {
		bits = append(bits, "application "+h.Application)
	}
	if len(bits) > 0 {
		out += " " + strings.Join(bits, ", ")
	}
	return out + since
}

func (a *AnnotatedSchema) SizingFor(q QualifiedName) *TableSizing {
	if a == nil || a.Planner == nil {
		return nil
	}
	for i := range a.Planner.Tables {
		if a.Planner.Tables[i].Table == q {
			return &a.Planner.Tables[i].Sizing
		}
	}
	return nil
}

// TableBloatFor returns the bloat estimate for the table computed at snapshot time, or nil.
func (a *AnnotatedSchema) TableBloatFor(q QualifiedName) *BloatEstimate {
	if a == nil || a.Planner == nil {
		return nil
	}
	for i := range a.Planner.Tables {
		if a.Planner.Tables[i].Table == q {
			return a.Planner.Tables[i].Bloat
		}
	}
	return nil
}

func (a *AnnotatedSchema) IndexSizingFor(table QualifiedName, index string) *IndexSizing {
	if a == nil || a.Planner == nil {
		return nil
	}
	for i := range a.Planner.Indexes {
		if a.Planner.Indexes[i].Table == table && a.Planner.Indexes[i].Index == index {
			return &a.Planner.Indexes[i].Sizing
		}
	}
	return nil
}

// the label's newest row; on a rotating label that is one server, not a sum
func (a *AnnotatedSchema) ActivityForNode(source string, q QualifiedName) *TableActivity {
	if a == nil || a.Merged == nil {
		return nil
	}
	for i := range a.Merged.Nodes {
		if a.Merged.Nodes[i].Node.Source != source {
			continue
		}
		for j := range a.Merged.Nodes[i].Tables {
			if a.Merged.Nodes[i].Tables[j].Table == q {
				return &a.Merged.Nodes[i].Tables[j].Activity
			}
		}
	}
	return nil
}

// the label's newest row; on a rotating label that is one server, not a sum
func (a *AnnotatedSchema) IndexActivityForNode(source string, table QualifiedName, index string) *IndexActivity {
	if a == nil || a.Merged == nil {
		return nil
	}
	for i := range a.Merged.Nodes {
		if a.Merged.Nodes[i].Node.Source != source {
			continue
		}
		for j := range a.Merged.Nodes[i].Indexes {
			e := &a.Merged.Nodes[i].Indexes[j]
			if e.Table == table && e.Index == index {
				return &e.Activity
			}
		}
	}
	return nil
}

// one identity per label: a rotating label's first entry, its newest row
func (a *AnnotatedSchema) Nodes() []NodeIdentity {
	if a == nil || a.Merged == nil {
		return nil
	}
	seen := map[string]bool{}
	out := make([]NodeIdentity, 0, len(a.Merged.Nodes))
	for i := range a.Merged.Nodes {
		if n := a.Merged.Nodes[i].Node; !seen[n.Source] {
			seen[n.Source] = true
			out = append(out, n)
		}
	}
	return out
}

// First non-standby's row; standbys don't run autovacuum so timestamps live on primaries
func (a *AnnotatedSchema) PrimaryActivity(q QualifiedName) *TableActivity {
	if a == nil || a.Merged == nil {
		return nil
	}
	var fallback *TableActivity
	for i := range a.Merged.Nodes {
		n := &a.Merged.Nodes[i]
		for j := range n.Tables {
			if n.Tables[j].Table != q {
				continue
			}
			if !n.Node.IsStandby {
				return &n.Tables[j].Activity
			}
			if fallback == nil {
				fallback = &n.Tables[j].Activity
			}
		}
	}
	return fallback
}

// PrimaryXminHorizon is the first non-standby node's horizon; a standby holder
// delays replay, not vacuum.
func (a *AnnotatedSchema) PrimaryXminHorizon() *XminHorizon {
	if a == nil || a.Merged == nil {
		return nil
	}
	var fallback *XminHorizon
	for i := range a.Merged.Nodes {
		n := &a.Merged.Nodes[i]
		if n.XminHorizon == nil {
			continue
		}
		if !n.Node.IsStandby {
			return n.XminHorizon
		}
		if fallback == nil {
			fallback = n.XminHorizon
		}
	}
	return fallback
}

func (a *AnnotatedSchema) PrimaryIndexActivity(table QualifiedName, index string) *IndexActivity {
	if a == nil || a.Merged == nil {
		return nil
	}
	var fallback *IndexActivity
	for i := range a.Merged.Nodes {
		n := &a.Merged.Nodes[i]
		for j := range n.Indexes {
			e := &n.Indexes[j]
			if e.Table != table || e.Index != index {
				continue
			}
			if !n.Node.IsStandby {
				return &e.Activity
			}
			if fallback == nil {
				fallback = &e.Activity
			}
		}
	}
	return fallback
}

// Sums seq_scan / idx_scan across every node for the table
func (a *AnnotatedSchema) TotalTableScans(q QualifiedName) (seq, idx int64) {
	if a == nil || a.Merged == nil {
		return 0, 0
	}
	for i := range a.Merged.Nodes {
		for j := range a.Merged.Nodes[i].Tables {
			if a.Merged.Nodes[i].Tables[j].Table == q {
				seq += a.Merged.Nodes[i].Tables[j].Activity.SeqScan
				idx += a.Merged.Nodes[i].Tables[j].Activity.IdxScan
			}
		}
	}
	return seq, idx
}

// Sums IdxScan across every node for the index
func (a *AnnotatedSchema) TotalIndexScans(table QualifiedName, index string) int64 {
	if a == nil || a.Merged == nil {
		return 0
	}
	var n int64
	for i := range a.Merged.Nodes {
		for j := range a.Merged.Nodes[i].Indexes {
			e := &a.Merged.Nodes[i].Indexes[j]
			if e.Table == table && e.Index == index {
				n += e.Activity.IdxScan
			}
		}
	}
	return n
}

// IndexScansMeasured: a zero from TotalIndexScans means "never scanned" only when this holds.
func (a *AnnotatedSchema) IndexScansMeasured(table QualifiedName, index string) bool {
	if a == nil || a.Merged == nil {
		return false
	}
	for i := range a.Merged.Nodes {
		for j := range a.Merged.Nodes[i].Indexes {
			e := &a.Merged.Nodes[i].Indexes[j]
			if e.Table == table && e.Index == index {
				return true
			}
		}
	}
	return false
}

// HasIndexActivity: any node captured per-index activity.
func (a *AnnotatedSchema) HasIndexActivity() bool {
	if a == nil || a.Merged == nil {
		return false
	}
	for i := range a.Merged.Nodes {
		if len(a.Merged.Nodes[i].Indexes) > 0 {
			return true
		}
	}
	return false
}

// HasTableActivity: any node captured per-table activity.
func (a *AnnotatedSchema) HasTableActivity() bool {
	if a == nil || a.Merged == nil {
		return false
	}
	for i := range a.Merged.Nodes {
		if len(a.Merged.Nodes[i].Tables) > 0 {
			return true
		}
	}
	return false
}

func (a *AnnotatedSchema) ColumnStats(table QualifiedName, column string) *ColumnStats {
	if e := a.ColumnStatsEntry(table, column); e != nil {
		return &e.Stats
	}
	return nil
}

// ColumnStatsEntry is like ColumnStats but also exposes Inherited for injection.
func (a *AnnotatedSchema) ColumnStatsEntry(table QualifiedName, column string) *ColumnStatsEntry {
	if a == nil || a.Planner == nil {
		return nil
	}
	for i := range a.Planner.Columns {
		e := &a.Planner.Columns[i]
		if e.Table == table && e.Column == column {
			return e
		}
	}
	return nil
}
