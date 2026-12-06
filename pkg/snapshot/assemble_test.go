package snapshot

import "testing"

func TestAssembleAnnotated_AttachesPlannerAndNodes(t *testing.T) {
	sch := &SchemaSnapshot{Database: "app"}
	pl := &PlannerStatsSnapshot{}
	h0 := &XminHorizon{Holders: []XminHolder{{Kind: "backend", Source: "backend_xid", Xmin: 100, Age: 10}}}
	h1 := &XminHorizon{Holders: []XminHolder{{Kind: "prepared", Source: "prepared_xid", Xmin: 90, Age: 20}}}
	acts := []ActivityStatsSnapshot{
		{Node: NodeIdentity{Source: "node-a"}, XminHorizon: h0},
		{Node: NodeIdentity{Source: "node-b"}, XminHorizon: h1},
	}

	a := AssembleAnnotated(sch, pl, acts)

	if a.Schema != sch {
		t.Fatal("schema not carried through")
	}
	if a.Planner != pl {
		t.Fatal("planner not attached")
	}
	if a.Merged == nil || len(a.Merged.Nodes) != 2 {
		t.Fatalf("merged activity = %+v, want 2 nodes", a.Merged)
	}
	if a.Merged.Nodes[0].Node.Source != "node-a" || a.Merged.Nodes[1].Node.Source != "node-b" {
		t.Fatalf("node order/identity lost: %+v", a.Merged.Nodes)
	}
	if a.Merged.Nodes[0].XminHorizon != h0 || a.Merged.Nodes[1].XminHorizon != h1 {
		t.Fatalf("xmin horizon not carried per node: %+v", a.Merged.Nodes)
	}
}

func TestAssembleAnnotated_NoActivityLeavesMergedNil(t *testing.T) {
	a := AssembleAnnotated(&SchemaSnapshot{}, nil, nil)
	if a.Merged != nil {
		t.Fatal("empty activity must leave Merged nil, not an empty MergedActivity")
	}
	if a.Planner != nil {
		t.Fatal("nil planner must stay nil")
	}
}
