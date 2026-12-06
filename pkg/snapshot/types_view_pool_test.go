package snapshot

import (
	"testing"
	"time"
)

// A rotating label lists one entry per server, newest first. Nodes() names
// labels, so it keeps that first entry and drops the repeats.
func TestNodesListsEachLabelOnce(t *testing.T) {
	t0 := time.Date(2026, 7, 31, 8, 0, 0, 0, time.UTC)
	a := &AnnotatedSchema{Merged: &MergedActivity{Nodes: []NodeActivity{
		{Node: NodeIdentity{Source: "primary", Timestamp: t0}},
		{Node: NodeIdentity{Source: "pool", Timestamp: t0}},
		{Node: NodeIdentity{Source: "pool", Timestamp: t0.Add(-time.Hour)}},
	}}}
	got := a.Nodes()
	if len(got) != 2 || got[0].Source != "primary" || got[1].Source != "pool" || !got[1].Timestamp.Equal(t0) {
		t.Fatalf("want primary and pool's newest row, got %+v", got)
	}
	if !a.Merged.LabelRepeats("pool") || a.Merged.LabelRepeats("primary") {
		t.Error("LabelRepeats must see only the rotating label")
	}
}

// A standby holder delays replay on that node; it does not hold back vacuum on
// the primary, so the primary's horizon must win even when listed second.
func TestPrimaryXminHorizonSkipsStandby(t *testing.T) {
	replica := &XminHorizon{Holders: []XminHolder{{Kind: "slot", Source: "slot_xmin", Xmin: 900, Age: 900}}}
	primary := &XminHorizon{Holders: []XminHolder{{Kind: "backend", Source: "backend_xid", Xmin: 100, Age: 10}}}
	a := &AnnotatedSchema{Merged: &MergedActivity{Nodes: []NodeActivity{
		{Node: NodeIdentity{Source: "replica1", IsStandby: true}, XminHorizon: replica},
		{Node: NodeIdentity{Source: "primary"}, XminHorizon: primary},
	}}}
	if got := a.PrimaryXminHorizon(); got != primary {
		t.Fatalf("want the primary's horizon, got %+v", got)
	}
}

// With only a standby captured there is no primary answer, but naming the
// standby's holder still beats silence.
func TestPrimaryXminHorizonFallsBackToStandby(t *testing.T) {
	replica := &XminHorizon{Holders: []XminHolder{{Kind: "backend", Source: "backend_xid", Xmin: 100, Age: 10}}}
	a := &AnnotatedSchema{Merged: &MergedActivity{Nodes: []NodeActivity{
		{Node: NodeIdentity{Source: "replica1", IsStandby: true}, XminHorizon: replica},
	}}}
	if got := a.PrimaryXminHorizon(); got != replica {
		t.Fatalf("want the standby's horizon as fallback, got %+v", got)
	}
}

// The holder clause is rendered per kind, so the operator can act on it. A
// backend's empty State (no pg_read_all_stats) must not read "backend backend".
func TestXminHolderDescribe(t *testing.T) {
	pid := int64(4242)
	since := time.Date(2026, 12, 5, 22, 0, 0, 0, time.UTC)
	cases := []struct {
		name   string
		holder XminHolder
		want   string
	}{
		{"backend", XminHolder{Kind: "backend", State: "idle in transaction", PID: &pid, User: "app", Application: "sidekiq", Since: &since},
			"idle in transaction backend pid 4242, user app, application sidekiq since 2026-12-05 22:00"},
		{"backend_unprivileged", XminHolder{Kind: "backend", PID: &pid, User: "app"},
			"backend pid 4242, user app"},
		{"prepared", XminHolder{Kind: "prepared", Name: "gid-1", User: "app"},
			`prepared transaction "gid-1" (owner app)`},
		{"slot", XminHolder{Kind: "slot", Name: "repl_slot", State: "inactive"},
			`inactive slot "repl_slot"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.holder.Describe(); got != tc.want {
				t.Errorf("Describe() = %q, want %q", got, tc.want)
			}
		})
	}
}
