// Package summary reduces snapshot deltas to the one-line bodies stored beside
// each capture. It is pure: callers set kind, node, hashes and timestamps.
package summary

import (
	"math"
	"sort"
	"unicode/utf8"

	"github.com/boringsql/dryrun/pkg/diff"
	"github.com/boringsql/dryrun/pkg/snapshot"
)

const (
	PlannerDriftPct = 20.0
	DeadTuplePct    = 0.2
	DeadTupleFloor  = 1000

	TopMovers  = 3
	TopDrift   = 5
	TopObjects = 5
	// CanonicalCut keeps one query shape readable without carrying whole SQL.
	CanonicalCut = 80
)

func Schema(parent, cur *snapshot.SchemaSnapshot) *snapshot.SchemaSummary {
	if parent == nil {
		return &snapshot.SchemaSummary{Initial: true}
	}
	if cur == nil {
		return nil
	}
	// never errors by its own doc
	d, _ := diff.DiffSchema(parent, cur)
	out := &snapshot.SchemaSummary{FromHash: parent.ContentHash}
	seen := map[string]bool{}
	for _, ch := range d.Changes {
		switch ch.Type.Category() {
		case "added":
			out.Added++
		case "removed":
			out.Removed++
		default:
			out.Modified++
		}
		// a dropped table and an added enum can share a qualified name
		name := ch.Object.Kind + "\x00" + ch.Object.Qualified()
		if !seen[name] && len(out.Objects) < TopObjects {
			seen[name] = true
			out.Objects = append(out.Objects, ch.Object.Qualified())
		}
	}
	return out
}

func Planner(prev, cur *snapshot.PlannerStatsSnapshot) *snapshot.PlannerSummary {
	if prev == nil {
		return &snapshot.PlannerSummary{NoBaseline: true}
	}
	if cur == nil {
		return nil
	}
	// never errors by its own doc
	d, _ := diff.DiffPlanner(prev, cur)
	out := &snapshot.PlannerSummary{FromHash: prev.ContentHash}

	groups := diff.MoverGroups(d.Stats, PlannerDriftPct)
	for i, g := range groups {
		if i == TopDrift {
			out.More = len(groups) - TopDrift
			break
		}
		best := g.Rows[0]
		for _, r := range g.Rows[1:] {
			if rankPct(r.Pct) > rankPct(best.Pct) {
				best = r
			}
		}
		out.Drift = append(out.Drift, snapshot.DriftRow{
			Object: g.Ref.Qualified(), Metric: best.Metric, Pct: best.Pct,
		})
	}

	// a pre-GUC payload has no baseline; comparing would report every setting
	if len(prev.GUCs) > 0 {
		before := gucMap(prev.GUCs)
		after := gucMap(cur.GUCs)
		var names []string
		// presence, not value: an empty setting is real
		for name, v := range after {
			if b, ok := before[name]; !ok || b != v {
				names = append(names, name)
			}
		}
		for name := range before {
			if _, ok := after[name]; !ok {
				names = append(names, name)
			}
		}
		sort.Strings(names)
		for i, name := range names {
			if i == TopDrift {
				out.GUCMore = len(names) - TopDrift
				break
			}
			out.GUCs = append(out.GUCs, snapshot.GUCChange{Name: name, From: before[name], To: after[name]})
		}
	}
	return out
}

func Activity(cur *snapshot.ActivityStatsSnapshot) *snapshot.ActivitySummary {
	if cur == nil {
		return nil
	}
	out := &snapshot.ActivitySummary{
		PeersReadOK: cur.ReplicationPeersReadOK,
		SlotsReadOK: cur.ReplicationSlotsReadOK,
		XminRead:    cur.XminHorizon != nil,
	}

	var dead []snapshot.DeadTable
	for _, t := range cur.Tables {
		total := t.Activity.NLiveTup + t.Activity.NDeadTup
		if total < DeadTupleFloor {
			continue
		}
		if ratio := float64(t.Activity.NDeadTup) / float64(total); ratio >= DeadTuplePct {
			dead = append(dead, snapshot.DeadTable{Table: t.Table.String(), Pct: ratio})
		}
	}
	// the JSON body feeds a deduped cache; equal ratios must sort identically
	sort.Slice(dead, func(i, j int) bool {
		if dead[i].Pct != dead[j].Pct {
			return dead[i].Pct > dead[j].Pct
		}
		return dead[i].Table < dead[j].Table
	})
	out.DeadCount = len(dead)
	if len(dead) > TopMovers {
		dead = dead[:TopMovers]
	}
	out.DeadTables = dead

	if out.PeersReadOK != nil && *out.PeersReadOK {
		for _, p := range cur.ReplicationPeers {
			if p.ReplayLagBytes != nil && (out.ReplicaLagBytes == nil || *p.ReplayLagBytes > *out.ReplicaLagBytes) {
				lag := *p.ReplayLagBytes
				out.ReplicaLagBytes = &lag
			}
		}
	}

	var inactive []string
	for _, s := range cur.ReplicationSlots {
		if !s.Active {
			inactive = append(inactive, s.SlotName)
		}
	}
	sort.Strings(inactive)
	out.InactiveCount = len(inactive)
	if len(inactive) > TopMovers {
		inactive = inactive[:TopMovers]
	}
	out.InactiveSlots = inactive

	if cur.XminHorizon != nil {
		for _, h := range cur.XminHorizon.Holders {
			if out.XminAge == nil || h.Age > *out.XminAge {
				age := h.Age
				out.XminAge = &age
			}
		}
	}
	return out
}

func Query(prev, cur *snapshot.QueryStatsSnapshot) *snapshot.QuerySummary {
	if prev == nil {
		return &snapshot.QuerySummary{NoBaseline: true}
	}
	d, err := diff.DiffQueryStats(prev, cur)
	if err != nil {
		return nil
	}
	if d.Incomparable != "" {
		return &snapshot.QuerySummary{Incomparable: d.Incomparable}
	}
	out := &snapshot.QuerySummary{
		FromHash:      prev.ContentHash,
		Window:        d.Window,
		TimeDeltaMs:   d.TimeDelta,
		Reset:         d.StatsReset,
		Truncated:     d.Truncated,
		ServerChanged: d.ServerChanged,
		Caveats:       d.Caveats,
	}
	for _, code := range d.CaveatCodes {
		if code == diff.CaveatCaptureRule {
			out.CaptureRuleChanged = true
			break
		}
	}

	var movers []diff.QueryEntryDelta
	for _, e := range d.Entries {
		switch e.Status {
		case diff.QueryNew:
			out.New++
		case diff.QueryGone:
			out.Gone++
		case diff.QueryGrew:
			out.Grew++
		case diff.QueryShrank:
			out.Shrank++
		case diff.QueryEvicted:
			out.Evicted++
		case diff.QueryTruncated:
			out.TruncatedEntries++
		case diff.QueryReset:
			out.ResetEntries++
			out.Reset = true
		}
		// only subtractable statuses may rank; reset carries lifetime time
		if e.TimeDelta > 0 &&
			(e.Status == diff.QueryNew || e.Status == diff.QueryGrew || e.Status == diff.QueryShrank) {
			movers = append(movers, e)
		}
	}
	sort.Slice(movers, func(i, j int) bool {
		if movers[i].TimeDelta != movers[j].TimeDelta {
			return movers[i].TimeDelta > movers[j].TimeDelta
		}
		return movers[i].Fingerprint < movers[j].Fingerprint
	})
	for i, e := range movers {
		if i == TopMovers {
			break
		}
		out.Top = append(out.Top, snapshot.QueryMover{
			Fingerprint: e.Fingerprint,
			Canonical:   cutRunes(e.Canonical, CanonicalCut),
			TimeDeltaMs: e.TimeDelta,
			Status:      e.Status,
		})
	}
	return out
}

func rankPct(p *float64) float64 {
	if p == nil {
		return math.Inf(1)
	}
	return math.Abs(*p)
}

func gucMap(settings []snapshot.GucSetting) map[string]string {
	out := make(map[string]string, len(settings))
	for _, g := range settings {
		out[g.Name] = g.Setting
	}
	return out
}

func cutRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n])
}
