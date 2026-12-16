package snapshot

import "time"

const SummaryVersion = 2

type (
	StreamSummary struct {
		Kind         string    `json:"kind"` // schema|planner|activity|query
		Node         string    `json:"node,omitempty"`
		SchemaRef    string    `json:"schema_ref_hash"`
		ContentHash  string    `json:"content_hash"`
		TakenAt      time.Time `json:"taken_at"`
		SourceAt     time.Time `json:"source_at"`
		Version      int       `json:"summary_version"`
		ComputedAt   time.Time `json:"computed_at"`
		PrevHash     string    `json:"prev_hash,omitempty"`     // chain predecessor when computed; empty for activity
		BaselineHash string    `json:"baseline_hash,omitempty"` // query baseline used

		Schema   *SchemaSummary   `json:"schema,omitempty"`
		Planner  *PlannerSummary  `json:"planner,omitempty"`
		Activity *ActivitySummary `json:"activity,omitempty"`
		Query    *QuerySummary    `json:"query,omitempty"`
	}

	SchemaSummary struct {
		Initial  bool     `json:"initial,omitempty"`
		FromHash string   `json:"from_hash,omitempty"`
		Added    int      `json:"added"`
		Removed  int      `json:"removed"`
		Modified int      `json:"modified"`
		Objects  []string `json:"objects,omitempty"`
	}

	PlannerSummary struct {
		NoBaseline bool        `json:"no_baseline,omitempty"`
		FromHash   string      `json:"from_hash,omitempty"`
		Drift      []DriftRow  `json:"drift,omitempty"`
		More       int         `json:"more,omitempty"`
		GUCs       []GUCChange `json:"gucs,omitempty"`
		GUCMore    int         `json:"guc_more,omitempty"`
	}

	DriftRow struct {
		Object string   `json:"object"`
		Metric string   `json:"metric"`
		Pct    *float64 `json:"pct,omitempty"`
	}

	GUCChange struct {
		Name string `json:"name"`
		From string `json:"from"`
		To   string `json:"to"`
	}

	ActivitySummary struct {
		DeadTables      []DeadTable `json:"dead_tables,omitempty"`
		DeadCount       int         `json:"dead_count"`
		ReplicaLagBytes *int64      `json:"replica_lag_bytes,omitempty"`
		InactiveSlots   []string    `json:"inactive_slots,omitempty"`
		InactiveCount   int         `json:"inactive_count"`
		XminAge         *int64      `json:"xmin_age,omitempty"`

		PeersReadOK *bool `json:"peers_read_ok,omitempty"`
		SlotsReadOK *bool `json:"slots_read_ok,omitempty"`
		XminRead    bool  `json:"xmin_read"`
	}

	DeadTable struct {
		Table string  `json:"table"`
		Pct   float64 `json:"pct"`
	}

	QuerySummary struct {
		NoBaseline         bool          `json:"no_baseline,omitempty"`
		FromHash           string        `json:"from_hash,omitempty"`
		Window             time.Duration `json:"window"`
		New                int           `json:"new"`
		Gone               int           `json:"gone"`
		Grew               int           `json:"grew"`
		Shrank             int           `json:"shrank"`
		Evicted            int           `json:"evicted,omitempty"`
		TruncatedEntries   int           `json:"truncated_entries,omitempty"`
		ResetEntries       int           `json:"reset_entries,omitempty"`
		TimeDeltaMs        float64       `json:"time_delta_ms"`
		Top                []QueryMover  `json:"top,omitempty"`
		Reset              bool          `json:"reset,omitempty"`
		Truncated          bool          `json:"truncated,omitempty"`
		Incomparable       string        `json:"incomparable,omitempty"`
		ServerChanged      string        `json:"server_changed,omitempty"`
		CaptureRuleChanged bool          `json:"capture_rule_changed,omitempty"`
		Caveats            []string      `json:"caveats,omitempty"`
		OwnBaseline        bool          `json:"own_baseline,omitempty"`
	}

	QueryMover struct {
		Fingerprint string  `json:"fingerprint"`
		Canonical   string  `json:"canonical"`
		TimeDeltaMs float64 `json:"time_delta_ms"`
		Status      string  `json:"status"`
	}
)
