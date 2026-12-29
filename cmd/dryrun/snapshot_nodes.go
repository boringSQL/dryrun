package main

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/internal/snaplog"
)

const nodeNoCapture = "-"

func snapshotNodesCmd(historyDB *string) *cobra.Command {
	var jsonOutput, pretty bool

	cmd := &cobra.Command{
		Use:   "nodes",
		Short: "List nodes seen in local history",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			store, err := openHistoryStore(*historyDB)
			if err != nil {
				return err
			}
			defer store.Close()

			if store.Compat() == history.CompatNewer {
				return fmt.Errorf("%s was written by a newer dryrun; upgrade dryrun", historyPathLabel(*historyDB))
			}

			key := resolveSnapshotKey()
			nodes, err := store.ListNodes(cmd.Context(), key)
			if err != nil {
				return err
			}

			if jsonOutput {
				fmt.Println(string(marshalJSON(nodes, pretty)))
				return nil
			}
			if len(nodes) == 0 {
				fmt.Printf("No nodes in history for %s/%s.\n", key.ProjectID, key.DatabaseID)
				fmt.Println("Capture one with `dryrun snapshot capture --from <url> --label <name> --streams activity`.")
				return nil
			}
			printNodeTable(nodes)
			fmt.Fprintf(os.Stderr, "\nROWS is activity/query; schema and planner rows are not node-scoped.\n")
			fmt.Fprintf(os.Stderr, "MEMBERS is distinct servers seen in the last %d captures (\"1?\" is one sighting, too few to tell).\n", history.NodeFingerprintWindow)
			printNodeWarnings(nodes)
			return nil
		},
	}
	cmd.Flags().BoolVar(&jsonOutput, "json", false, "output as JSON")
	cmd.Flags().BoolVar(&pretty, "pretty", false, "pretty-print JSON")
	return cmd
}

func printNodeTable(nodes []history.NodeSummary) {
	labelW := len("NODE")
	for _, n := range nodes {
		if len(n.Label) > labelW {
			labelW = len(n.Label)
		}
	}

	fmt.Printf("%-*s  %-8s  %-8s  %-16s  %-10s  %-19s  %s\n",
		labelW, "NODE", "ROLE", "PG", "STREAMS", "MEMBERS", "LAST CAPTURE", "ROWS")
	for _, n := range nodes {
		role := n.Role
		if role == history.NodeRoleUnknown {
			role = "unknown"
		}
		pg := shortPgVersion(n.PgVersion)
		if pg == "" {
			pg = nodeNoCapture
		}
		last := nodeNoCapture
		if !n.LastCapture.IsZero() {
			last = n.LastCapture.Format("2006-01-02 15:04:05")
		}
		fmt.Printf("%-*s  %-8s  %-8s  %-16s  %-10s  %-19s  %d/%d\n",
			labelW, n.Label, role, pg,
			strings.Join(n.Streams, ","), membersCell(n),
			last, n.ActivityRows, n.QueryRows)
	}
}

// No evidence must never read as "one machine". A single fingerprinted row
// cannot show rotation either -- rotation needs two rows to compare -- so it
// is reported as provisional rather than as a count.
func membersCell(n history.NodeSummary) string {
	switch {
	case n.Fingerprinted == 0:
		return "unknown"
	case n.Oscillating:
		return fmt.Sprintf("%d (osc.)", n.Members)
	case n.Fingerprinted == 1:
		return "1?"
	}
	return fmt.Sprintf("%d", n.Members)
}

func printNodeWarnings(nodes []history.NodeSummary) {
	warnings := snaplog.NodeWarnings(nodes, time.Now())
	if len(warnings) == 0 {
		return
	}
	fmt.Fprintln(os.Stderr)
	for _, w := range warnings {
		fmt.Fprintf(os.Stderr, "warning: %s\n", w)
	}
}

// "PostgreSQL 17.0 on x86_64..." -> "17.0"
func shortPgVersion(v string) string {
	f := strings.Fields(strings.TrimPrefix(v, "PostgreSQL "))
	if len(f) == 0 {
		return ""
	}
	return f[0]
}
