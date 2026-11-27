package main

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/spf13/cobra"

	"github.com/boringsql/dryrun/internal/buildinfo"
	"github.com/boringsql/dryrun/internal/facts"
	"github.com/boringsql/dryrun/internal/history"
	"github.com/boringsql/dryrun/internal/schema"
)

func snapshotExportCmd(historyDB *string) *cobra.Command {
	var (
		factsDir string
		at       string
		node     string
	)

	cmd := &cobra.Command{
		Use:   "export",
		Short: "Export a statistics capture as a stuntdb facts directory",
		Long: `Export one stored statistics capture as a facts directory that stuntdb up
and regresql read.

  --facts <dir>     destination; it must not exist yet
  --at <ref>        statistics capture: latest, latest~N, or a hash prefix
  --node <label>    query-statistics node for workload.json; required when
                    history holds more than one

The directory contains meta.json, stats.sql and settings.json. schema.sql is
not written: a dryrun snapshot holds no function bodies or sequence definitions.
workload.json is written when a query capture exists; --at selects the
statistics capture, while the workload is the newest query capture for the
chosen node. Attribute statistics are limited to table columns, so masked
values cannot ride in an index row.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			store, err := openHistoryStore(*historyDB)
			if err != nil {
				return err
			}
			defer store.Close()

			ctx := cmd.Context()
			key := resolveSnapshotKey()

			kind, ref, err := store.ResolveToken(ctx, key, at, "planner", "")
			if err != nil {
				return err
			}
			if kind.Tag != history.KindPlanner {
				return fmt.Errorf("--at %q names a %s snapshot; facts export needs a statistics capture", at, kind)
			}
			planner, err := store.GetPlannerAt(ctx, key, ref)
			if err != nil {
				return err
			}

			workload, err := exportWorkload(ctx, store, key, node)
			if err != nil {
				return err
			}

			summary, err := facts.Write(factsDir, facts.Input{
				Planner:  planner,
				Workload: workload,
				Producer: "dryrun " + buildinfo.Get(),
			})
			if err != nil {
				return err
			}
			printExportSummary(factsDir, summary)
			return nil
		},
	}
	cmd.Flags().StringVar(&factsDir, "facts", "", "destination facts directory (required)")
	cmd.Flags().StringVar(&at, "at", "latest", "statistics capture: latest, latest~N, or a hash prefix")
	cmd.Flags().StringVar(&node, "node", "", "query-statistics node for workload.json")
	_ = cmd.MarkFlagRequired("facts")
	return cmd
}

// exportWorkload prefers the named node and otherwise accepts the only node in
// history. Two nodes mean two different workloads, and choosing one silently
// would misattribute the shares.
func exportWorkload(ctx context.Context, store *history.Store, key history.SnapshotKey, node string) (*schema.QueryStatsSnapshot, error) {
	list, err := store.LatestQueryStats(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return nil, nil
	}
	if node != "" {
		for i := range list {
			if list[i].Node.Source == node {
				return &list[i], nil
			}
		}
		return nil, fmt.Errorf("history has no query statistics for node %q; it has %s", node, nodeList(list))
	}
	if len(list) > 1 {
		return nil, fmt.Errorf("query statistics exist for %d nodes (%s); pass --node", len(list), nodeList(list))
	}
	return &list[0], nil
}

func nodeList(list []schema.QueryStatsSnapshot) string {
	labels := make([]string, len(list))
	for i := range list {
		labels[i] = list[i].Node.Source
	}
	sort.Strings(labels)
	return strings.Join(labels, ", ")
}

func printExportSummary(dir string, s *facts.Summary) {
	fmt.Printf("wrote %s   postgres %s   %s   masked %s\n",
		dir, s.Server, s.Captured.Format("2006-01-02"), s.Masked)
	fmt.Printf("  relations %d   columns %d   settings %d", s.Relations, s.Columns, s.Settings)
	if s.Shapes > 0 {
		fmt.Printf("   shapes %d", s.Shapes)
		if s.Node != "" {
			fmt.Printf(" (%s)", s.Node)
		}
	}
	fmt.Println()
	for _, note := range s.Omitted {
		fmt.Printf("  omitted  %s\n", note)
	}
}
