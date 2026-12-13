package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
)

func setupCmd() *cobra.Command {
	var agentsFlag string

	cmd := &cobra.Command{
		Use:   "setup",
		Short: "Wire this repo's AI agents (Claude Code, Cursor, OpenCode, …) to the dryrun MCP server",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			cwd, err := os.Getwd()
			if err != nil {
				return err
			}
			return configureAgents(cwd, cmd.Flags().Changed("agents"), agentsFlag)
		},
	}
	cmd.Flags().StringVar(&agentsFlag, "agents", "",
		fmt.Sprintf("agents to configure: comma list (%s), 'all', or '' to skip; omit the flag for interactive detection",
			knownAgentNames(agentRegistry())))
	return cmd
}

func knownAgentNames(reg []agentDef) string {
	names := make([]string, len(reg))
	for i, a := range reg {
		names[i] = a.name
	}
	return strings.Join(names, ", ")
}

func configureAgents(cwd string, flagChanged bool, raw string) error {
	home, _ := os.UserHomeDir()
	reg := agentRegistry()
	raw = strings.TrimSpace(raw)

	var selected []agentDef
	switch {
	case flagChanged && (raw == "" || raw == "none"):
		return nil
	case !flagChanged:
		detected := detectAgents(reg, cwd, home)
		if len(detected) == 0 {
			fmt.Fprintln(os.Stderr, "No agents detected in this repo. Pass --agents=claude,cursor,… to configure explicitly.")
			return nil
		}
		if !isTTY() {
			fmt.Fprintf(os.Stderr,
				"Detected agents: %s. Pass --agents=all (or a comma list) to write MCP config (skipped: not a TTY).\n",
				agentLabels(detected))
			return nil
		}
		selected = promptSelect(cwd, detected)
	case raw == "all" || raw == "auto":
		selected = detectAgents(reg, cwd, home)
		if len(selected) == 0 {
			fmt.Fprintln(os.Stderr, "No agents detected in this repo; nothing to configure.")
			return nil
		}
	default:
		var unknown []string
		selected, unknown = resolveNamed(reg, raw)
		known := knownAgentNames(reg)
		for _, u := range unknown {
			fmt.Fprintf(os.Stderr, "Unknown agent %q (known: %s)\n", u, known)
		}
	}

	if len(selected) == 0 {
		return nil
	}
	return writeAgentConfigs(cwd, selected)
}
