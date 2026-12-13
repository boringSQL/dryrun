package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/mattn/go-isatty"
)

const (
	mcpServerName = "dryrun"
	npmPackage    = "@boringsql/dryrun"

	directiveStart = "<!-- dryrun:start -->"
	directiveEnd   = "<!-- dryrun:end -->"
)

func directiveBody() string {
	return strings.Join([]string{
		directiveStart,
		"## Database schema",
		"",
		"This repo uses Postgres; the schema is captured in `.dryrun/`. Do not guess",
		"columns, indexes, or types — call the `dryrun` MCP server to inspect the",
		"schema, validate queries, and check migrations before writing SQL.",
		directiveEnd,
	}, "\n")
}

func mcpServerEntry() map[string]any {
	return map[string]any{
		"command": "npx",
		"args":    []any{"-y", npmPackage, "mcp-serve"},
	}
}

type writeStatus int

const (
	statusWritten writeStatus = iota
	statusUnchanged
	statusKept
)

type agentDef struct {
	name       string
	label      string
	configPath func(cwd string) string
	verify     string
	detect     func(cwd, home string) bool
	write      func(absPath string) (writeStatus, error)
	snippet    func(w io.Writer)
}

func fixedPath(p string) func(cwd string) string {
	return func(string) string { return p }
}

func pathExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

func agentRegistry() []agentDef {
	return []agentDef{
		{
			name: "claude", label: "Claude Code", configPath: fixedPath(".mcp.json"),
			detect: func(cwd, home string) bool {
				return pathExists(filepath.Join(cwd, ".claude")) ||
					pathExists(filepath.Join(cwd, ".mcp.json"))
			},
			write: mcpJSONWriter("mcpServers"),
		},
		{
			name: "cursor", label: "Cursor", configPath: fixedPath(".cursor/mcp.json"),
			detect: func(cwd, home string) bool { return pathExists(filepath.Join(cwd, ".cursor")) },
			write:  mcpJSONWriter("mcpServers"),
		},
		{
			name: "opencode", label: "OpenCode", configPath: resolveOpenCodePath,
			verify: "opencode mcp list   # expect ✓ dryrun connected",
			detect: func(cwd, home string) bool { return detectsOpenCode(cwd) },
			write:  mergeOpenCodeConfig,
		},
		{
			name: "codex", label: "Codex", configPath: fixedPath("~/.codex/config.toml"),
			detect: func(cwd, home string) bool {
				return home != "" && pathExists(filepath.Join(home, ".codex"))
			},
			snippet: func(w io.Writer) {
				fmt.Fprintln(w, "  [mcp_servers.dryrun]")
				fmt.Fprintln(w, "  command = \"npx\"")
				fmt.Fprintf(w, "  args = [\"-y\", %q, \"mcp-serve\"]\n", npmPackage)
			},
		},
		{
			name: "zed", label: "Zed", configPath: fixedPath(".zed/settings.json"),
			detect: func(cwd, home string) bool { return pathExists(filepath.Join(cwd, ".zed")) },
			snippet: func(w io.Writer) {
				fmt.Fprintln(w, "  {")
				fmt.Fprintln(w, "    \"context_servers\": {")
				fmt.Fprintf(w, "      \"dryrun\": { \"command\": \"npx\", \"args\": [\"-y\", %q, \"mcp-serve\"] }\n", npmPackage)
				fmt.Fprintln(w, "    }")
				fmt.Fprintln(w, "  }")
			},
		},
	}
}

func detectAgents(reg []agentDef, cwd, home string) []agentDef {
	var out []agentDef
	for _, a := range reg {
		if a.detect(cwd, home) {
			out = append(out, a)
		}
	}
	return out
}

func resolveNamed(reg []agentDef, raw string) (selected []agentDef, unknown []string) {
	byName := map[string]agentDef{}
	for _, a := range reg {
		byName[a.name] = a
	}
	for _, tok := range strings.Split(raw, ",") {
		tok = strings.ToLower(strings.TrimSpace(tok))
		if tok == "" {
			continue
		}
		if a, ok := byName[tok]; ok {
			selected = append(selected, a)
		} else {
			unknown = append(unknown, tok)
		}
	}
	return selected, unknown
}

func agentLabels(as []agentDef) string {
	labels := make([]string, len(as))
	for i, a := range as {
		labels[i] = a.label
	}
	return strings.Join(labels, ", ")
}

func promptSelect(cwd string, detected []agentDef) []agentDef {
	fmt.Fprintln(os.Stderr, "Detected agents in this repo:")
	for i, a := range detected {
		dest := a.configPath(cwd)
		if a.write == nil {
			dest += " (snippet only)"
		}
		fmt.Fprintf(os.Stderr, "  %d. %-12s → %s\n", i+1, a.label, dest)
	}
	fmt.Fprint(os.Stderr, "Write MCP config for all? [Y/n] or comma-numbers to choose: ")

	line, _ := bufio.NewReader(os.Stdin).ReadString('\n')
	line = strings.TrimSpace(line)
	switch strings.ToLower(line) {
	case "", "y", "yes":
		return detected
	case "n", "no":
		return nil
	}

	var chosen []agentDef
	for _, tok := range strings.Split(line, ",") {
		tok = strings.TrimSpace(tok)
		var idx int
		if _, err := fmt.Sscanf(tok, "%d", &idx); err == nil && idx >= 1 && idx <= len(detected) {
			chosen = append(chosen, detected[idx-1])
		}
	}
	return chosen
}

func isTTY() bool { return isatty.IsTerminal(os.Stdin.Fd()) }

func writeAgentConfigs(cwd string, selected []agentDef) error {
	var (
		wrote     []string
		unchanged []string
		kept      []string
		snippets  []agentDef
		verify    string
	)
	for _, a := range selected {
		if a.write == nil {
			snippets = append(snippets, a)
			continue
		}
		rel := a.configPath(cwd)
		abs := filepath.Join(cwd, filepath.FromSlash(rel))
		st, err := a.write(abs)
		if err != nil {
			return err
		}
		switch st {
		case statusWritten:
			wrote = append(wrote, rel)
		case statusUnchanged:
			unchanged = append(unchanged, rel)
		case statusKept:
			kept = append(kept, rel)
		}
		if a.verify != "" && st != statusKept {
			verify = a.verify
		}
	}

	directives, err := writeDirective(cwd)
	if err != nil {
		return err
	}

	if len(wrote) > 0 {
		fmt.Fprintf(os.Stderr, "Wrote MCP config: %s\n", strings.Join(wrote, ", "))
	}
	if len(unchanged) > 0 {
		fmt.Fprintf(os.Stderr, "Already configured: %s\n", strings.Join(unchanged, ", "))
	}
	if len(kept) > 0 {
		fmt.Fprintf(os.Stderr, "Kept existing dryrun entry: %s\n", strings.Join(kept, ", "))
	}
	if len(directives) > 0 {
		fmt.Fprintf(os.Stderr, "Updated agent directive: %s\n", strings.Join(directives, ", "))
	}
	if verify != "" {
		fmt.Fprintf(os.Stderr, "Verify with: %s\n", verify)
	}
	for _, a := range snippets {
		printSnippet(os.Stderr, a.configPath(cwd), a)
	}
	printCommitGuidance(wrote, directives)
	return nil
}

func mcpJSONWriter(key string) func(absPath string) (writeStatus, error) {
	entries := map[string]any{mcpServerName: mcpServerEntry()}
	return func(absPath string) (writeStatus, error) {
		return mergeMCPJSON(absPath, key, entries)
	}
}

func mergeMCPJSON(absPath, key string, entries map[string]any) (writeStatus, error) {
	existing, err := os.ReadFile(absPath)
	if err != nil && !os.IsNotExist(err) {
		return 0, err
	}

	root := map[string]any{}
	if len(strings.TrimSpace(string(existing))) > 0 {
		if err := json.Unmarshal(existing, &root); err != nil {
			return 0, fmt.Errorf("%s: existing file is not valid JSON, refusing to overwrite: %w", absPath, err)
		}
	}

	servers, _ := root[key].(map[string]any)
	if servers == nil {
		servers = map[string]any{}
	}
	for name, entry := range entries {
		servers[name] = entry
	}
	root[key] = servers

	out, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return 0, err
	}
	out = append(out, '\n')

	if string(out) == string(existing) {
		return statusUnchanged, nil
	}
	if err := os.MkdirAll(filepath.Dir(absPath), 0o755); err != nil {
		return 0, err
	}
	if err := os.WriteFile(absPath, out, 0o644); err != nil {
		return 0, err
	}
	return statusWritten, nil
}

func writeDirective(cwd string) ([]string, error) {
	var written []string

	agents := filepath.Join(cwd, "AGENTS.md")
	changed, err := upsertDirective(agents)
	if err != nil {
		return written, err
	}
	if changed {
		written = append(written, "AGENTS.md")
	}

	claude := filepath.Join(cwd, "CLAUDE.md")
	if pathExists(claude) {
		changed, err := upsertDirective(claude)
		if err != nil {
			return written, err
		}
		if changed {
			written = append(written, "CLAUDE.md")
		}
	}
	return written, nil
}

func upsertDirective(path string) (bool, error) {
	existing := ""
	if b, err := os.ReadFile(path); err == nil {
		existing = string(b)
	} else if !os.IsNotExist(err) {
		return false, err
	}

	var next string
	start := strings.Index(existing, directiveStart)
	end := strings.Index(existing, directiveEnd)
	if start >= 0 && end > start {
		next = existing[:start] + directiveBody() + existing[end+len(directiveEnd):]
	} else if existing == "" {
		next = directiveBody() + "\n"
	} else {
		sep := "\n\n"
		if strings.HasSuffix(existing, "\n\n") {
			sep = ""
		} else if strings.HasSuffix(existing, "\n") {
			sep = "\n"
		}
		next = existing + sep + directiveBody() + "\n"
	}

	if next == existing {
		return false, nil
	}
	return true, os.WriteFile(path, []byte(next), 0o644)
}

func printSnippet(w io.Writer, path string, a agentDef) {
	if a.snippet == nil {
		return
	}
	fmt.Fprintf(w, "\n%s uses %s — add this entry yourself:\n", a.label, path)
	a.snippet(w)
}

func printCommitGuidance(wrote, directives []string) {
	if len(wrote) == 0 && len(directives) == 0 {
		return
	}
	files := append([]string{"dryrun.toml"}, wrote...)
	files = append(files, directives...)
	fmt.Fprintf(os.Stderr, "\nCommit so teammates' agents pick this up automatically:\n  git add %s\n",
		strings.Join(files, " "))
	fmt.Fprintln(os.Stderr, "Share the schema (.dryrun/) per your team's workflow: commit it, or use `dryrun snapshot push`/`pull`.")
}
