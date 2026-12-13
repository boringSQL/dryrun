package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"github.com/tailscale/hujson"
)

const (
	openCodeSchema = "https://opencode.ai/config.json"
	openCodeIndent = "  "
)

var openCodeConfigCandidates = []string{
	"opencode.jsonc",
	"opencode.json",
	".opencode/opencode.jsonc",
	".opencode/opencode.json",
}

// openCodeConfigPath returns the config opencode itself would load, and whether
// the repo shows any opencode marker at all.
func openCodeConfigPath(cwd string) (path string, found bool) {
	for _, rel := range openCodeConfigCandidates {
		if pathExists(filepath.Join(cwd, filepath.FromSlash(rel))) {
			return rel, true
		}
	}
	if pathExists(filepath.Join(cwd, ".opencode")) {
		return ".opencode/opencode.jsonc", true
	}
	return openCodeConfigCandidates[0], false
}

// resolveOpenCodePath mirrors opencode's precedence: root opencode.jsonc outranks
// opencode.json, and a bare .opencode/ dir keeps its config inside.
func resolveOpenCodePath(cwd string) string {
	path, _ := openCodeConfigPath(cwd)
	return path
}

func detectsOpenCode(cwd string) bool {
	_, found := openCodeConfigPath(cwd)
	return found
}

type openCodeEntry struct {
	Type     string   `json:"type"`
	Command  []string `json:"command"`
	Protocol string   `json:"protocol"`
}

var openCodeEntryValue = openCodeEntry{
	Type:     "local",
	Command:  []string{"npx", "-y", npmPackage, "mcp-serve"},
	Protocol: "legacy",
}

// sameOpenCodeEntry compares an existing entry against the one we write. Decoding
// our own entry first makes the check independent of key order and of the
// enabled/disabled field the deprecated flat `mcp.<name>` shape used.
func sameOpenCodeEntry(v *hujson.Value) bool {
	raw, err := json.Marshal(openCodeEntryValue)
	if err != nil {
		return false
	}
	var want, got any
	if err := json.Unmarshal(raw, &want); err != nil {
		return false
	}
	if err := json.Unmarshal(v.Pack(), &got); err != nil {
		return false
	}
	return reflect.DeepEqual(want, got)
}

func isObject(v *hujson.Value) bool {
	return v != nil && v.Value.Kind() == '{'
}

// mergeOpenCodeConfig adds the dryrun server to opencode's JSONC config while
// preserving comments, trailing commas, and sibling servers. A dryrun entry that
// differs from ours is left alone rather than overwritten.
func mergeOpenCodeConfig(absPath string) (writeStatus, error) {
	existing, err := os.ReadFile(absPath)
	if err != nil && !os.IsNotExist(err) {
		return 0, err
	}

	// A missing file starts as just $schema and takes the same merge path, so
	// fresh and existing files cannot drift apart.
	fresh := len(bytes.TrimSpace(existing)) == 0
	if fresh {
		existing = []byte(`{"$schema":"` + openCodeSchema + `"}`)
	}

	ast, err := hujson.Parse(existing)
	if err != nil {
		return 0, fmt.Errorf("%s: not valid JSONC, refusing to edit: %w", absPath, err)
	}
	if !isObject(&ast) {
		return 0, fmt.Errorf("%s: top-level value must be a JSON object", absPath)
	}

	mcp := ast.Find("/mcp")
	if mcp != nil && !isObject(mcp) {
		return 0, fmt.Errorf("%s: \"mcp\" must be a JSON object", absPath)
	}
	servers := ast.Find("/mcp/servers")
	if servers != nil && !isObject(servers) {
		return 0, fmt.Errorf("%s: \"mcp.servers\" must be a JSON object", absPath)
	}
	if cur := ast.Find("/mcp/servers/" + mcpServerName); cur != nil {
		if sameOpenCodeEntry(cur) {
			return statusUnchanged, nil
		}
		return statusKept, nil
	}

	// Add the deepest missing level, wrapping the entry as needed.
	ptr := "/mcp/servers/" + mcpServerName
	payload := any(openCodeEntryValue)
	if servers == nil {
		ptr = "/mcp/servers"
		payload = map[string]any{mcpServerName: payload}
	}
	if mcp == nil {
		ptr = "/mcp"
		payload = map[string]any{"servers": payload}
	}

	value, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	patch := fmt.Sprintf(`[{"op":"add","path":%q,"value":%s}]`, ptr, value)
	if err := ast.Patch([]byte(patch)); err != nil {
		return 0, fmt.Errorf("%s: failed to patch JSONC: %w", absPath, err)
	}

	// Files already laid out one member per line keep their own indentation; a
	// compact or fresh file is laid out in full so the block never lands mid-line.
	if indent, laidOut := openCodeLayout(&ast); laidOut && !fresh {
		formatInserted(&ast, ptr, indent)
	} else {
		formatValue(&ast, 0, openCodeIndent)
	}

	out := ast.Pack()
	if !bytes.HasSuffix(out, []byte("\n")) {
		out = append(out, '\n')
	}
	if err := os.MkdirAll(filepath.Dir(absPath), 0o755); err != nil {
		return 0, err
	}
	if err := os.WriteFile(absPath, out, 0o644); err != nil {
		return 0, err
	}
	return statusWritten, nil
}

// openCodeLayout reports the file's indent unit and whether it already breaks
// members across lines, so an inserted block matches a 2- or 4-space config and
// a compact file gets laid out instead of being edited mid-line.
func openCodeLayout(ast *hujson.Value) (string, bool) {
	obj, ok := ast.Value.(*hujson.Object)
	if !ok || len(obj.Members) == 0 {
		return openCodeIndent, false
	}
	extra := string(obj.Members[0].Name.BeforeExtra)
	idx := strings.LastIndexByte(extra, '\n')
	if idx < 0 {
		return openCodeIndent, false
	}
	if ws := extra[idx+1:]; strings.Trim(ws, " \t") == "" {
		return ws, true
	}
	return openCodeIndent, false
}

// formatInserted re-indents a value hujson just added at ptr. hujson patches in
// compact JSON and appends new members, so the added member is the parent's last.
func formatInserted(ast *hujson.Value, ptr, indent string) {
	v := ast.Find(ptr)
	if v == nil {
		return
	}
	depth := strings.Count(ptr, "/")
	v.BeforeExtra = hujson.Extra(" ")
	if i := strings.LastIndexByte(ptr, '/'); i > 0 {
		if parent := ast.Find(ptr[:i]); parent != nil {
			if obj, ok := parent.Value.(*hujson.Object); ok && len(obj.Members) > 0 {
				last := &obj.Members[len(obj.Members)-1]
				last.Name.BeforeExtra = hujson.Extra(onOwnLine(string(last.Name.BeforeExtra), strings.Repeat(indent, depth)))
				// An empty container has no trailing layout to reuse.
				if !bytes.Contains(obj.AfterExtra, []byte("\n")) {
					obj.AfterExtra = hujson.Extra("\n" + strings.Repeat(indent, depth-1))
				}
			}
		}
	}
	formatValue(v, depth, indent)
}

// onOwnLine puts extra on its own line at indent, keeping any comment hujson moved
// onto the inserted member from the parent's trailing whitespace.
func onOwnLine(extra, indent string) string {
	if i := strings.LastIndexByte(extra, '\n'); i >= 0 && strings.Trim(extra[i+1:], " \t") == "" {
		extra = extra[:i+1]
	} else if extra != "" && !strings.HasSuffix(extra, "\n") {
		extra += "\n"
	}
	if extra == "" {
		extra = "\n"
	}
	return extra + indent
}

// formatValue lays out nested objects one member per line; arrays stay inline.
func formatValue(v *hujson.Value, depth int, indent string) {
	switch t := v.Value.(type) {
	case *hujson.Object:
		if len(t.Members) == 0 {
			return
		}
		for i := range t.Members {
			m := &t.Members[i]
			m.Name.BeforeExtra = hujson.Extra(onOwnLine(string(m.Name.BeforeExtra), strings.Repeat(indent, depth+1)))
			m.Value.BeforeExtra = hujson.Extra(" ")
			formatValue(&m.Value, depth+1, indent)
		}
		t.AfterExtra = hujson.Extra("\n" + strings.Repeat(indent, depth))
	case *hujson.Array:
		for i := range t.Elements {
			if i > 0 {
				t.Elements[i].BeforeExtra = hujson.Extra(" ")
			}
			formatValue(&t.Elements[i], depth, indent)
		}
	}
}
