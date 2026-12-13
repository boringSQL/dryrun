package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tailscale/hujson"
)

// mergeOpenCodeConfig handles fresh creation, JSONC merge preserving comments and
// trailing commas, idempotent no-op, custom entry preservation, and error guards.
func TestMergeOpenCodeConfig(t *testing.T) {
	tests := []struct {
		name         string
		target       string
		seed         string
		wantStatus   writeStatus
		wantErr      bool
		wantFirstKey string
		wantContains []string
		wantAbsent   []string
		wantExact    bool
	}{
		{
			name:         "fresh file",
			target:       "opencode.jsonc",
			wantStatus:   statusWritten,
			wantFirstKey: `"$schema"`,
			wantContains: []string{`"https://opencode.ai/config.json"`, `"servers"`},
		},
		{
			name:         "empty file",
			target:       "opencode.jsonc",
			seed:         "\n",
			wantStatus:   statusWritten,
			wantFirstKey: `"$schema"`,
		},
		{
			name:         "empty object is laid out around the new block",
			target:       "opencode.jsonc",
			seed:         "{}\n",
			wantStatus:   statusWritten,
			wantContains: []string{"\n  \"mcp\": {"},
		},
		{
			name:   "existing config with comments trailing commas and sibling server",
			target: "opencode.jsonc",
			seed: `{
  "$schema": "https://opencode.ai/config.json",
  // keep user model
  "model": "anthropic/claude-sonnet",
  "mcp": {
    "servers": {
      "other": { "type": "local", "command": ["foo"] }, // sibling comment
    },
  },
}
`,
			wantStatus:   statusWritten,
			wantFirstKey: `"$schema"`,
			wantContains: []string{
				"// keep user model",
				`"model": "anthropic/claude-sonnet"`,
				"// sibling comment",
				`"other"`,
				"\n      \"dryrun\": {",
			},
		},
		{
			name:   "existing mcp without servers",
			target: "opencode.jsonc",
			seed: `{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "timeout": { "startup": 5000 }
  }
}
`,
			wantStatus:   statusWritten,
			wantFirstKey: `"$schema"`,
			wantContains: []string{`"startup": 5000`},
		},
		{
			name:         "single line config is expanded without losing keys",
			target:       "opencode.jsonc",
			seed:         `{"model":"gpt-5","mcp":{"servers":{}}}`,
			wantStatus:   statusWritten,
			wantContains: []string{`"model": "gpt-5"`},
		},
		{
			name:   "four space indent is preserved for the inserted block",
			target: "opencode.jsonc",
			seed: `{
    "model": "gpt-5",
    "mcp": {
        "servers": {}
    }
}
`,
			wantStatus:   statusWritten,
			wantContains: []string{"\n            \"dryrun\": {"},
		},
		{
			name:   "already matching entry is unchanged no-op",
			target: "opencode.jsonc",
			seed: `{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "servers": {
      "dryrun": {
        "type": "local",
        "command": ["npx", "-y", "@boringsql/dryrun", "mcp-serve"],
        "protocol": "legacy"
      }
    }
  }
}
`,
			wantStatus: statusUnchanged,
			wantExact:  true,
		},
		{
			name:   "same entry in a different key order is still unchanged",
			target: "opencode.jsonc",
			seed: `{
  "mcp": {
    "servers": {
      "dryrun": {
        "command": ["npx", "-y", "@boringsql/dryrun", "mcp-serve"],
        "protocol": "legacy",
        "type": "local"
      }
    }
  }
}
`,
			wantStatus: statusUnchanged,
			wantExact:  true,
		},
		{
			name:   "existing custom dryrun entry is kept untouched",
			target: "opencode.jsonc",
			seed: `{
  "mcp": {
    "servers": {
      "dryrun": {
        "type": "local",
        "command": ["/usr/local/bin/dryrun", "mcp-serve"],
        "disabled": true
      }
    }
  }
}
`,
			wantStatus: statusKept,
			wantExact:  true,
		},
		{
			name:      "invalid JSON is refused without clobbering",
			target:    "opencode.jsonc",
			seed:      `{ not valid jsonc`,
			wantErr:   true,
			wantExact: true,
		},
		{
			name:   "mcp.servers null is refused without clobbering",
			target: "opencode.jsonc",
			seed: `{
  "mcp": {
    "servers": null
  }
}
`,
			wantErr:   true,
			wantExact: true,
		},
		{
			name:      "non-object top level is refused without clobbering",
			target:    "opencode.jsonc",
			seed:      "[]\n",
			wantErr:   true,
			wantExact: true,
		},
		{
			name:   "existing opencode.json is merged in place",
			target: "opencode.json",
			seed: `{
  "model": "gpt-5"
}
`,
			wantStatus:   statusWritten,
			wantContains: []string{`"model": "gpt-5"`},
			wantAbsent:   []string{`"enabled"`},
		},
		{
			name:         "nested .opencode config is merged in place",
			target:       ".opencode/opencode.jsonc",
			seed:         "{\n  \"model\": \"gpt-5\"\n}\n",
			wantStatus:   statusWritten,
			wantContains: []string{`"model": "gpt-5"`},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, tc.target)
			if tc.seed != "" {
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(tc.seed), 0o644); err != nil {
					t.Fatal(err)
				}
			}

			gotStatus, err := mergeOpenCodeConfig(path)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr=%v", err, tc.wantErr)
			}
			if tc.wantErr {
				if tc.wantExact {
					after, _ := os.ReadFile(path)
					if string(after) != tc.seed {
						t.Fatalf("file modified on error:\ngot:\n%s\nwant:\n%s", after, tc.seed)
					}
				}
				return
			}
			if gotStatus != tc.wantStatus {
				t.Fatalf("status = %v, want %v", gotStatus, tc.wantStatus)
			}

			gotBytes, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read written file: %v", err)
			}
			gotText := string(gotBytes)

			if tc.wantExact && gotText != tc.seed {
				t.Fatalf("file changed unexpectedly:\ngot:\n%s\nwant:\n%s", gotText, tc.seed)
			}
			for _, sub := range tc.wantContains {
				if !strings.Contains(gotText, sub) {
					t.Errorf("missing %q in:\n%s", sub, gotText)
				}
			}
			for _, sub := range tc.wantAbsent {
				if strings.Contains(gotText, sub) {
					t.Errorf("unexpected %q in:\n%s", sub, gotText)
				}
			}
			if tc.wantFirstKey != "" {
				ast, err := hujson.Parse(gotBytes)
				if err != nil {
					t.Fatalf("result invalid hujson: %v", err)
				}
				obj := ast.Value.(*hujson.Object)
				if len(obj.Members) == 0 || string(obj.Members[0].Name.Value.(hujson.Literal)) != tc.wantFirstKey {
					t.Errorf("first key = %v, want %s", obj.Members[0].Name.Value, tc.wantFirstKey)
				}
			}

			if tc.wantStatus == statusWritten {
				ast, err := hujson.Parse(gotBytes)
				if err != nil {
					t.Fatalf("result invalid hujson: %v", err)
				}
				entry := ast.Find("/mcp/servers/" + mcpServerName)
				if !sameOpenCodeEntry(entry) {
					t.Errorf("dryrun entry = %s, want %#v", entry.Pack(), openCodeEntryValue)
				}
				if got := string(entry.Pack()); strings.Contains(got, `"enabled"`) || strings.Contains(got, `"disabled"`) {
					t.Errorf("entry must not carry deprecated fields: %s", got)
				}

				again, err := mergeOpenCodeConfig(path)
				if err != nil || again != statusUnchanged {
					t.Fatalf("second run: status=%v err=%v, want unchanged", again, err)
				}
				after, _ := os.ReadFile(path)
				if string(after) != gotText {
					t.Errorf("second run rewrote the file:\nfirst:\n%s\nsecond:\n%s", gotText, after)
				}
			}
		})
	}
}

// resolveOpenCodePath and detectsOpenCode share the same candidate list, so a
// marker always resolves to a path inside the repo.
func TestResolveOpenCodePath(t *testing.T) {
	tests := []struct {
		name    string
		present []string
		want    string
	}{
		{name: "none present", want: "opencode.jsonc"},
		{name: "only opencode.json", present: []string{"opencode.json"}, want: "opencode.json"},
		{name: "both root files", present: []string{"opencode.json", "opencode.jsonc"}, want: "opencode.jsonc"},
		{name: "nested .opencode/opencode.jsonc", present: []string{".opencode/opencode.jsonc"}, want: ".opencode/opencode.jsonc"},
		{name: "nested .opencode/opencode.json", present: []string{".opencode/opencode.json"}, want: ".opencode/opencode.json"},
		{name: "bare .opencode dir", present: []string{".opencode/"}, want: ".opencode/opencode.jsonc"},
		{name: "root config wins over bare .opencode dir", present: []string{".opencode/", "opencode.json"}, want: "opencode.json"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, rel := range tc.present {
				p := filepath.Join(dir, filepath.FromSlash(strings.TrimSuffix(rel, "/")))
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatal(err)
				}
				b := []byte("{}\n")
				if strings.HasSuffix(rel, "/") {
					if err := os.MkdirAll(p, 0o755); err != nil {
						t.Fatal(err)
					}
					continue
				}
				if err := os.WriteFile(p, b, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if got := resolveOpenCodePath(dir); got != tc.want {
				t.Errorf("resolveOpenCodePath = %q, want %q", got, tc.want)
			}
			wantMarker := tc.name != "none present"
			if got := detectsOpenCode(dir); got != wantMarker {
				t.Errorf("detectsOpenCode = %v, want %v", got, wantMarker)
			}
		})
	}
}
