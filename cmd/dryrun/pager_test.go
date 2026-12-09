package main

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"
)

func TestPagerCmd(t *testing.T) {
	cases := []struct {
		name    string
		env     map[string]string
		tty     bool
		noPager bool
		want    string
	}{
		{"terminal defaults to less", nil, true, false, "less"},
		{"redirected prints directly", nil, false, false, ""},
		{"--no-pager wins", map[string]string{"DRYRUN_PAGER": "more"}, true, true, ""},
		{"DRYRUN_PAGER wins over PAGER", map[string]string{"DRYRUN_PAGER": "more", "PAGER": "less"}, true, false, "more"},
		{"PAGER is the fallback", map[string]string{"PAGER": "more"}, true, false, "more"},
		{"empty DRYRUN_PAGER disables", map[string]string{"DRYRUN_PAGER": ""}, true, false, ""},
		{"cat disables", map[string]string{"DRYRUN_PAGER": "cat"}, true, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lookup := func(k string) (string, bool) { v, ok := tc.env[k]; return v, ok }
			if got := pagerCmd(lookup, tc.tty, tc.noPager); got != tc.want {
				t.Errorf("pagerCmd = %q, want %q", got, tc.want)
			}
		})
	}
}

// The child gets the rendered bytes and its output reaches ours unchanged.
func TestRunPagedStreamsThroughChild(t *testing.T) {
	var out bytes.Buffer
	runPaged(&out, io.Discard, "sed s/^/X/", func(w io.Writer) {
		fmt.Fprintln(w, "a b")
		fmt.Fprintln(w, "c")
	})
	if got, want := out.String(), "Xa b\nXc\n"; got != want {
		t.Errorf("output = %q, want %q", got, want)
	}
}

// Quitting the pager early is a quit, not a broken command.
func TestRunPagedEarlyQuitIsSuccess(t *testing.T) {
	runPaged(io.Discard, io.Discard, "head -1", func(w io.Writer) {
		for i := 0; i < 1000; i++ {
			fmt.Fprintln(w, strings.Repeat("line ", 40))
		}
	})
}

func TestRunPagedMissingPagerPrintsDirectly(t *testing.T) {
	var out, warn bytes.Buffer
	runPaged(&out, &warn, "dryrun-no-such-pager", func(w io.Writer) {
		fmt.Fprintln(w, "payload")
	})
	if got := out.String(); got != "payload\n" {
		t.Errorf("output = %q, want the direct render", got)
	}
	if !strings.Contains(warn.String(), "printing directly") {
		t.Errorf("stderr = %q, want a warning", warn.String())
	}
}
