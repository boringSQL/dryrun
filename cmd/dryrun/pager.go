package main

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
)

const defaultPager = "less"

func pagerCmd(lookup func(string) (string, bool), tty, noPager bool) string {
	if noPager || !tty {
		return ""
	}
	for _, name := range []string{"DRYRUN_PAGER", "PAGER"} {
		if v, ok := lookup(name); ok {
			v = strings.TrimSpace(v)
			if v == "" || v == "cat" {
				return ""
			}
			return v
		}
	}
	return defaultPager
}

func runPaged(out, errw io.Writer, pager string, render func(io.Writer)) {
	pager = strings.TrimSpace(pager)
	if pager == "" {
		render(out)
		return
	}
	fallback := func(err error) {
		fmt.Fprintf(errw, "warning: %v; printing directly\n", err)
		render(out)
	}

	// sh resolves the command; only a plainly missing binary warns here.
	if first := strings.Fields(pager)[0]; !strings.ContainsAny(first, "=$`\"'") {
		if _, err := exec.LookPath(first); err != nil {
			fallback(fmt.Errorf("cannot run pager %q: %w", pager, err))
			return
		}
	}

	cmd := exec.Command("sh", "-c", pager)
	cmd.Stdout = out
	cmd.Stderr = errw
	if _, ok := os.LookupEnv("LESS"); !ok {
		cmd.Env = append(os.Environ(), "LESS=FRX")
	}
	pipe, err := cmd.StdinPipe()
	if err == nil {
		err = cmd.Start()
	}
	if err != nil {
		fallback(fmt.Errorf("cannot run pager %q: %w", pager, err))
		return
	}

	render(pipe)
	_ = pipe.Close()
	// a q'd pager breaks the pipe; renders ignore writes to it, and the exit
	// status is the terminal user's, not ours
	_ = cmd.Wait()
}
