/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"unicode/utf8"
)

// The daily dependency report puts the outputs of govulncheck and
// `go mod tidy -diff` into one issue body, and an issue body is limited to
// 65536 characters. The test runs hack/dependency-report.sh the way the
// workflow step does - through a mock `gh` that never talks to GitHub and
// with both token variables emptied, so a mock that did not run cannot pass
// - and holds it to the budget: two large logs are cut so that the body
// stays under the limit, small logs stay complete, and the create, the edit
// and the close go out the way the workflow promises.

// mockGh is the `gh` the test puts first on PATH. It appends every call as
// one line to the file named by GH_ARGS_LOG, copies the file named after
// --body-file to the path in GH_BODY_COPY when that variable is set, and
// answers `issue list` with the JSON of the open report issue when
// GH_OPEN_ISSUE is set and with [] when not. It never reaches GitHub.
const mockGh = `#!/usr/bin/env bash
set -u
printf '%s\n' "$*" >> "$GH_ARGS_LOG"
if [[ "${1:-}" == "issue" && "${2:-}" == "list" ]]; then
  if [[ -n "${GH_OPEN_ISSUE:-}" ]]; then
    printf '[{"number":%s,"title":"Dependency report: vulnerabilities or drift"}]\n' "$GH_OPEN_ISSUE"
  else
    printf '[]\n'
  fi
  exit 0
fi
if [[ -n "${GH_BODY_COPY:-}" ]]; then
  prev=""
  for arg in "$@"; do
    if [[ "$prev" == "--body-file" && -f "$arg" ]]; then
      cp "$arg" "$GH_BODY_COPY"
    fi
    prev="$arg"
  done
fi
`

// largeLog returns a log of total bytes (a multiple of 100) in lines of 99
// bytes plus the newline, every line naming the log and its line number, so
// both logs differ and the first line of each is unique.
func largeLog(t *testing.T, name string, total int) string {
	t.Helper()
	var b strings.Builder
	for line := 0; line < total/100; line++ {
		text := fmt.Sprintf("%s line %04d: ", name, line)
		if len(text) > 99 {
			t.Fatalf("line prefix of %s is %d characters, above 99", name, len(text))
		}
		b.WriteString(text)
		b.WriteString(strings.Repeat("p", 99-len(text)))
		b.WriteString("\n")
	}
	return b.String()
}

// runReport runs ../hack/dependency-report.sh with the mock `gh` first on
// PATH and both token variables emptied, and returns the body the mock
// copied out of the --body-file call and the calls it saw.
func runReport(t *testing.T, dir string, vulnExit, tidyExit, openIssue string) (string, []string) {
	t.Helper()
	mockDir := filepath.Join(dir, "bin")
	if err := os.MkdirAll(mockDir, 0o755); err != nil {
		t.Fatalf("creating the mock directory: %v", err)
	}
	mock := filepath.Join(mockDir, "gh")
	if err := os.WriteFile(mock, []byte(mockGh), 0o755); err != nil {
		t.Fatalf("writing the mock gh: %v", err)
	}

	argsLog := filepath.Join(dir, "gh-args.log")
	bodyCopy := filepath.Join(dir, "body.md")
	env := []string{
		"PATH=" + mockDir + string(os.PathListSeparator) + os.Getenv("PATH"),
		// The empty tokens keep the real, authenticated gh from running
		// whatever happens to PATH.
		"GH_TOKEN=",
		"GITHUB_TOKEN=",
		"GH_ARGS_LOG=" + argsLog,
		"GH_BODY_COPY=" + bodyCopy,
		"VULN_EXIT=" + vulnExit,
		"TIDY_EXIT=" + tidyExit,
		"VULN_LOG=" + filepath.Join(dir, "vuln.log"),
		"TIDY_LOG=" + filepath.Join(dir, "tidy.log"),
	}
	if openIssue != "" {
		env = append(env, "GH_OPEN_ISSUE="+openIssue)
	}

	cmd := exec.Command("bash", filepath.Join("..", "hack", "dependency-report.sh"))
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("running the script: %v\noutput:\n%s", err, out)
	}

	calls, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatalf("reading the calls the mock saw: %v", err)
	}
	body, err := os.ReadFile(bodyCopy)
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("reading the body the mock copied: %v", err)
	}
	return string(body), strings.Split(strings.TrimRight(string(calls), "\n"), "\n")
}

// writeLogs writes the two logs the script reads.
func writeLogs(t *testing.T, dir, vuln, tidy string) {
	t.Helper()
	for name, content := range map[string]string{"vuln.log": vuln, "tidy.log": tidy} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatalf("writing %s: %v", name, err)
		}
	}
}

// TestDependencyReportBodyStaysUnderTheIssueLimit holds the dependency
// report to the limit of an issue body and to the calls the workflow step
// promises.
func TestDependencyReportBodyStaysUnderTheIssueLimit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("runs the bash script of hack/, skipped on windows")
	}

	const title = "Dependency report: vulnerabilities or drift"
	vulnLarge := largeLog(t, "govulncheck", 200_000)
	tidyLarge := largeLog(t, "go mod tidy -diff", 200_000)
	vulnFirstLine := vulnLarge[:strings.IndexByte(vulnLarge, '\n')]
	tidyFirstLine := tidyLarge[:strings.IndexByte(tidyLarge, '\n')]
	vulnSmall := largeLog(t, "govulncheck", 300)
	tidySmall := largeLog(t, "go mod tidy -diff", 300)

	cases := []struct {
		name      string
		vulnLog   string
		tidyLog   string
		vulnExit  string
		tidyExit  string
		openIssue string
		check     func(t *testing.T, body string, calls []string, dir string)
	}{
		{
			name:     "two logs of 200000 bytes are cut to fit",
			vulnLog:  vulnLarge,
			tidyLog:  tidyLarge,
			vulnExit: "3",
			tidyExit: "2",
			check: func(t *testing.T, body string, calls []string, dir string) {
				creates := 0
				var create string
				for _, call := range calls {
					if strings.Contains(call, "issue create") {
						creates++
						create = call
					}
				}
				if creates != 1 {
					t.Fatalf("the mock saw %d calls of issue create, want 1: %v", creates, calls)
				}
				if !strings.Contains(create, "--title "+title) {
					t.Errorf("the create call names no title: %s", create)
				}
				if !strings.Contains(create, "--body-file") {
					t.Errorf("the create call names no body file: %s", create)
				}
				if runes := utf8.RuneCountInString(body); runes > 65_536 {
					t.Errorf("the body is %d characters, above 65536", runes)
				}
				if !strings.HasPrefix(body, "Automated dependency report of ") {
					t.Errorf("the body does not begin with the report line: %q", body[:64])
				}
				if !strings.Contains(body, vulnFirstLine) {
					t.Errorf("the body misses the first line of the govulncheck log")
				}
				if !strings.Contains(body, tidyFirstLine) {
					t.Errorf("the body misses the first line of the tidy log")
				}
				if !strings.Contains(body, "_The govulncheck output was cut: ") {
					t.Errorf("the body carries no cut notice for the govulncheck log")
				}
				if !strings.Contains(body, "_The go mod tidy -diff output was cut: ") {
					t.Errorf("the body carries no cut notice for the tidy log")
				}
				if fences := strings.Count(body, "```"); fences != 4 {
					t.Errorf("the body holds %d fences, want 4 (two closed pairs)", fences)
				}
			},
		},
		{
			name:     "small logs stay complete and carry no notice",
			vulnLog:  vulnSmall,
			tidyLog:  tidySmall,
			vulnExit: "3",
			tidyExit: "2",
			check: func(t *testing.T, body string, calls []string, dir string) {
				if strings.Contains(body, "was cut") {
					t.Errorf("the body announces a cut that did not happen")
				}
				if !strings.Contains(body, vulnSmall) {
					t.Errorf("the body does not hold the whole govulncheck log")
				}
				if !strings.Contains(body, tidySmall) {
					t.Errorf("the body does not hold the whole tidy log")
				}
			},
		},
		{
			name:      "a dirty report edits the open issue",
			vulnLog:   vulnSmall,
			tidyLog:   tidySmall,
			vulnExit:  "1",
			tidyExit:  "0",
			openIssue: "42",
			check: func(t *testing.T, body string, calls []string, dir string) {
				edits, creates := 0, 0
				var edit string
				for _, call := range calls {
					if strings.Contains(call, "issue edit") {
						edits++
						edit = call
					}
					if strings.Contains(call, "issue create") {
						creates++
					}
				}
				if edits != 1 || creates != 0 {
					t.Fatalf("the mock saw %d edits and %d creates, want 1 edit and 0 creates: %v", edits, creates, calls)
				}
				if !strings.Contains(edit, "issue edit 42") {
					t.Errorf("the edit does not address issue 42: %s", edit)
				}
				if !strings.Contains(edit, "--title "+title) || !strings.Contains(edit, "--body-file") {
					t.Errorf("the edit misses the title or the body file: %s", edit)
				}
				if body == "" {
					t.Errorf("the edit carried no body")
				}
			},
		},
		{
			name:      "a clean report closes the open issue without a body",
			vulnLog:   vulnSmall,
			tidyLog:   tidySmall,
			vulnExit:  "0",
			tidyExit:  "0",
			openIssue: "42",
			check: func(t *testing.T, body string, calls []string, dir string) {
				closes, others := 0, 0
				var close string
				for _, call := range calls {
					if strings.Contains(call, "issue close") {
						closes++
						close = call
						continue
					}
					if strings.Contains(call, "issue create") || strings.Contains(call, "issue edit") {
						others++
					}
				}
				if closes != 1 || others != 0 {
					t.Fatalf("the mock saw %d closes and %d creates or edits, want 1 close and 0: %v", closes, others, calls)
				}
				if !strings.Contains(close, "issue close 42") || !strings.Contains(close, "--comment") {
					t.Errorf("the close does not address issue 42 with a comment: %s", close)
				}
				if _, err := os.Stat(filepath.Join(dir, "body.md")); !os.IsNotExist(err) {
					t.Errorf("a clean report wrote a body file")
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeLogs(t, dir, tc.vulnLog, tc.tidyLog)
			body, calls := runReport(t, dir, tc.vulnExit, tc.tidyExit, tc.openIssue)
			tc.check(t, body, calls, dir)
		})
	}
}
