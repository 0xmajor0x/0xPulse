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
// `go mod tidy -diff` and the result of the controller-runtime minor check
// into one issue body, and an issue body is limited to 65536 characters.
// The test runs hack/dependency-report.sh the way the workflow step does -
// through a mock `gh` that never talks to GitHub and with both token
// variables emptied, so a mock that did not run cannot pass - and holds it
// to the budget: two large logs are cut so that the body stays under the
// limit, small logs stay complete, and the create, the edit and the close
// go out the way the workflow promises. The mock `go` next to it answers
// the two calls of the minor check from files, so the section a newer
// minor adds, the one a check that could not run adds, and the close when
// all three checks are clean are all proven here.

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

// mockGo is the `go` the test puts next to the mock `gh` on PATH. It
// answers the two calls of the controller-runtime check from the files
// named by GO_CR_VERSIONS_FILE and GO_CR_REQUIRED_FILE, answers with the
// message in GO_CR_FAIL on stderr and a non-zero exit when that variable is
// set, and rejects any other call loudly, so a change of the arguments the
// script passes cannot pass silently. It never reaches the network.
const mockGo = `#!/usr/bin/env bash
set -u
if [[ -n "${GO_CR_FAIL:-}" ]]; then
  echo "mock go: ${GO_CR_FAIL}" >&2
  exit 1
fi
case "$*" in
"list -m -versions sigs.k8s.io/controller-runtime")
  cat "$GO_CR_VERSIONS_FILE"
  ;;
"list -m -f "*sigs.k8s.io/controller-runtime)
  cat "$GO_CR_REQUIRED_FILE"
  ;;
*)
  echo "mock go: unexpected call: $*" >&2
  exit 9
  ;;
esac
`

const (
	// crVersionsSame is the versions line of the module proxy when the
	// newest release is the one go.mod already requires. It carries a
	// pre-release of the next minor on purpose: a pre-release does not
	// make a minor released.
	crVersionsSame = "sigs.k8s.io/controller-runtime v0.23.5 v0.24.2 v0.25.0 v0.25.3 v0.26.0-rc.1"
	// crVersionsNewer is the versions line when the next minor is out.
	crVersionsNewer = "sigs.k8s.io/controller-runtime v0.23.5 v0.24.2 v0.25.0 v0.25.3 v0.26.0"
	// crRequiredVersion is the version go.mod requires in both cases.
	crRequiredVersion = "v0.25.3"
)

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

// runReport runs ../hack/dependency-report.sh with the mock `gh` and the
// mock `go` first on PATH and both token variables emptied, and returns the
// body the mock copied out of the --body-file call and the calls it saw.
// goVersions and goRequired are the answers of the two go list calls of the
// controller-runtime check; goFail non-empty makes the mock go fail with
// that message instead.
func runReport(t *testing.T, dir string,
	vulnExit, tidyExit, openIssue, goVersions, goRequired, goFail string,
) (string, []string) {
	t.Helper()
	mockDir := filepath.Join(dir, "bin")
	if err := os.MkdirAll(mockDir, 0o755); err != nil {
		t.Fatalf("creating the mock directory: %v", err)
	}
	for name, script := range map[string]string{"gh": mockGh, "go": mockGo} {
		if err := os.WriteFile(filepath.Join(mockDir, name), []byte(script), 0o755); err != nil {
			t.Fatalf("writing the mock %s: %v", name, err)
		}
	}
	for name, content := range map[string]string{
		"go-versions.txt": goVersions,
		"go-required.txt": goRequired,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatalf("writing %s: %v", name, err)
		}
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
		"GO_CR_VERSIONS_FILE=" + filepath.Join(dir, "go-versions.txt"),
		"GO_CR_REQUIRED_FILE=" + filepath.Join(dir, "go-required.txt"),
	}
	if openIssue != "" {
		env = append(env, "GH_OPEN_ISSUE="+openIssue)
	}
	if goFail != "" {
		env = append(env, "GO_CR_FAIL="+goFail)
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

// countCalls counts the mock gh calls whose logged arguments contain substr.
func countCalls(calls []string, substr string) int {
	n := 0
	for _, call := range calls {
		if strings.Contains(call, substr) {
			n++
		}
	}
	return n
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
		name       string
		vulnLog    string
		tidyLog    string
		vulnExit   string
		tidyExit   string
		openIssue  string
		goVersions string
		goRequired string
		goFail     string
		check      func(t *testing.T, body string, calls []string, dir string)
	}{
		{
			name:       "two logs of 200000 bytes are cut to fit",
			vulnLog:    vulnLarge,
			tidyLog:    tidyLarge,
			vulnExit:   "3",
			tidyExit:   "2",
			goVersions: crVersionsSame,
			goRequired: crRequiredVersion,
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
			name:       "small logs stay complete and carry no notice",
			vulnLog:    vulnSmall,
			tidyLog:    tidySmall,
			vulnExit:   "3",
			tidyExit:   "2",
			goVersions: crVersionsSame,
			goRequired: crRequiredVersion,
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
			name:       "a dirty report edits the open issue",
			vulnLog:    vulnSmall,
			tidyLog:    tidySmall,
			vulnExit:   "1",
			tidyExit:   "0",
			openIssue:  "42",
			goVersions: crVersionsSame,
			goRequired: crRequiredVersion,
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
			name:       "a clean report closes the open issue without a body",
			vulnLog:    vulnSmall,
			tidyLog:    tidySmall,
			vulnExit:   "0",
			tidyExit:   "0",
			openIssue:  "42",
			goVersions: crVersionsSame,
			goRequired: crRequiredVersion,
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
				if !strings.Contains(close, "All three checks are clean") {
					t.Errorf("the close does not say all three checks are clean: %s", close)
				}
				if _, err := os.Stat(filepath.Join(dir, "body.md")); !os.IsNotExist(err) {
					t.Errorf("a clean report wrote a body file")
				}
				report, err := os.ReadFile(filepath.Join(dir, "report.md"))
				if err != nil {
					t.Fatalf("reading the rendered report body: %v", err)
				}
				if strings.Contains(string(report), "## controller-runtime") {
					t.Errorf("the report carries a controller-runtime section although the tree is on the newest released minor")
				}
			},
		},
		{
			name:       "a newer controller-runtime minor opens the issue with a section",
			vulnLog:    vulnSmall,
			tidyLog:    tidySmall,
			vulnExit:   "0",
			tidyExit:   "0",
			goVersions: crVersionsNewer,
			goRequired: crRequiredVersion,
			check: func(t *testing.T, body string, calls []string, dir string) {
				if creates := countCalls(calls, "issue create"); creates != 1 {
					t.Fatalf("the mock saw %d calls of issue create, want 1: %v", creates, calls)
				}
				if kept := countCalls(calls, "issue edit") + countCalls(calls, "issue close"); kept != 0 {
					t.Errorf("the mock saw %d edits or closes, want 0: %v", kept, calls)
				}
				if !strings.Contains(body, "controller-runtime v0.26 is released; this tree is on v0.25.3") {
					t.Errorf("the body does not name the released minor and the version of this tree")
				}
				if !strings.Contains(body, "[docs/dependencies.md](docs/dependencies.md)") {
					t.Errorf("the section does not link docs/dependencies.md")
				}
				if !strings.Contains(body, "- `controller-runtime` — newest minor v0.26, this tree on v0.25.3") {
					t.Errorf("the summary line does not name both versions")
				}
			},
		},
		{
			name:       "a newer controller-runtime minor keeps the open issue",
			vulnLog:    vulnSmall,
			tidyLog:    tidySmall,
			vulnExit:   "0",
			tidyExit:   "0",
			openIssue:  "42",
			goVersions: crVersionsNewer,
			goRequired: crRequiredVersion,
			check: func(t *testing.T, body string, calls []string, dir string) {
				if edits := countCalls(calls, "issue edit"); edits != 1 {
					t.Fatalf("the mock saw %d calls of issue edit, want 1: %v", edits, calls)
				}
				if others := countCalls(calls, "issue create") + countCalls(calls, "issue close"); others != 0 {
					t.Errorf("the mock saw %d creates or closes, want 0: %v", others, calls)
				}
				if !strings.Contains(body, "controller-runtime v0.26 is released; this tree is on v0.25.3") {
					t.Errorf("the body does not name the released minor and the version of this tree")
				}
			},
		},
		{
			name:       "a controller-runtime check that cannot run keeps the open issue",
			vulnLog:    vulnSmall,
			tidyLog:    tidySmall,
			vulnExit:   "0",
			tidyExit:   "0",
			openIssue:  "42",
			goVersions: crVersionsSame,
			goRequired: crRequiredVersion,
			goFail:     "module proxy unreachable",
			check: func(t *testing.T, body string, calls []string, dir string) {
				if edits := countCalls(calls, "issue edit"); edits != 1 {
					t.Fatalf("the mock saw %d calls of issue edit, want 1: %v", edits, calls)
				}
				if others := countCalls(calls, "issue create") + countCalls(calls, "issue close"); others != 0 {
					t.Errorf("the mock saw %d creates or closes, want 0: %v", others, calls)
				}
				if !strings.Contains(body, "The controller-runtime check could not run") {
					t.Errorf("the body does not say the check could not run")
				}
				if !strings.Contains(body, "module proxy unreachable") {
					t.Errorf("the body does not carry the reason of the failed check")
				}
				if strings.Contains(body, "is released") {
					t.Errorf("the body claims a minor is released although the check failed")
				}
			},
		},
		{
			name:       "two large logs and a newer controller-runtime minor are cut to fit",
			vulnLog:    vulnLarge,
			tidyLog:    tidyLarge,
			vulnExit:   "0",
			tidyExit:   "0",
			goVersions: crVersionsNewer,
			goRequired: crRequiredVersion,
			check: func(t *testing.T, body string, calls []string, dir string) {
				if creates := countCalls(calls, "issue create"); creates != 1 {
					t.Fatalf("the mock saw %d calls of issue create, want 1: %v", creates, calls)
				}
				if runes := utf8.RuneCountInString(body); runes > 65_536 {
					t.Errorf("the body is %d characters, above 65536", runes)
				}
				if !strings.Contains(body, "## controller-runtime") {
					t.Errorf("the body carries no controller-runtime section")
				}
				if !strings.Contains(body, "[docs/dependencies.md](docs/dependencies.md)") {
					t.Errorf("the section does not link docs/dependencies.md")
				}
				if !strings.Contains(body, "_The govulncheck output was cut: ") {
					t.Errorf("the body carries no cut notice for the govulncheck log")
				}
				if !strings.Contains(body, "_The go mod tidy -diff output was cut: ") {
					t.Errorf("the body carries no cut notice for the tidy log")
				}
				if !strings.Contains(body, vulnFirstLine) || !strings.Contains(body, tidyFirstLine) {
					t.Errorf("the body misses the first line of one of the logs")
				}
				if fences := strings.Count(body, "```"); fences != 4 {
					t.Errorf("the body holds %d fences, want 4 (two closed pairs)", fences)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeLogs(t, dir, tc.vulnLog, tc.tidyLog)
			body, calls := runReport(t, dir, tc.vulnExit, tc.tidyExit, tc.openIssue, tc.goVersions, tc.goRequired, tc.goFail)
			tc.check(t, body, calls, dir)
		})
	}
}
