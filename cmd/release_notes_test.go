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
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// The body of a draft release carries the notes of hack/release-notes.sh:
// one heading per tag and one bullet per pull request merge on the
// first-parent chain between the previous tag and the released one. The test
// runs the script against a temporary git repository the test builds itself
// - two tags, two pull request merges with their numbers in the subject, and
// one commit merged straight onto the branch without a number - and holds it
// to the exact lines: the merge titles between the two tags and nothing
// else, the full history when no previous tag is given (both call forms),
// and a loud failure for a tag git cannot resolve. The script talks to
// nothing: no mock and no token are needed.

// notesRepo builds the temporary repository the notes are read from:
//
//	main:  root commit - merge "feat: the first feature (#11)" [v0.1.0]
//	       - "docs: a commit without a pull request" (no merge, no number)
//	       - merge "fix: the second fix (#12)" [v0.2.0]
func notesRepo(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not on PATH")
	}
	dir := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.com",
			// The repository is hermetic: no global or system configuration
			// (signing, hooks, defaults) reaches the temporary repository.
			"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
		}
	}
	commit := func(message string) {
		t.Helper()
		git("commit", "--allow-empty", "-m", message)
	}
	merge := func(branch, message string) {
		t.Helper()
		git("merge", "--no-ff", "-m", message, branch)
	}

	git("init", "--initial-branch=main")
	commit("chore: the root commit")
	git("checkout", "-b", "feature")
	commit("feat: the first feature")
	git("checkout", "main")
	merge("feature", "feat: the first feature (#11)")
	git("tag", "v0.1.0")
	commit("docs: a commit without a pull request")
	git("checkout", "-b", "fix")
	commit("fix: the second fix")
	git("checkout", "main")
	merge("fix", "fix: the second fix (#12)")
	git("tag", "v0.2.0")
	return dir
}

// runNotes runs hack/release-notes.sh inside the repository dir with the
// given arguments and fails the test when the script does not exit 0. It
// returns the standard output.
func runNotes(t *testing.T, repo string, args ...string) string {
	t.Helper()
	cmd := exec.Command("bash", append([]string{notesScript(t)}, args...)...)
	cmd.Dir = repo
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("running hack/release-notes.sh %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// notesScript resolves the path of hack/release-notes.sh once, from the
// package directory the test binary runs in.
func notesScript(t *testing.T) string {
	t.Helper()
	path, err := filepath.Abs(filepath.Join("..", "hack", "release-notes.sh"))
	if err != nil {
		t.Fatalf("resolving the path of the script: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the script is missing: %v", err)
	}
	return path
}

// TestReleaseNotesListsTheMergeTitlesBetweenTwoTags holds the notes of
// v0.2.0 to the exact lines: the heading, the one pull request merge between
// the two tags, and no line for the commit merged straight onto the branch.
func TestReleaseNotesListsTheMergeTitlesBetweenTwoTags(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("runs the bash script of hack/, skipped on windows")
	}
	repo := notesRepo(t)

	got := runNotes(t, repo, "v0.1.0", "v0.2.0")
	want := "## v0.2.0\n- fix: the second fix (#12)\n"
	if got != want {
		t.Errorf("the notes of v0.2.0 are %q, want %q", got, want)
	}
}

// TestReleaseNotesWithoutPreviousTagStartsAtTheRoot covers the two call
// forms of the no-previous-tag case: one argument, and two arguments with an
// empty previous tag. Both list the full history below the heading - here
// the one pull request merge of v0.1.0, the root commit left out because it
// carries no pull request number.
func TestReleaseNotesWithoutPreviousTagStartsAtTheRoot(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("runs the bash script of hack/, skipped on windows")
	}
	repo := notesRepo(t)

	want := "## v0.1.0\n- feat: the first feature (#11)\n"
	for _, args := range [][]string{{"v0.1.0"}, {"", "v0.1.0"}} {
		got := runNotes(t, repo, args...)
		if got != want {
			t.Errorf("the notes of v0.1.0 without a previous tag (args %v) are %q, want %q", args, got, want)
		}
	}
}

// TestReleaseNotesRejectAnUnresolvableTag fails loudly when git resolves no
// commit behind one of the arguments: the workflow would otherwise release
// notes of an empty range in silence.
func TestReleaseNotesRejectAnUnresolvableTag(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("runs the bash script of hack/, skipped on windows")
	}
	repo := notesRepo(t)

	cmd := exec.Command("bash", append([]string{notesScript(t)}, "no-such-tag", "v0.2.0")...)
	cmd.Dir = repo
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("the script accepted a tag git cannot resolve:\n%s", out)
	}
	if !strings.Contains(string(out), "no-such-tag") {
		t.Errorf("the error does not name the unresolvable tag:\n%s", out)
	}
}
