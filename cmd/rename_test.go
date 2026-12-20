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
	"path/filepath"
	"strings"
	"testing"
)

// The repository was renamed to 0xPulse (#10): the module path, the images,
// Kustomize, the chart, the scripts and the documents carry the new name,
// while the API group nodehealth.io, the NHE_* variables and the metrics
// node_health_engine_* keep the old names on purpose. The working title
// survives in exactly two places: the sentence of the README that says the
// project was formerly called so, and the section of the runbook that names
// the objects of an installation made before the rename (#163); anywhere
// else it is a regression that this test catches before a reviewer has to.
// The module host of the old module path is gone without exception.
//
// The verdict on one file is forbiddenHits, a pure function of the path
// relative to the root of the tree and the lines of the file, so the table
// of TestWorkingTitleAllowance can pin every rule without a tree. The walk
// below only reads the tree and hands every regular file to the verdict.
//
// Both patterns live in this file, so the walk skips it.
const (
	// Both patterns are built from pieces so that a grep for the working
	// title over the tree finds nothing but the two allowed places and no
	// constant of this file.
	workingTitle = "node-health-" + "engine"
	moduleHost   = "nodehealth" + "-io"
	readmeMarker = "formerly called"

	// The one file that may carry the working title in its own sentence,
	// and the section of the runbook that names the objects of an
	// installation made before the rename (#163). The heading opens the
	// allowance; the next line that starts with "## " closes it.
	readmeRel          = "README.md"
	runbookRel         = "docs/runbook.md"
	runbookSectionHead = "## 6. Removing an installation made before the rename"
)

// forbiddenHits returns one message per violation of the rules of the
// rename (#163) in the file at rel, the path relative to the root of the
// tree, with the lines of the file; every message names the file and the
// line. The rules:
//
//   - the module host is an error on every line of every file, the allowed
//     runbook section included;
//   - README.md may carry the working title on exactly one line, the
//     sentence that says the project was formerly called so;
//   - docs/runbook.md may carry the working title on the lines of the
//     section whose heading starts with runbookSectionHead, from that
//     heading up to the next line that starts with "## ";
//   - every other line of every file is an error.
func forbiddenHits(rel string, lines []string) []string {
	var hits []string
	titleLines := 0
	inSection := false
	for i, line := range lines {
		if rel == runbookRel {
			// The state of the section is advanced before the line is
			// judged: the heading opens the allowance for its own line,
			// and the next "## " heading closes it before its own line
			// is judged.
			switch {
			case strings.HasPrefix(line, runbookSectionHead):
				inSection = true
			case strings.HasPrefix(line, "## "):
				inSection = false
			}
		}
		if strings.Contains(line, moduleHost) {
			hits = append(hits, fmt.Sprintf("%s:%d: the module host %q survived the rename (#10)", rel, i+1, moduleHost))
		}
		if !strings.Contains(line, workingTitle) {
			continue
		}
		switch {
		case rel == readmeRel:
			titleLines++
			if !strings.Contains(line, readmeMarker) {
				hits = append(hits, fmt.Sprintf("%s:%d: the one README line that may carry the working title must say it was %q",
					rel, i+1, readmeMarker))
			}
		case rel == runbookRel && inSection:
			// The section that removes an installation made before the
			// rename: the working title is what that section names.
		case rel == runbookRel:
			hits = append(hits, fmt.Sprintf("%s:%d: the working title %q survived the rename to 0xPulse (#10); "+
				"only the lines of the section that removes an installation made before the rename may name it",
				rel, i+1, workingTitle))
		default:
			hits = append(hits, fmt.Sprintf("%s:%d: the working title %q survived the rename to 0xPulse (#10)",
				rel, i+1, workingTitle))
		}
	}
	if rel == readmeRel && titleLines != 1 {
		hits = append(hits, fmt.Sprintf("%s carries the working title on %d lines, want exactly 1: "+
			"the sentence that says the project was formerly called so", rel, titleLines))
	}
	return hits
}

func TestNoWorkingTitleLeft(t *testing.T) {
	root := ".."
	self, err := filepath.Abs("rename_test.go")
	if err != nil {
		t.Fatalf("resolving the path of this test: %v", err)
	}
	walkErr := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if rel == "." || rel == ".." {
			return nil
		}
		// Git internals and build output only: every other file of the tree
		// is text this test can read. .git is a directory in a clone and a
		// file that points at the git dir of the main tree in a git worktree;
		// skip it either way.
		if rel == filepath.FromSlash(".git") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			if rel == filepath.FromSlash("bin") {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		abs, err := filepath.Abs(path)
		if err != nil {
			return err
		}
		if abs == self {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, msg := range forbiddenHits(rel, strings.Split(string(data), "\n")) {
			t.Errorf("%s", msg)
		}
		return nil
	})
	if walkErr != nil {
		t.Fatalf("walking the tree below %s: %v", root, walkErr)
	}
}

// TestWorkingTitleAllowance feeds forbiddenHits synthetic input and pins
// every rule of the allowance (#163): the one marked line of the README,
// the lines of the runbook section, and the errors everywhere else. The
// inputs and the expected messages carry the patterns only in pieces, like
// the constants above; this file is skipped by the walk.
func TestWorkingTitleAllowance(t *testing.T) {
	title := workingTitle
	host := moduleHost
	head := runbookSectionHead
	marked := "the project was " + readmeMarker + " `" + title + "`"
	outside := fmt.Sprintf("%s:%d: the working title %q survived the rename to 0xPulse (#10); "+
		"only the lines of the section that removes an installation made before the rename may name it",
		runbookRel, 1, title)
	plain := fmt.Sprintf("%s:%d: the working title %q survived the rename to 0xPulse (#10)", "docs/other.md", 1, title)
	tests := []struct {
		name  string
		rel   string
		lines []string
		want  []string // the exact messages, in order; empty means none
	}{
		{
			name:  "readme, its one marked line",
			rel:   "README.md",
			lines: []string{"# 0xPulse", marked},
		},
		{
			name:  "readme, a second marked line",
			rel:   "README.md",
			lines: []string{marked, marked},
			want: []string{
				"README.md carries the working title on 2 lines, want exactly 1: " +
					"the sentence that says the project was formerly called so",
			},
		},
		{
			name:  "readme, an unmarked line",
			rel:   "README.md",
			lines: []string{"the project was called `" + title + "`"},
			want: []string{
				"README.md:1: the one README line that may carry the working title must say it was \"formerly called\"",
			},
		},
		{
			name:  "readme, the sentence gone",
			rel:   "README.md",
			lines: []string{"# 0xPulse", "nothing of the old name here"},
			want: []string{
				"README.md carries the working title on 0 lines, want exactly 1: " +
					"the sentence that says the project was formerly called so",
			},
		},
		{
			name: "runbook, the lines of the section",
			rel:  runbookRel,
			lines: []string{
				"# 0xPulse runbook",
				"",
				"## Queue operations",
				"no old name here",
				head,
				"the namespace `" + title + "-system`",
				"### Kustomize",
				"the ClusterRoles that begin with `" + title + "-`",
				"",
				"## Emergency removal",
				"still no old name here",
			},
		},
		{
			name: "runbook, a line before the heading",
			rel:  runbookRel,
			lines: []string{
				"the working title was `" + title + "`",
				head,
				"the namespace `" + title + "-system`",
			},
			want: []string{outside},
		},
		{
			name: "runbook, a line after the next heading",
			rel:  runbookRel,
			lines: []string{
				head,
				"the namespace `" + title + "-system`",
				"## Emergency removal",
				"the old chart was `" + title + "`",
			},
			want: []string{
				fmt.Sprintf("%s:%d: the working title %q survived the rename to 0xPulse (#10); "+
					"only the lines of the section that removes an installation made before the rename may name it",
					runbookRel, 4, title),
			},
		},
		{
			name:  "another file",
			rel:   "docs/other.md",
			lines: []string{"the engine " + title + " runs"},
			want:  []string{plain},
		},
		{
			name:  "the module host in an ordinary file",
			rel:   "go.mod",
			lines: []string{"module github.com/" + host + "/" + title},
			want: []string{
				fmt.Sprintf("%s:%d: the module host %q survived the rename (#10)", "go.mod", 1, host),
				fmt.Sprintf("%s:%d: the working title %q survived the rename to 0xPulse (#10)", "go.mod", 1, title),
			},
		},
		{
			name: "the module host inside the allowed runbook section",
			rel:  runbookRel,
			lines: []string{
				head,
				"the old module was github.com/" + host + "/" + title,
			},
			want: []string{
				fmt.Sprintf("%s:%d: the module host %q survived the rename (#10)", runbookRel, 2, host),
			},
		},
		{
			name:  "no lines, no hits",
			rel:   "cmd/main.go",
			lines: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := forbiddenHits(tt.rel, tt.lines)
			if len(got) != len(tt.want) {
				t.Fatalf("forbiddenHits(%q, ...) returned %d messages, want %d:\ngot:  %q\nwant: %q",
					tt.rel, len(got), len(tt.want), got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("message %d:\ngot:  %s\nwant: %s", i, got[i], tt.want[i])
				}
			}
		})
	}
}
