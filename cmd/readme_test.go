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
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The tests below keep two claims of the README honest: that the repository
// layout block names every top-level directory holding product or test code,
// and that the commands table of "Development and testing" names every target
// `make help` prints. Both read the tree of the moment; when the tree moves
// and the README does not, the test names what is missing.

// layoutSection returns the fenced text block under "## Repository layout",
// where the README describes the directories of the tree.
func layoutSection(t *testing.T) []string {
	t.Helper()
	readme, err := os.ReadFile(filepath.Join("..", "README.md"))
	if err != nil {
		t.Fatalf("reading README.md: %v", err)
	}
	lines := strings.Split(string(readme), "\n")
	start := slices.Index(lines, "## Repository layout")
	if start < 0 {
		t.Fatalf("README.md has no '## Repository layout' section")
	}
	var block []string
	fence := 0
	for _, line := range lines[start:] {
		if strings.HasPrefix(line, "```") {
			fence++
			continue
		}
		if fence == 1 && strings.TrimSpace(line) != "" {
			block = append(block, line)
		}
	}
	if fence < 2 || len(block) == 0 {
		t.Fatalf("the '## Repository layout' section holds no fenced block")
	}
	return block
}

// makefileTargets returns every target a `name:` rule line defines, whether
// or not `make help` prints it.
func makefileTargets(t *testing.T) map[string]bool {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "Makefile"))
	if err != nil {
		t.Fatalf("reading Makefile: %v", err)
	}
	rule := regexp.MustCompile(`^([a-zA-Z_0-9-]+):`)
	targets := make(map[string]bool)
	for line := range strings.SplitSeq(string(data), "\n") {
		if m := rule.FindStringSubmatch(line); m != nil {
			targets[m[1]] = true
		}
	}
	return targets
}

// makefileHelpTargets returns the targets `make help` prints: the rule lines
// that carry a `##` comment, parsed the way the help target's awk does.
func makefileHelpTargets(t *testing.T) map[string]bool {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "Makefile"))
	if err != nil {
		t.Fatalf("reading Makefile: %v", err)
	}
	rule := regexp.MustCompile(`^([a-zA-Z_0-9-]+):.*?##`)
	targets := make(map[string]bool)
	for line := range strings.SplitSeq(string(data), "\n") {
		if m := rule.FindStringSubmatch(line); m != nil {
			targets[m[1]] = true
		}
	}
	if len(targets) == 0 {
		t.Fatalf("no target in the Makefile carries a '##' help comment")
	}
	return targets
}

// readmeTableTargets returns every `make <target>` named in the commands
// table of the "Development and testing" section.
func readmeTableTargets(t *testing.T) map[string]bool {
	t.Helper()
	readme, err := os.ReadFile(filepath.Join("..", "README.md"))
	if err != nil {
		t.Fatalf("reading README.md: %v", err)
	}
	lines := strings.Split(string(readme), "\n")
	start := slices.Index(lines, "### Commands")
	if start < 0 {
		t.Fatalf("README.md has no '### Commands' section")
	}
	row := regexp.MustCompile("`make ([a-zA-Z_0-9-]+)`")
	targets := make(map[string]bool)
	for _, line := range lines[start:] {
		if strings.HasPrefix(line, "## ") {
			break
		}
		for _, m := range row.FindAllStringSubmatch(line, -1) {
			targets[m[1]] = true
		}
	}
	if len(targets) == 0 {
		t.Fatalf("the commands table of 'Development and testing' names no make target")
	}
	return targets
}

// TestReadmeListsEveryTopLevelDirectory checks the layout block against the
// directories on disk: every directory holding product or test code is named
// by the block, and no directory the block names is missing from disk.
func TestReadmeListsEveryTopLevelDirectory(t *testing.T) {
	// Directories that hold neither product nor test code and may stay out of
	// the block: git internals and build output, CI and agent configuration,
	// and the manifest, chart, documentation, example and script trees, which
	// the README describes in their own sections. Everything else at the top
	// level is Go code of the engine or its tests and must be listed.
	mayStayOut := map[string]bool{
		".git":     true,
		".github":  true,
		".zcode":   true,
		"bin":      true,
		"config":   true,
		"charts":   true,
		"docs":     true,
		"examples": true,
		"hack":     true,
	}
	entries, err := os.ReadDir("..")
	if err != nil {
		t.Fatalf("reading the repository root: %v", err)
	}
	inBlock := make(map[string]bool)
	for _, line := range layoutSection(t) {
		name := strings.Fields(line)[0]
		name = strings.TrimSuffix(name, "/")
		inBlock[strings.SplitN(name, "/", 2)[0]] = true
	}
	var missing, phantom []string
	for _, entry := range entries {
		if !entry.IsDir() || mayStayOut[entry.Name()] {
			continue
		}
		if !inBlock[entry.Name()] {
			missing = append(missing, entry.Name())
		}
	}
	for name := range inBlock {
		if _, err := os.Stat(filepath.Join("..", name)); err != nil {
			phantom = append(phantom, name)
		}
	}
	if len(missing) > 0 || len(phantom) > 0 {
		t.Fatalf("the repository layout block is out of date; missing from the block: %v; on disk but not in the block: %v",
			missing, phantom)
	}
}

// TestReadmeNamesEveryMakeTarget checks the commands table of "Development
// and testing" against the Makefile: every target `make help` prints has a
// row, and no row names a target the Makefile does not define.
func TestReadmeNamesEveryMakeTarget(t *testing.T) {
	helpTargets := makefileHelpTargets(t)
	tableTargets := readmeTableTargets(t)
	var missing []string
	for target := range helpTargets {
		if !tableTargets[target] {
			missing = append(missing, target)
		}
	}
	slices.Sort(missing)
	if len(missing) > 0 {
		t.Fatalf("targets make help prints but the commands table has no row for: %v", missing)
	}
	allTargets := makefileTargets(t)
	var phantom []string
	for target := range tableTargets {
		if !allTargets[target] {
			phantom = append(phantom, target)
		}
	}
	slices.Sort(phantom)
	if len(phantom) > 0 {
		t.Fatalf("targets the commands table names but the Makefile does not define: %v", phantom)
	}
}
