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
	"slices"
	"strings"
	"testing"
)

// rulesBlock returns the rules of a generated RBAC document: every line from
// the first line that is exactly "rules:" to the end of the file, with the
// lines of the Helm template (those starting with "{{") dropped and the
// trailing whitespace of each line trimmed.
func rulesBlock(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	lines := strings.Split(string(data), "\n")
	start := slices.Index(lines, "rules:")
	if start < 0 {
		t.Fatalf("%s has no line that is exactly 'rules:': its shape changed", path)
	}
	block := make([]string, 0, len(lines)-start)
	for _, line := range lines[start:] {
		if strings.HasPrefix(line, "{{") {
			continue
		}
		block = append(block, strings.TrimRight(line, " \t"))
	}
	return block
}

// TestChartClusterRoleMirrorsRoleYaml keeps the ClusterRole of the
// Helm chart equal to the rules `make manifests` generates into
// config/rbac/role.yaml: the chart carries a manual copy of that file, and a
// rule that a new RBAC marker adds must reach it, or a manager installed
// through Helm loses the verb. The comparison starts at the "rules:" line,
// so everything around it (the name of the chart role among them) may differ
// freely. hack/verify-generated.sh compares role.yaml and the CRDs with what
// the markers generate and its drift message says to copy the rules into the
// chart; it never diffs the chart template itself. This test is that check,
// and it needs no tool to run.
func TestChartClusterRoleMirrorsRoleYaml(t *testing.T) {
	rolePath := filepath.Join("..", "config", "rbac", "role.yaml")
	chartPath := filepath.Join("..", "charts", "node-health-engine", "templates", "clusterrole.yaml")
	want := rulesBlock(t, rolePath)
	got := rulesBlock(t, chartPath)
	if slices.Equal(want, got) {
		return
	}
	i := 0
	for i < len(want) && i < len(got) && want[i] == got[i] {
		i++
	}
	wantLine := "<end of the rules>"
	if i < len(want) {
		wantLine = want[i]
	}
	gotLine := "<end of the rules>"
	if i < len(got) {
		gotLine = got[i]
	}
	t.Fatalf("the rules of %s are not those of %s: first difference at line %d of the rules block, "+
		"role.yaml has %q, the chart has %q; copy the rules of config/rbac/role.yaml into the chart",
		chartPath, rolePath, i+1, wantLine, gotLine)
}
