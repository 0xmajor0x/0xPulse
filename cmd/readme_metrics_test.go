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
	"strconv"
	"strings"
	"testing"
)

// The metrics table of the README must name exactly the metric families
// internal/engine/metrics.go registers, and the overview line of "Key
// features" must count the rows of that table. Both claims drifted once (the
// README counted 8 metrics where the table had 10 rows, #116); the test
// reads the tree of the moment and names what is missing when it moves.

// metricsTableRows returns the names in the first column of the metrics
// table: the rows of the "Observability and Prometheus metrics" section that
// begin with a `node_health_engine_` name in backticks.
func metricsTableRows(t *testing.T) []string {
	t.Helper()
	readme, err := os.ReadFile(filepath.Join("..", "README.md"))
	if err != nil {
		t.Fatalf("reading README.md: %v", err)
	}
	lines := strings.Split(string(readme), "\n")
	start := slices.Index(lines, "## Observability and Prometheus metrics")
	if start < 0 {
		t.Fatalf("README.md has no '## Observability and Prometheus metrics' section")
	}
	row := regexp.MustCompile(`^\| ` + "`" + `(node_health_engine_[a-z0-9_]+)` + "`" + ` `)
	var rows []string
	for _, line := range lines[start+1:] {
		if strings.HasPrefix(line, "## ") {
			break
		}
		if m := row.FindStringSubmatch(line); m != nil {
			rows = append(rows, m[1])
		}
	}
	if len(rows) == 0 {
		t.Fatalf("the metrics table of 'Observability and Prometheus metrics' lists no node_health_engine_ metric")
	}
	return rows
}

// registeredMetrics returns the families internal/engine/metrics.go
// registers: every `metricsPrefix + "..."` name in the text of that file,
// read the way the other README tests read their files.
func registeredMetrics(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "internal", "engine", "metrics.go"))
	if err != nil {
		t.Fatalf("reading internal/engine/metrics.go: %v", err)
	}
	name := regexp.MustCompile(`metricsPrefix \+ "([a-z0-9_]+)"`)
	matches := name.FindAllStringSubmatch(string(data), -1)
	names := make([]string, 0, len(matches))
	for _, m := range matches {
		names = append(names, "node_health_engine_"+m[1])
	}
	if len(names) == 0 {
		t.Fatalf("internal/engine/metrics.go names no metricsPrefix + ... family")
	}
	return names
}

// overviewMetricCount reads the number the overview line of "Key features"
// names for the node_health_engine_ metrics.
func overviewMetricCount(t *testing.T) int {
	t.Helper()
	readme, err := os.ReadFile(filepath.Join("..", "README.md"))
	if err != nil {
		t.Fatalf("reading README.md: %v", err)
	}
	counted := regexp.MustCompile(`(\d+) ` + "`" + `node_health_engine_\*` + "`" + ` metrics`)
	m := counted.FindStringSubmatch(string(readme))
	if m == nil {
		t.Fatalf("README.md has no overview line of the form 'N `node_health_engine_*` metrics'")
	}
	count, err := strconv.Atoi(m[1])
	if err != nil {
		t.Fatalf("parsing %q in the overview line as a number: %v", m[1], err)
	}
	return count
}

// TestReadmeListsEveryEngineMetric keeps the metrics table of the README and
// the families internal/engine/metrics.go registers equal - no row for a
// family that is not registered, no registered family without a row - and
// the count of the overview line equal to the number of rows.
func TestReadmeListsEveryEngineMetric(t *testing.T) {
	registered := registeredMetrics(t)
	rows := metricsTableRows(t)

	var missing, extra []string
	for _, name := range registered {
		if !slices.Contains(rows, name) {
			missing = append(missing, name)
		}
	}
	for _, name := range rows {
		if !slices.Contains(registered, name) {
			extra = append(extra, name)
		}
	}
	if len(missing) > 0 || len(extra) > 0 {
		t.Fatalf("the metrics table and metrics.go differ; not in the table: %v; in the table but not registered: %v",
			missing, extra)
	}

	if got, want := overviewMetricCount(t), len(rows); got != want {
		t.Fatalf("the overview line counts %d node_health_engine_ metrics, the metrics table has %d rows", got, want)
	}
}
