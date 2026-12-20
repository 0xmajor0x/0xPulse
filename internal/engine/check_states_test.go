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

package engine

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// checkNames renders kept checks as "namespace/name" so that an order
// compares.
func checkNames(checks []v1alpha1.NodeCheckState) []string {
	names := make([]string, 0, len(checks))
	for _, check := range checks {
		names = append(names, check.Namespace+"/"+check.Name)
	}
	return names
}

// checkOf builds one check of the test t in the namespace ns.
func checkOf(ns, name string, failing bool) v1alpha1.NodeCheckState {
	return v1alpha1.NodeCheckState{Namespace: ns, Name: name, Failing: failing, Summary: "disk usage 42%"}
}

// namedChecks builds the checks t0000..t<n-1> of one namespace in reverse
// name order, the way a derivation over reversed history hands them in; the
// entries whose name index is in failing are failing.
func namedChecks(n int, failing ...int) []v1alpha1.NodeCheckState {
	checks := make([]v1alpha1.NodeCheckState, 0, n)
	for i := range n {
		index := n - 1 - i
		checks = append(checks, checkOf("ns", fmt.Sprintf("t%04d", index), slices.Contains(failing, index)))
	}
	return checks
}

// heavyMetrics builds the worst-case metric map of a check: every name is
// 128 characters long, the longest ParseResult accepts.
func heavyMetrics(n int) map[string]float64 {
	metrics := make(map[string]float64, n)
	for i := range n {
		metrics[fmt.Sprintf("%0128d", i)] = float64(i)
	}
	return metrics
}

// heavyChecks builds n failing checks that each carry metricsPerCheck
// worst-case metrics, in reverse name order. An entry is about 18 KiB of
// JSON, so a handful of them is more than the byte budget of the status.
func heavyChecks(n, metricsPerCheck int) []v1alpha1.NodeCheckState {
	checks := make([]v1alpha1.NodeCheckState, 0, n)
	for i := range n {
		checks = append(checks, v1alpha1.NodeCheckState{
			Namespace: "heavy",
			Name:      fmt.Sprintf("h%04d", n-1-i),
			Failing:   true,
			Summary:   "the node is unhealthy",
			Metrics:   heavyMetrics(metricsPerCheck),
		})
	}
	return checks
}

func TestTrimCheckStates(t *testing.T) {
	// mixed is 1001 checks with three failing ones, in reverse name order:
	// the output must be the failing ones by name, then the passing ones by
	// name, cut at the limit.
	mixed := namedChecks(MaxStatusChecks+1, 101, 404, 907)
	mixedWant := []string{"ns/t0101", "ns/t0404", "ns/t0907"}
	for i := range MaxStatusChecks {
		if i == 101 || i == 404 || i == 907 {
			continue
		}
		mixedWant = append(mixedWant, fmt.Sprintf("ns/t%04d", i))
	}
	allPassingWant := make([]string, 0, MaxStatusChecks)
	for i := range MaxStatusChecks {
		allPassingWant = append(allPassingWant, fmt.Sprintf("ns/t%04d", i))
	}

	cases := map[string]struct {
		in          []v1alpha1.NodeCheckState
		wantNames   []string
		wantOmitted int
	}{
		"nil":   {nil, nil, 0},
		"empty": {[]v1alpha1.NodeCheckState{}, nil, 0},
		"one":   {[]v1alpha1.NodeCheckState{checkOf("ns-a", "t", true)}, []string{"ns-a/t"}, 0},
		"the failing come first, then by namespace and name": {
			[]v1alpha1.NodeCheckState{
				checkOf("ns-b", "t2", false), checkOf("ns-a", "t1", true),
				checkOf("ns-a", "t0", false), checkOf("ns-b", "t0", true),
			},
			[]string{"ns-a/t1", "ns-b/t0", "ns-a/t0", "ns-b/t2"}, 0,
		},
		"one over the limit keeps the failing and the first thousand by name": {
			mixed, mixedWant, 1,
		},
		"passing beyond the limit are omitted by name": {
			namedChecks(1500), allPassingWant, 500,
		},
		"failing beyond the limit are omitted too, by name": {
			namedChecks(1500, rangeIndexes(1500)...), allPassingWant, 500,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			kept, omitted := TrimCheckStates(tc.in)
			if omitted != tc.wantOmitted {
				t.Errorf("TrimCheckStates() omitted %d, want %d", omitted, tc.wantOmitted)
			}
			if got := checkNames(kept); !slices.Equal(got, tc.wantNames) {
				t.Errorf("TrimCheckStates() kept %d checks (%s), want %d (%s)", len(got), gotMin(got), len(tc.wantNames), gotMin(tc.wantNames))
			}
			if tc.in == nil && kept != nil {
				t.Errorf("TrimCheckStates(nil) = %v, want nil", kept)
			}
		})
	}

	// A worst-case entry is about 18 KiB of JSON: the byte budget cuts the
	// list long before the count does, the first entry survives, and the cut
	// is greedy - the next entry would have burst the budget.
	heavy := heavyChecks(100, 128)
	kept, omitted := TrimCheckStates(heavy)
	if len(kept) == len(heavy) || omitted != len(heavy)-len(kept) {
		t.Fatalf("TrimCheckStates() kept %d of %d heavy checks, omitted %d, want a cut with the rest counted", len(kept), len(heavy), omitted)
	}
	size := 0
	for i := range kept {
		raw, err := json.Marshal(kept[i])
		if err != nil {
			t.Fatalf("marshaling kept check %d: %v", i, err)
		}
		size += len(raw)
	}
	if size > MaxStatusNodesBytes {
		t.Errorf("the kept heavy checks marshal to %d bytes, want at most %d", size, MaxStatusNodesBytes)
	}
	next, err := json.Marshal(heavyChecks(1, 128)[0])
	if err != nil {
		t.Fatalf("marshaling the next heavy check: %v", err)
	}
	if size+len(next) <= MaxStatusNodesBytes {
		t.Errorf("the next heavy check would still fit (%d + %d bytes), want a greedy cut at the budget", size, len(next))
	}
	if kept[0].Name != "h0000" {
		t.Errorf("the first heavy check = %s, want h0000: the beginning of the ordered list survives the cut", kept[0].Name)
	}

	// A single entry that is over the budget on its own is still listed: the
	// first entry is always kept.
	solo := []v1alpha1.NodeCheckState{heavyChecks(1, 8000)[0]}
	kept, omitted = TrimCheckStates(solo)
	if len(kept) != 1 || omitted != 0 {
		t.Errorf("TrimCheckStates() of one oversized entry kept %d, omitted %d, want the entry kept", len(kept), omitted)
	}

	// Two runs over the same input give the same output, whatever order the
	// cache answered the list in, so the status write stays idempotent
	// (invariant 2).
	first, _ := TrimCheckStates(heavy)
	second, _ := TrimCheckStates(heavy)
	if !slices.Equal(checkNames(first), checkNames(second)) {
		t.Errorf("two runs over the same input disagree: %d vs %d checks", len(first), len(second))
	}
}

// rangeIndexes lists 0..n-1, the name indexes of the all-failing helpers.
func rangeIndexes(n int) []int {
	indexes := make([]int, n)
	for i := range indexes {
		indexes[i] = i
	}
	return indexes
}
