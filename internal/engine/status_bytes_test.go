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
	"strings"
	"testing"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// worstState builds one worst-case entry: a 512-byte summary and 128 metric
// names of 128 bytes, the caps of ParseResult. Its JSON is about 19 KB.
func worstState(name string, failing bool) v1alpha1.NodeState {
	metrics := make(map[string]float64, MaxResultMetrics)
	for i := range MaxResultMetrics {
		metrics[fmt.Sprintf("%03d_%s", i, strings.Repeat("m", MaxMetricNameLength-4))] = float64(i)
	}
	return v1alpha1.NodeState{
		Name:    name,
		Verdict: v1alpha1.VerdictFail,
		Failing: failing,
		Summary: strings.Repeat("s", MaxSummaryBytes),
		Metrics: metrics,
		LastRun: name + "-run",
	}
}

// Two hundred worst-case entries fit the count cap many times over and still
// bust the byte budget: the kept entries marshal to at most the budget, the
// failing nodes come first and by name within each group, and the rest are
// counted as omitted.
func TestTrimNodeStatesKeepsTheWorstCaseWithinTheByteBudget(t *testing.T) {
	states := make([]v1alpha1.NodeState, 0, 200)
	for i := range 100 {
		states = append(states, worstState(fmt.Sprintf("fail-%03d", i), true))
	}
	for i := range 100 {
		states = append(states, worstState(fmt.Sprintf("pass-%03d", i), false))
	}
	kept, omitted := TrimNodeStates(states)
	if omitted == 0 || len(kept) == len(states) {
		t.Fatalf("TrimNodeStates() = %d entries, %d omitted; want some left out by the budget", len(kept), omitted)
	}
	wire, err := json.Marshal(kept)
	if err != nil {
		t.Fatal(err)
	}
	if len(wire) > MaxStatusNodesBytes {
		t.Errorf("kept entries marshal to %d bytes, want at most %d", len(wire), MaxStatusNodesBytes)
	}
	if !kept[0].Failing {
		t.Errorf("the first kept entry %s is not failing, want the failing nodes first", kept[0].Name)
	}
	sawPassing := false
	for i, state := range kept {
		if state.Failing && sawPassing {
			t.Errorf("kept[%d] = %s is failing after the passing block", i, state.Name)
		}
		sawPassing = sawPassing || !state.Failing
	}
	failing := make([]string, 0, len(kept))
	passing := make([]string, 0, len(kept))
	for _, state := range kept {
		if state.Failing {
			failing = append(failing, state.Name)
		} else {
			passing = append(passing, state.Name)
		}
	}
	if !slices.IsSorted(failing) || !slices.IsSorted(passing) {
		t.Errorf("kept names are not sorted by name within the groups: %v, %v", failing, passing)
	}
}

// The trivial inputs: nil and the empty slice come back as they went in, and
// a single entry comes back alone.
func TestTrimNodeStatesEmptyNilAndOne(t *testing.T) {
	kept, omitted := TrimNodeStates(nil)
	if kept != nil || omitted != 0 {
		t.Errorf("TrimNodeStates(nil) = %v, %d; want nil, 0", kept, omitted)
	}
	kept, omitted = TrimNodeStates([]v1alpha1.NodeState{})
	if len(kept) != 0 || omitted != 0 {
		t.Errorf("TrimNodeStates(empty) = %v, %d; want empty, 0", kept, omitted)
	}
	kept, omitted = TrimNodeStates([]v1alpha1.NodeState{worstState("n0000", true)})
	if omitted != 0 || len(kept) != 1 || kept[0].Name != "n0000" {
		t.Errorf("TrimNodeStates(one) = %d entries, %d omitted; want the entry back, 0", len(kept), omitted)
	}
}

// The first entry is kept even when it alone is beyond the byte budget: the
// status must say something about the test.
func TestTrimNodeStatesKeepsTheFirstEntryBeyondTheBudget(t *testing.T) {
	huge := v1alpha1.NodeState{Name: "huge", Failing: true, Summary: strings.Repeat("h", MaxSummaryBytes), Metrics: map[string]float64{}}
	for i := range 20000 {
		huge.Metrics[fmt.Sprintf("%0100d", i)] = float64(i)
	}
	wire, err := json.Marshal([]v1alpha1.NodeState{huge})
	if err != nil {
		t.Fatal(err)
	}
	if len(wire) <= MaxStatusNodesBytes {
		t.Fatalf("the huge entry marshals to %d bytes, want it beyond the budget of %d", len(wire), MaxStatusNodesBytes)
	}
	kept, omitted := TrimNodeStates([]v1alpha1.NodeState{huge})
	if omitted != 0 || len(kept) != 1 || kept[0].Name != "huge" {
		t.Errorf("TrimNodeStates(huge) = %d entries, %d omitted; want the first entry kept", len(kept), omitted)
	}
}

// Ordinary entries stay far below the budget, so the count cap works as
// before.
func TestTrimNodeStatesCountCapWithOrdinaryEntries(t *testing.T) {
	kept, omitted := TrimNodeStates(failingStates(MaxStatusNodes + 1))
	if omitted != 1 || len(kept) != MaxStatusNodes {
		t.Errorf("TrimNodeStates() = %d entries, %d omitted; want %d and 1", len(kept), omitted, MaxStatusNodes)
	}
}
