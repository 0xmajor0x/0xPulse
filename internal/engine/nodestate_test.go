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
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

func run(name string, verdict v1alpha1.Verdict, at time.Time) RunView {
	return RunView{Name: name, Verdict: verdict, FinishedAt: at, Summary: name + " summary"}
}

func TestDeriveNodeState(t *testing.T) {
	base := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	at := func(seconds int) time.Time { return base.Add(time.Duration(seconds) * time.Second) }
	pass := func(n string, s int) RunView { return run(n, v1alpha1.VerdictPass, at(s)) }
	fail := func(n string, s int) RunView { return run(n, v1alpha1.VerdictFail, at(s)) }
	errRun := func(n string, s int) RunView { return run(n, v1alpha1.VerdictError, at(s)) }

	cases := map[string]struct {
		runs                        []RunView
		failureThreshold, success   int32
		wantVerdict                 v1alpha1.Verdict
		wantFailing                 bool
		wantFailures, wantSuccesses int32
		wantLastRun                 string
	}{
		"no runs":                         {nil, 1, 1, "", false, 0, 0, ""},
		"one pass":                        {[]RunView{pass("p1", 1)}, 1, 1, v1alpha1.VerdictPass, false, 0, 1, "p1"},
		"one failure":                     {[]RunView{fail("f1", 1)}, 1, 1, v1alpha1.VerdictFail, true, 1, 0, "f1"},
		"below the threshold":             {[]RunView{fail("f1", 1), fail("f2", 2)}, 3, 1, v1alpha1.VerdictFail, false, 2, 0, "f2"},
		"at the threshold":                {[]RunView{fail("f1", 1), fail("f2", 2), fail("f3", 3)}, 3, 1, v1alpha1.VerdictFail, true, 3, 0, "f3"},
		"pass breaks the streak":          {[]RunView{fail("f1", 1), fail("f2", 2), pass("p1", 3), fail("f3", 4)}, 3, 1, v1alpha1.VerdictFail, false, 1, 0, "f3"},
		"error does not break the streak": {[]RunView{fail("f1", 1), errRun("e1", 2), fail("f2", 3)}, 2, 1, v1alpha1.VerdictFail, true, 2, 0, "f2"},
		"error is the last verdict":       {[]RunView{pass("p1", 1), errRun("e1", 2)}, 1, 1, v1alpha1.VerdictError, false, 0, 1, "e1"},
		"recovery needs successThreshold": {[]RunView{fail("f1", 1), pass("p1", 2)}, 1, 2, v1alpha1.VerdictPass, true, 0, 1, "p1"},
		"recovered":                       {[]RunView{fail("f1", 1), pass("p1", 2), pass("p2", 3)}, 1, 2, v1alpha1.VerdictPass, false, 0, 2, "p2"},
		"error does not count as a pass during recovery": {[]RunView{fail("f1", 1), pass("p1", 2), errRun("e1", 3)}, 1, 2, v1alpha1.VerdictError, true, 0, 1, "e1"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := DeriveNodeState(tc.runs, tc.failureThreshold, tc.success)
			if got.Verdict != tc.wantVerdict || got.Failing != tc.wantFailing ||
				got.ConsecutiveFailures != tc.wantFailures || got.ConsecutiveSuccesses != tc.wantSuccesses || got.LastRun != tc.wantLastRun {
				t.Errorf("DeriveNodeState() = verdict %q failing %t failures %d successes %d lastRun %q; want %q %t %d %d %q",
					got.Verdict, got.Failing, got.ConsecutiveFailures, got.ConsecutiveSuccesses, got.LastRun,
					tc.wantVerdict, tc.wantFailing, tc.wantFailures, tc.wantSuccesses, tc.wantLastRun)
			}
			if tc.wantLastRun != "" && (got.LastRunTime == nil || got.Since == nil) {
				t.Errorf("LastRunTime and Since must be set when a run finished, got %+v", got)
			}
			if tc.wantLastRun == "" && (got.LastRunTime != nil || got.Since != nil) {
				t.Errorf("LastRunTime and Since must be unset without runs, got %+v", got)
			}
		})
	}
}

func TestDeriveNodeStateIsOrderIndependentAndStable(t *testing.T) {
	base := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	at := func(seconds int) time.Time { return base.Add(time.Duration(seconds) * time.Second) }
	runs := []RunView{
		run("f1", v1alpha1.VerdictFail, at(1)),
		run("f2", v1alpha1.VerdictFail, at(2)),
		run("p1", v1alpha1.VerdictPass, at(3)),
	}
	SortRuns(runs)
	want := DeriveNodeState(runs, 1, 1)
	if want.LastRun != "p1" || want.Failing {
		t.Fatalf("unexpected state after sorting: %+v", want)
	}
	// Deriving again from the same history, as a restarted engine would,
	// must give the same answer.
	if again := DeriveNodeState(runs, 1, 1); again.Verdict != want.Verdict || again.ConsecutiveSuccesses != want.ConsecutiveSuccesses || !again.Since.Equal(want.Since) {
		t.Errorf("deriving twice gave %+v and %+v", want, again)
	}
}

func TestSortRunsOrdersByFinishTimeThenName(t *testing.T) {
	base := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	runs := []RunView{
		run("b", v1alpha1.VerdictPass, base),
		run("z", v1alpha1.VerdictPass, base.Add(-time.Second)),
		run("a", v1alpha1.VerdictPass, base),
		run("m", v1alpha1.VerdictPass, base.Add(time.Second)),
	}
	SortRuns(runs)
	var names string
	for _, r := range runs {
		names += r.Name
	}
	if names != "zabm" {
		t.Errorf("SortRuns() order = %q, want %q", names, "zabm")
	}
}

func TestSummarize(t *testing.T) {
	states := []v1alpha1.NodeState{
		{Name: "a", Verdict: v1alpha1.VerdictPass, ConsecutiveSuccesses: 2},
		{Name: "b", Verdict: v1alpha1.VerdictFail, Failing: true, ConsecutiveFailures: 2},
		{Name: "c", Verdict: v1alpha1.VerdictFail},
		{Name: "d", Verdict: v1alpha1.VerdictError},
		{Name: "e"},
	}
	want := v1alpha1.NodeTestSummary{Total: 5, Pass: 1, Fail: 2, Error: 1, Unknown: 1, Failing: 1}
	if got := Summarize(states); got != want {
		t.Errorf("Summarize() = %+v, want %+v", got, want)
	}
}

// states builds n states named n0000 onward, failing exactly the indices
// named.
func trimStates(n int, failing ...int) []v1alpha1.NodeState {
	fail := map[int]bool{}
	for _, i := range failing {
		fail[i] = true
	}
	out := make([]v1alpha1.NodeState, 0, n)
	for i := range n {
		out = append(out, v1alpha1.NodeState{Name: fmt.Sprintf("n%04d", i), Failing: fail[i]})
	}
	return out
}

// failingStates builds n states named n0000 onward, every one failing.
func failingStates(n int) []v1alpha1.NodeState {
	out := make([]v1alpha1.NodeState, 0, n)
	for i := range n {
		out = append(out, v1alpha1.NodeState{Name: fmt.Sprintf("n%04d", i), Failing: true})
	}
	return out
}

func reverseStates(in []v1alpha1.NodeState) []v1alpha1.NodeState {
	out := make([]v1alpha1.NodeState, len(in))
	for i, state := range in {
		out[len(in)-1-i] = state
	}
	return out
}

func stateNames(in []v1alpha1.NodeState) []string {
	out := make([]string, 0, len(in))
	for _, state := range in {
		out = append(out, state.Name)
	}
	return out
}

func TestTrimNodeStates(t *testing.T) {
	// mixed is 1002 nodes with three failing ones, in reverse derivation
	// order: the output must be the failing ones by name, then the passing
	// ones by name, cut at the limit.
	mixed := reverseStates(trimStates(1002, 101, 404, 907))
	mixedWant := []string{"n0101", "n0404", "n0907"}
	for i := range 1002 {
		if i == 101 || i == 404 || i == 907 || i >= 1000 {
			continue
		}
		mixedWant = append(mixedWant, fmt.Sprintf("n%04d", i))
	}
	reversedThousand := reverseStates(trimStates(MaxStatusNodes, 300))

	cases := map[string]struct {
		in          []v1alpha1.NodeState
		wantNames   []string
		wantOmitted int
	}{
		"nil":   {nil, nil, 0},
		"empty": {[]v1alpha1.NodeState{}, nil, 0},
		"one":   {trimStates(1, 0), []string{"n0000"}, 0},
		"below the limit keeps the derivation order": {
			[]v1alpha1.NodeState{
				{Name: "w9"}, {Name: "w2", Failing: true}, {Name: "w7"}, {Name: "w1", Failing: true},
			},
			[]string{"w9", "w2", "w7", "w1"}, 0,
		},
		"exactly the limit keeps the derivation order": {reversedThousand, stateNames(reversedThousand), 0},
		"one over the limit keeps the first thousand by name": {
			reverseStates(trimStates(MaxStatusNodes + 1)), stateNames(trimStates(MaxStatusNodes)), 1,
		},
		"the failing come first and the passing overflow is cut by name": {mixed, mixedWant, 2},
		"failing beyond the limit are omitted too, by name":              {failingStates(1500), stateNames(failingStates(MaxStatusNodes)), 500},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			kept, omitted := TrimNodeStates(tc.in)
			if omitted != tc.wantOmitted {
				t.Errorf("TrimNodeStates() omitted %d, want %d", omitted, tc.wantOmitted)
			}
			if got := stateNames(kept); !slices.Equal(got, tc.wantNames) {
				t.Errorf("TrimNodeStates() kept %v..., want %v...", gotMin(got), gotMin(tc.wantNames))
			}
			if tc.in == nil && kept != nil {
				t.Errorf("TrimNodeStates(nil) = %v, want nil", kept)
			}
		})
	}

	// Every failing state beyond the limit stays failing: the trim reorders,
	// it does not rewrite.
	kept, _ := TrimNodeStates(failingStates(1500))
	for _, state := range kept {
		if !state.Failing {
			t.Errorf("kept state %+v lost failing", state)
		}
	}

	// Two runs over the same input give the same output, so the status write
	// stays idempotent (invariant 2).
	first, firstOmitted := TrimNodeStates(mixed)
	second, secondOmitted := TrimNodeStates(mixed)
	if !reflect.DeepEqual(first, second) || firstOmitted != secondOmitted {
		t.Errorf("two runs gave (%d omitted) and (%d omitted) over the same input", firstOmitted, secondOmitted)
	}
}

// gotMin names the first and last entry of a name list for an error message.
func gotMin(names []string) string {
	if len(names) == 0 {
		return "[]"
	}
	return "[" + names[0] + ".." + names[len(names)-1] + "]"
}
