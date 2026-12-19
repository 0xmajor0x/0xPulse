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
