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

package controller

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// orphanRun is a final run the way the engine leaves one whose NodeTest does
// not exist: Error with the reason and the message of the refusal, finished,
// and without an owner reference — the dispatcher refuses such a run before
// it adopts anything.
func orphanRun(name, reason, message string, at time.Time) *v1alpha1.CheckRun {
	run := manualRun(name, "n1", v1alpha1.TriggerManual)
	run.Status = v1alpha1.CheckRunStatus{
		Phase:        v1alpha1.CheckRunError,
		Reason:       reason,
		Message:      message,
		FinishedTime: &metav1.Time{Time: at},
	}
	return run
}

// wantOneState requires exactly one derived state, for the node n1.
func wantOneState(t *testing.T, states []v1alpha1.NodeState) v1alpha1.NodeState {
	t.Helper()
	if len(states) != 1 || states[0].Name != "n1" {
		t.Fatalf("states = %+v, want exactly one, for n1", states)
	}
	return states[0]
}

// TestNodeTestIgnoresARunRefusedForAMissingTest pins the rule that a run
// refused with Error/TestNotFound is the history of no NodeTest (#109):
// whichever NodeTest carries that name later is another test, and the orphan
// run says nothing about its nodes. A run of any other reason stays history,
// ownerless or not — the guard against dropping every ownerless error run.
func TestNodeTestIgnoresARunRefusedForAMissingTest(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.DeferFirstRun = true })
	const testNotFoundMessage = `NodeTest "t" was deleted before the run was dispatched`
	const pluginGoneMessage = `Plugin "echo" of NodeTest "t" does not exist`

	// The orphan finishes after the run that passed, so that on a manager
	// without the rule it is the last run of the node and decides its state.
	base := time.Now()
	okAt := base.Add(-2 * time.Minute)
	orphanAt := base.Add(-time.Minute)

	for _, tc := range []struct {
		name         string
		runs         func() []*v1alpha1.CheckRun
		viaReconcile bool
		check        func(t *testing.T, states []v1alpha1.NodeState, summary *v1alpha1.NodeTestSummary)
	}{
		{
			name: "next to a passed run the orphan is no history",
			runs: func() []*v1alpha1.CheckRun {
				return []*v1alpha1.CheckRun{
					finishedRun("ns", "ok", "n1", okAt, v1alpha1.CheckRunSucceeded),
					orphanRun("orphan", engine.ReasonTestNotFound, testNotFoundMessage, orphanAt),
				}
			},
			check: func(t *testing.T, states []v1alpha1.NodeState, _ *v1alpha1.NodeTestSummary) {
				state := wantOneState(t, states)
				if state.Verdict != v1alpha1.VerdictPass || state.ConsecutiveSuccesses != 1 || state.Failing {
					t.Errorf("verdict = %q, successes = %d, failing = %t, want one passed run: Pass, streak 1, not failing",
						state.Verdict, state.ConsecutiveSuccesses, state.Failing)
				}
				if state.LastRun != "ok" || state.Reason != "Succeeded" || state.Summary != "ok" {
					t.Errorf("lastRun = %q, reason = %q, summary = %q, want the passed run, not the orphan",
						state.LastRun, state.Reason, state.Summary)
				}
				if state.LastRunTime == nil || !state.LastRunTime.Time.Equal(okAt) {
					t.Errorf("lastRunTime = %v, want the finish time of the passed run", state.LastRunTime)
				}
			},
		},
		{
			name: "the orphan alone leaves the node without a verdict",
			runs: func() []*v1alpha1.CheckRun {
				return []*v1alpha1.CheckRun{
					orphanRun("orphan", engine.ReasonTestNotFound, testNotFoundMessage, orphanAt),
				}
			},
			check: func(t *testing.T, states []v1alpha1.NodeState, _ *v1alpha1.NodeTestSummary) {
				state := wantOneState(t, states)
				if state.Verdict != "" || state.LastRunTime != nil || state.Failing {
					t.Errorf("verdict = %q, lastRunTime = %v, failing = %t, want an empty state",
						state.Verdict, state.LastRunTime, state.Failing)
				}
				if state.LastRun != "" || state.Reason != "" || state.Summary != "" {
					t.Errorf("lastRun = %q, reason = %q, summary = %q, want nothing of the orphan",
						state.LastRun, state.Reason, state.Summary)
				}
			},
		},
		{
			name: "through Reconcile the orphan feeds no error count",
			runs: func() []*v1alpha1.CheckRun {
				return []*v1alpha1.CheckRun{
					finishedRun("ns", "ok", "n1", okAt, v1alpha1.CheckRunSucceeded),
					orphanRun("orphan", engine.ReasonTestNotFound, testNotFoundMessage, orphanAt),
				}
			},
			viaReconcile: true,
			check: func(t *testing.T, states []v1alpha1.NodeState, summary *v1alpha1.NodeTestSummary) {
				state := wantOneState(t, states)
				if state.Verdict != v1alpha1.VerdictPass {
					t.Errorf("verdict = %q, want Pass", state.Verdict)
				}
				if summary == nil {
					t.Fatal("no summary was derived")
				}
				if summary.Error != 0 || summary.Pass != 1 {
					t.Errorf("summary = pass %d, error %d; want pass 1, error 0", summary.Pass, summary.Error)
				}
			},
		},
		{
			name: "an ownerless run of another reason stays history",
			runs: func() []*v1alpha1.CheckRun {
				return []*v1alpha1.CheckRun{
					orphanRun("orphan", engine.ReasonPluginNotFound, pluginGoneMessage, orphanAt),
				}
			},
			check: func(t *testing.T, states []v1alpha1.NodeState, _ *v1alpha1.NodeTestSummary) {
				state := wantOneState(t, states)
				if state.Verdict != v1alpha1.VerdictError || state.Reason != engine.ReasonPluginNotFound || state.LastRun != "orphan" {
					t.Errorf("verdict = %q, reason = %q, lastRun = %q; want the run as history, verdict Error",
						state.Verdict, state.Reason, state.LastRun)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixtures := tc.runs()
			if tc.viaReconcile {
				objects := []client.Object{node("n1", nil), echoPlugin("ns"), test.DeepCopy()}
				for _, run := range fixtures {
					objects = append(objects, run)
				}
				c := newClient(t, objects...)
				r := &NodeTestReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(64)}
				key := types.NamespacedName{Namespace: "ns", Name: "t"}
				if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				var updated v1alpha1.NodeTest
				if err := c.Get(ctx, key, &updated); err != nil {
					t.Fatal(err)
				}
				tc.check(t, updated.Status.Nodes, &updated.Status.Summary)
				return
			}
			runs := make([]v1alpha1.CheckRun, 0, len(fixtures))
			for _, run := range fixtures {
				runs = append(runs, *run)
			}
			tc.check(t, nodeStates([]string{"n1"}, runs, engine.SettingsOf(test)), nil)
		})
	}
}
