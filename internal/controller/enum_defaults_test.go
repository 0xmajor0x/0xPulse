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

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// The fake client applies no defaulting (T14), so the objects here reach the
// controllers with the empty enum fields a defaulted write would never
// carry. The engine must hold the defaults of the CRD markers in Go as well.

// TestAnEmptyConcurrencyPolicyForbidsAnOverlappingRun drives createRuns the
// way a reconcile does: a due slot for a node that already carries an active
// run of the test from an older slot. The API server would have defaulted the
// empty concurrencyPolicy to Forbid, so no second run may appear; on a tree
// where the empty value matches no case of the switch, the run is created.
func TestAnEmptyConcurrencyPolicyForbidsAnOverlappingRun(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		policy  v1alpha1.ConcurrencyPolicy
		wantRun int
	}{
		{name: "an empty policy forbids like the default of the CRD", policy: "", wantRun: 1},
		{name: "an explicit Allow schedules anyway", policy: v1alpha1.ConcurrencyAllow, wantRun: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newTest("ns", "t", nil)
			test.Spec.ConcurrencyPolicy = tc.policy
			oldSlot := time.Now().Add(-time.Hour)
			// An active (Pending) run of the same test on the same node,
			// whose name is not the name of the due slot.
			old := queued("ns", engine.RunName("t", "w1", oldSlot), "t", "w1", oldSlot)
			c := newClient(t, node("w1", nil), echoPlugin("ns"), test, old)
			r := newNodeTestReconciler(c)
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "t"}}); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			runs := listRuns(t, c, "ns")
			if len(runs) != tc.wantRun {
				t.Errorf("got %d CheckRuns after the reconcile, want %d: %v", len(runs), tc.wantRun, runNames(runs))
			}
		})
	}
}

func runNames(runs []v1alpha1.CheckRun) []string {
	names := make([]string, 0, len(runs))
	for i := range runs {
		names = append(names, runs[i].Name)
	}
	return names
}

// TestAnEmptyTriggerIsJudgedAsManual drives dispatch with
// --manual-runs-targets-only on and a run whose spec.trigger is empty, the
// way a run reaches the engine through a client that applies no defaulting.
// The API server would have defaulted it to Manual, so refuseUntargeted
// judges the run and refuseNotEngineMade never sees it; on a tree where the
// checks read the raw field, the empty value is refused as NotEngineMade and
// never gets a Pod.
func TestAnEmptyTriggerIsJudgedAsManual(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name                  string
		targeted              bool
		wantPhase             v1alpha1.CheckRunPhase
		wantReason            string
		wantPodsAfterDispatch int
		wantPodsAfterCollect  int
	}{
		{
			name:                  "an untargeted manual run is refused as untargeted",
			targeted:              false,
			wantPhase:             v1alpha1.CheckRunError,
			wantReason:            engine.ReasonNodeNotTargeted,
			wantPodsAfterDispatch: 0,
			wantPodsAfterCollect:  0,
		},
		{
			name:                  "a targeted manual run is dispatched, not refused",
			targeted:              true,
			wantPhase:             v1alpha1.CheckRunSucceeded,
			wantReason:            "",
			wantPodsAfterDispatch: 1,
			// The final pass deletes the plugin Pod of a succeeded run.
			wantPodsAfterCollect: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) })
			if tc.targeted {
				test.Spec.NodeSelector = map[string]string{"role": "worker"}
			} else {
				// No node carries this label, so w1 is not a target.
				test.Spec.NodeSelector = map[string]string{"role": "elsewhere"}
			}
			test.UID = "test-uid"
			// A run by hand that carries no trigger at all.
			run := queued("ns", "probe", "t", "w1", time.Now())
			run.UID = "uid-probe"
			c := newClient(t, node("w1", map[string]string{"role": "worker"}), echoPlugin("ns"), test, run)
			r := newRunReconciler(c, passLine, withTargetsOnly)
			key := client.ObjectKey{Namespace: "ns", Name: "probe"}
			reconcile := func(step string) {
				t.Helper()
				if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
					t.Fatalf("%s: Reconcile() error = %v", step, err)
				}
			}

			reconcile("dispatch")
			requirePods(t, ctx, c, "ns", tc.wantPodsAfterDispatch)
			got := fetch(t, ctx, c, key, &v1alpha1.CheckRun{})
			if tc.wantPodsAfterDispatch > 0 {
				// The run was dispatched and got its Pod; let the plugin
				// finish and collect the outcome.
				pod := requirePods(t, ctx, c, "ns", tc.wantPodsAfterDispatch)[0]
				done(&pod, corev1.PodSucceeded, 0)
				if err := c.Status().Update(ctx, &pod); err != nil {
					t.Fatalf("finishing the plugin Pod: %v", err)
				}
				reconcile("collect")
				got = fetch(t, ctx, c, key, &v1alpha1.CheckRun{})
			}
			if got.Status.Phase != tc.wantPhase || got.Status.Reason != tc.wantReason {
				t.Errorf("phase = %s, reason = %q; want %s with reason %q", got.Status.Phase, got.Status.Reason, tc.wantPhase, tc.wantReason)
			}
			requirePods(t, ctx, c, "ns", tc.wantPodsAfterCollect)
		})
	}
}
