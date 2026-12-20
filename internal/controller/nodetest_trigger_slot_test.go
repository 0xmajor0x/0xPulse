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
	"fmt"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// triggerSlotCase is one row of the tables that reconcile a due cron slot and
// a new trigger annotation in one pass: what concurrencyPolicy makes of the
// run the slot created when the trigger is judged right after it.
type triggerSlotCase struct {
	name   string
	policy v1alpha1.ConcurrencyPolicy
	// wantCreated is the number of runs the Triggered event reports: 0 when
	// the policy skipped the trigger on every node.
	wantCreated int
}

// triggerMeetsSlotRows are the three policies with what the trigger creates
// when every node already got the run of the slot.
var triggerMeetsSlotRows = []triggerSlotCase{
	{"Forbid skips the trigger and consumes the nonce", v1alpha1.ConcurrencyForbid, 0},
	{"Allow keeps the run of the slot and adds the trigger", v1alpha1.ConcurrencyAllow, 2},
	{"Replace deletes the run of the slot for the trigger", v1alpha1.ConcurrencyReplace, 2},
}

// TestNodeTestTriggerAndADueSlotInOneReconcile reconciles a new NodeTest
// (deferFirstRun false) whose first cron slot is due in the same pass in which
// its trigger annotation is new. The trigger is judged against the run of the
// slot: Forbid leaves only that run and consumes the nonce, Replace replaces
// it with the runs of the trigger, Allow keeps both.
func TestNodeTestTriggerAndADueSlotInOneReconcile(t *testing.T) {
	ctx := context.Background()
	for _, tc := range triggerMeetsSlotRows {
		t.Run(tc.name, func(t *testing.T) {
			test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
				test.Spec.ConcurrencyPolicy = tc.policy
				test.Annotations = map[string]string{v1alpha1.AnnotationTrigger: "nonce-1"}
			})
			c := newClient(t, node("w1", nil), node("w2", nil), echoPlugin("ns"), test)
			r := newNodeTestReconciler(c)

			assertTriggerMeetsSlot(t, ctx, c, r, tc, "nonce-1")
		})
	}
}

// TestNodeTestTriggerAndAMissedSlotInOneReconcile reconciles a NodeTest that
// missed its hourly slot an hour ago and whose annotation changed to a new
// nonce while it was away: the restart brings the catch-up slot and the new
// trigger together in one pass, with the same outcome per policy.
func TestNodeTestTriggerAndAMissedSlotInOneReconcile(t *testing.T) {
	ctx := context.Background()
	for _, tc := range triggerMeetsSlotRows {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
				test.Spec.ConcurrencyPolicy = tc.policy
				test.Annotations = map[string]string{v1alpha1.AnnotationTrigger: "nonce-2"}
			})
			// The slot an hour ago never ran: it is due at the next pass.
			test.Status.LastScheduleTime = &metav1.Time{Time: now.Add(-time.Hour).Truncate(time.Second)}
			c := newClient(t, node("w1", nil), node("w2", nil), echoPlugin("ns"), test)
			r := newNodeTestReconciler(c)

			assertTriggerMeetsSlot(t, ctx, c, r, tc, "nonce-2")
		})
	}
}

// assertTriggerMeetsSlot reconciles a NodeTest once, while a cron slot is due
// and a new trigger nonce is on the annotation, and asserts the outcome for
// the policy of tc on the two target nodes: Forbid leaves only the runs of the
// slot (the nonce is consumed anyway, the event reports 0 runs), Replace only
// the runs of the trigger, Allow both. A second reconcile right after the
// first adds nothing.
func assertTriggerMeetsSlot(t *testing.T, ctx context.Context, c client.Client, r *NodeTestReconciler, tc triggerSlotCase, nonce string) {
	t.Helper()
	key := client.ObjectKey{Namespace: "ns", Name: "t"}

	reconcileOK(t, ctx, r, req("ns", "t"))

	got := fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
	slot := got.Status.LastScheduleTime
	if slot == nil {
		t.Fatalf("status.lastScheduleTime is nil, want the slot the same reconcile scheduled")
	}
	if slot.Time.Before(time.Now().Add(-2*time.Second)) || slot.After(time.Now()) {
		t.Fatalf("status.lastScheduleTime = %v, want the slot that just passed", slot)
	}
	slotNames := []string{engine.RunName("t", "w1", slot.Time), engine.RunName("t", "w2", slot.Time)}
	triggerNames := []string{engine.TriggerRunName("t", "w1", nonce), engine.TriggerRunName("t", "w2", nonce)}

	var want []string
	switch tc.policy {
	case v1alpha1.ConcurrencyForbid:
		want = slotNames
	case v1alpha1.ConcurrencyReplace:
		want = triggerNames
	default:
		want = append(slices.Clone(slotNames), triggerNames...)
	}
	slices.Sort(want)

	runs := listRuns(t, c, "ns")
	names := make([]string, 0, len(runs))
	for _, run := range runs {
		names = append(names, run.Name)
	}
	slices.Sort(names)
	if !slices.Equal(names, want) {
		t.Fatalf("CheckRuns = %v, want %v", names, want)
	}
	for _, run := range runs {
		switch {
		case slices.Contains(slotNames, run.Name):
			if run.Spec.Trigger != v1alpha1.TriggerSchedule || run.Spec.ScheduledTime == nil || !run.Spec.ScheduledTime.Equal(slot) {
				t.Errorf("CheckRun %s = %+v, want the Schedule run of the slot %v", run.Name, run.Spec, slot.Time)
			}
		default:
			if run.Spec.Trigger != v1alpha1.TriggerByEvent || run.Annotations[v1alpha1.AnnotationTrigger] != nonce || len(run.OwnerReferences) != 1 {
				t.Errorf("CheckRun %s = %+v, want the Trigger run of %q owned by the NodeTest", run.Name, run.Spec, nonce)
			}
		}
	}

	// The nonce is consumed whether or not a run could be created.
	if got.Status.LastTrigger != nonce {
		t.Errorf("status.lastTrigger = %q, want %q", got.Status.LastTrigger, nonce)
	}
	// For Forbid the status counts the runs of the slot in the same write:
	// they are active although the trigger found every node busy. Under Allow
	// the runs of the trigger count from the next write on, and under Replace
	// the copies of the slot runs it deleted still count in this write.
	if tc.policy == v1alpha1.ConcurrencyForbid && got.Status.Active != 2 {
		t.Errorf("status.active = %d, want 2", got.Status.Active)
	}

	// The event reports what the trigger created: 0 when every node was busy.
	requireEvents(t, r.Recorder, fmt.Sprintf(
		"Normal Triggered Created %d run(s) across 2 target node(s) through the %s annotation",
		tc.wantCreated, v1alpha1.AnnotationTrigger))

	// The schedule stays aligned and a second reconcile creates nothing: the
	// slot is scheduled and the nonce consumed.
	requireRequeueWithin(t, reconcileOK(t, ctx, r, req("ns", "t")), 55*time.Minute, time.Hour)
	if names := requireRuns(t, c, "ns", len(want)); !slices.Equal(names, want) {
		t.Errorf("the second reconcile changed the runs: %v, want %v", names, want)
	}
	requireEvents(t, r.Recorder)
}
