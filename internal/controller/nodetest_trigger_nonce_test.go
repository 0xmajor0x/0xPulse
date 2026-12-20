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
	"strings"
	"testing"
	"unicode/utf8"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// The message of the TriggerRejected event goes through truncateUTF8 like
// every event message. The refusal text is fixed and far below the contract,
// so the table pins the pass-through at the limit and the cut at smaller
// limits, where the message stays valid UTF-8 and is marked as truncated.
func TestTriggerRejectedMessageIsCutLikeEveryMessage(t *testing.T) {
	msg := "the nodehealth.io/trigger annotation is 129 bytes long, at most 128 are taken"
	for _, tc := range []struct {
		name     string
		in       string
		maxBytes int
		want     string
	}{
		{"the refusal message passes the contract unchanged", msg, 1000, msg},
		{"a cut at a smaller limit is marked", msg, 20, "the nodehealth.io/tr..."},
		{"a multibyte cut stays valid utf-8", "nonce 日日日", 8, "nonce ..."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := truncateUTF8(tc.in, tc.maxBytes)
			if got != tc.want {
				t.Errorf("truncateUTF8(%q, %d) = %q, want %q", tc.in, tc.maxBytes, got, tc.want)
			}
			if !utf8.ValidString(got) {
				t.Errorf("truncateUTF8(%q, %d) = %q, which is not valid UTF-8", tc.in, tc.maxBytes, got)
			}
		})
	}
}

// A trigger nonce longer than engine.MaxTriggerNonceBytes is refused in the
// reconcile, before anything is created: no run, status.lastTrigger stays
// as it was, the Ready condition says why, and one Warning event records
// the refusal. The test keeps scheduling its slots; only the trigger is
// refused. The cap counts bytes, not characters.
func TestNodeTestTriggerNonceIsCapped(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name            string
		nonce           string
		muteEvents      bool
		wantRuns        int
		wantReadyStatus metav1.ConditionStatus
		wantReadyReason string
		wantMessage     string
		wantLastTrigger string
		wantEvent       string
		wantScheduling  bool
	}{
		{
			name:            "a nonce of 128 bytes fires one run per node",
			nonce:           strings.Repeat("n", 128),
			wantRuns:        1,
			wantReadyStatus: metav1.ConditionTrue,
			wantReadyReason: ReasonReady,
			wantMessage:     "runs are scheduled",
			wantLastTrigger: strings.Repeat("n", 128),
			wantEvent:       `Normal Triggered Created 1 run(s) across 1 target node(s) through the nodehealth.io/trigger annotation`,
		},
		{
			name:            "a nonce of 129 bytes is refused before anything is created",
			nonce:           strings.Repeat("n", 129),
			wantReadyStatus: metav1.ConditionFalse,
			wantReadyReason: ReasonInvalidTrigger,
			wantMessage:     "the nodehealth.io/trigger annotation is 129 bytes long, at most 128 are taken",
			wantLastTrigger: "",
			wantEvent:       `Warning TriggerRejected the nodehealth.io/trigger annotation is 129 bytes long, at most 128 are taken`,
			wantScheduling:  true,
		},
		{
			// 43 runes of three bytes are 129 bytes.
			name:            "a multibyte nonce is counted in bytes",
			nonce:           strings.Repeat("日", 43),
			wantReadyStatus: metav1.ConditionFalse,
			wantReadyReason: ReasonInvalidTrigger,
			wantMessage:     "the nodehealth.io/trigger annotation is 129 bytes long, at most 128 are taken",
			wantLastTrigger: "",
			wantEvent:       `Warning TriggerRejected the nodehealth.io/trigger annotation is 129 bytes long, at most 128 are taken`,
			wantScheduling:  true,
		},
		{
			name:            "the refusal is silent when the test disables its events",
			nonce:           strings.Repeat("n", 129),
			muteEvents:      true,
			wantReadyStatus: metav1.ConditionFalse,
			wantReadyReason: ReasonInvalidTrigger,
			wantMessage:     "the nodehealth.io/trigger annotation is 129 bytes long, at most 128 are taken",
			wantLastTrigger: "",
			wantScheduling:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
				test.Spec.DeferFirstRun = true
				test.Spec.Actions.DisableEvents = tc.muteEvents
			})
			test.Annotations = map[string]string{v1alpha1.AnnotationTrigger: tc.nonce}
			c := newClient(t, node("w1", nil), echoPlugin("ns"), test)
			r := &NodeTestReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(64)}
			key := types.NamespacedName{Namespace: "ns", Name: "t"}

			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			runs := listRuns(t, c, "ns")
			if len(runs) != tc.wantRuns {
				t.Fatalf("%d run(s) after the trigger, want %d", len(runs), tc.wantRuns)
			}
			for _, run := range runs {
				if got := run.Annotations[v1alpha1.AnnotationTrigger]; got != tc.nonce {
					t.Errorf("the trigger run carries the annotation %q, want the nonce it was fired with", got)
				}
			}
			got := fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
			if got.Status.LastTrigger != tc.wantLastTrigger {
				t.Errorf("status.lastTrigger = %q, want %q", got.Status.LastTrigger, tc.wantLastTrigger)
			}
			ready := findCondition(t, got.Status.Conditions, ConditionReady)
			if ready.Status != tc.wantReadyStatus || ready.Reason != tc.wantReadyReason || ready.Message != tc.wantMessage {
				t.Errorf("Ready condition = %s/%s %q, want %s/%s %q",
					ready.Status, ready.Reason, ready.Message, tc.wantReadyStatus, tc.wantReadyReason, tc.wantMessage)
			}
			if tc.wantScheduling && got.Status.NextScheduleTime == nil {
				t.Error("status.nextScheduleTime is empty, want the test to keep scheduling its slots")
			}
			if tc.wantEvent != "" {
				requireEvents(t, r.Recorder, tc.wantEvent)
			} else {
				requireEvents(t, r.Recorder)
			}
		})
	}

	// The condition clears when a short nonce replaces a refused one: the
	// next reconcile takes the nonce, fires the run and is Ready again.
	t.Run("a short nonce replaces a refused one", func(t *testing.T) {
		test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.DeferFirstRun = true })
		test.Annotations = map[string]string{v1alpha1.AnnotationTrigger: strings.Repeat("n", 129)}
		c := newClient(t, node("w1", nil), echoPlugin("ns"), test)
		r := &NodeTestReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(64)}
		key := types.NamespacedName{Namespace: "ns", Name: "t"}

		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		stored := fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
		ready := findCondition(t, stored.Status.Conditions, ConditionReady)
		if ready.Status != metav1.ConditionFalse || ready.Reason != ReasonInvalidTrigger {
			t.Fatalf("after the refusal: Ready = %s/%s, want False/%s", ready.Status, ready.Reason, ReasonInvalidTrigger)
		}

		stored.Annotations[v1alpha1.AnnotationTrigger] = "nonce-short"
		if err := c.Update(ctx, stored); err != nil {
			t.Fatalf("replacing the nonce: %v", err)
		}
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		runs := listRuns(t, c, "ns")
		if len(runs) != 1 || runs[0].Annotations[v1alpha1.AnnotationTrigger] != "nonce-short" {
			t.Fatalf("the short nonce did not fire the run it was replaced with: %+v", runs)
		}
		got := fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
		if got.Status.LastTrigger != "nonce-short" {
			t.Errorf("status.lastTrigger = %q, want nonce-short", got.Status.LastTrigger)
		}
		ready = findCondition(t, got.Status.Conditions, ConditionReady)
		if ready.Status != metav1.ConditionTrue || ready.Reason != ReasonReady {
			t.Errorf("after the short nonce: Ready = %s/%s, want True/%s", ready.Status, ready.Reason, ReasonReady)
		}
		events := recorded(t, r.Recorder)
		if len(events) != 2 {
			t.Fatalf("events = %q, want the refusal and the trigger", events)
		}
		if !strings.Contains(events[0], "Warning TriggerRejected") || !strings.Contains(events[1], "Normal Triggered") {
			t.Errorf("events = %q, want TriggerRejected first and Triggered second", events)
		}
	})
}
