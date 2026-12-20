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
	"strings"
	"testing"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// onlyEventMessage returns the message of the single event waiting on the
// recorder, with the "Type Reason " prefix of the FakeRecorder removed.
func onlyEventMessage(t *testing.T, recorder record.EventRecorder) string {
	t.Helper()
	events := recorded(t, recorder)
	if len(events) != 1 {
		t.Fatalf("events = %q, want exactly one", events)
	}
	parts := strings.SplitN(events[0], " ", 3)
	if len(parts) != 3 {
		t.Fatalf("event %q carries no message", events[0])
	}
	return parts[2]
}

// The two events whose message is built from data the controller does not
// control keep the byte contract of events: the message passes through
// truncateUTF8(msg, 1000), the way record and emitTransitions do it.
func TestPluginUpdatedStaysWithinTheByteContract(t *testing.T) {
	ctx := context.Background()

	t.Run("two image names of 512 bytes are cut", func(t *testing.T) {
		plugin := echoPlugin("ns")
		plugin.Status.Image = strings.Repeat("a", 512)
		plugin.Spec.Pod.Image = strings.Repeat("b", 512)
		c := newClient(t, plugin)
		r := &PluginReconciler{Client: c, Recorder: record.NewFakeRecorder(8)}

		expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
		msg := onlyEventMessage(t, r.Recorder)
		if len(msg) > 1003 {
			t.Errorf("message is %d bytes, want at most 1003", len(msg))
		}
		if !strings.HasSuffix(msg, "...") {
			t.Errorf("message %q is not marked as truncated", msg)
		}
	})

	t.Run("a multibyte image name is cut on a rune boundary", func(t *testing.T) {
		plugin := echoPlugin("ns")
		plugin.Status.Image = strings.Repeat("日", 342)   // 1026 bytes
		plugin.Spec.Pod.Image = strings.Repeat("é", 512) // 1024 bytes
		c := newClient(t, plugin)
		r := &PluginReconciler{Client: c, Recorder: record.NewFakeRecorder(8)}

		expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
		msg := onlyEventMessage(t, r.Recorder)
		if len(msg) > 1003 {
			t.Errorf("message is %d bytes, want at most 1003", len(msg))
		}
		if !utf8.ValidString(msg) {
			t.Errorf("message is not valid UTF-8: %q", msg)
		}
		if !strings.HasSuffix(msg, "...") {
			t.Errorf("message %q is not marked as truncated", msg)
		}
	})

	t.Run("ordinary names are recorded unchanged", func(t *testing.T) {
		plugin := echoPlugin("ns")
		plugin.Status.Image = "busybox:1.35"
		c := newClient(t, plugin)
		r := &PluginReconciler{Client: c, Recorder: record.NewFakeRecorder(8)}

		expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
		requireEvents(t, r.Recorder, `Normal PluginUpdated Image changed from "busybox:1.35" to "busybox:1.36"; the next CheckRun uses the new one`)
	})
}

// The InvalidAction event passes the message of an invalid action through
// truncateUTF8 as well, although the CRD bounds the fields of an action
// today (NHE-02): the message is an unbounded pass-through of a string the
// engine did not build.
func TestInvalidActionStaysWithinTheByteContract(t *testing.T) {
	ctx := context.Background()

	t.Run("an invalid action with long fields is cut", func(t *testing.T) {
		test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
			test.Spec.Actions.Taint = &v1alpha1.TaintAction{
				Key:   "nodehealth.io/oversized",
				Value: strings.Repeat("a", 1200),
			}
		})
		test.Status.Nodes = []v1alpha1.NodeState{{Name: "n1", Verdict: v1alpha1.VerdictFail, Failing: true}}
		c := newClient(t, node("n1", nil), test)
		r := &NodeHealthReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(8)}

		if _, err := r.Reconcile(ctx, req("", "n1")); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		msg := onlyEventMessage(t, r.Recorder)
		if len(msg) > 1003 {
			t.Errorf("message is %d bytes, want at most 1003", len(msg))
		}
		if !strings.HasSuffix(msg, "...") {
			t.Errorf("message %q is not marked as truncated", msg)
		}
	})

	t.Run("an ordinary invalid value is recorded unchanged", func(t *testing.T) {
		const key = "nodehealth.io/oversized"
		value := strings.Repeat("a", 64)
		test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
			test.Spec.Actions.Taint = &v1alpha1.TaintAction{Key: key, Value: value}
		})
		test.Status.Nodes = []v1alpha1.NodeState{{Name: "n1", Verdict: v1alpha1.VerdictFail, Failing: true}}
		c := newClient(t, node("n1", nil), test)
		r := &NodeHealthReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(8)}

		if _, err := r.Reconcile(ctx, req("", "n1")); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		want := fmt.Sprintf("taint %s has invalid value %q: %s", key, value, strings.Join(validation.IsValidLabelValue(value), "; "))
		if msg := onlyEventMessage(t, r.Recorder); msg != want {
			t.Errorf("message = %q, want %q", msg, want)
		}
	})
}
