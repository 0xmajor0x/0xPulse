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
	"time"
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

// truncateUTF8 carries the byte contract of events: everything the
// reconcilers record through %s passes through it. The cut lands on a rune
// boundary and the marker is appended; the last case pins the branch that
// drops a rune whose last byte is NUL.
func TestTruncateUTF8(t *testing.T) {
	for _, tc := range []struct {
		name     string
		in       string
		maxBytes int
		want     string
	}{
		{"a short message passes through", "Image changed", 100, "Image changed"},
		{"a message at the limit passes through", "hello", 5, "hello"},
		{"an ascii message is cut and marked", "hello world", 8, "hello wo..."},
		{"a multibyte message is cut at a rune boundary", "日日日日", 5, "日..."},
		{"a nul at the cut loses its rune", "a\x00b", 2, "a..."},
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

// The two events whose message is built from data the controller does not
// control keep the byte contract of events: the message passes through
// truncateUTF8(msg, 1000), the way record does it for the events
// transitionsOf computed.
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
// engine did not build. The failing state the action is collected from is
// derived from a finished failed run, the way the NodeHealth derives the
// state of a node from the runs of the node.
func TestInvalidActionStaysWithinTheByteContract(t *testing.T) {
	ctx := context.Background()
	at := time.Now().Add(-time.Minute)

	t.Run("an invalid action with long fields is cut", func(t *testing.T) {
		test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
			test.Spec.Actions.Taint = &v1alpha1.TaintAction{
				Key:   "nodehealth.io/oversized",
				Value: strings.Repeat("a", 1200),
			}
		})
		c := newClient(t, node("n1", nil), test, failedRun("ns", "t", "n1", "t.n1.r1", at))
		r := newNodeHealthReconciler(c)

		expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, nil)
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
		c := newClient(t, node("n1", nil), test, failedRun("ns", "t", "n1", "t.n1.r1", at))
		r := newNodeHealthReconciler(c)

		expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, nil)
		want := fmt.Sprintf("taint %s has invalid value %q: %s", key, value, strings.Join(validation.IsValidLabelValue(value), "; "))
		if msg := onlyEventMessage(t, r.Recorder); msg != want {
			t.Errorf("message = %q, want %q", msg, want)
		}
	})
}
