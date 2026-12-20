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

func eventMessage(raw string) string {
	// FakeRecorder formats events as "<type> <reason> <message>".
	parts := strings.SplitN(raw, " ", 3)
	if len(parts) < 3 {
		return raw
	}
	return parts[2]
}

func TestEventMessagesTruncatedToContractLimit(t *testing.T) {
	ctx := context.Background()

	t.Run("PluginUpdated with two 512-byte image names is truncated to <=1003 bytes", func(t *testing.T) {
		oldImg := "registry.example.com/" + strings.Repeat("a", 491)
		newImg := "registry.example.com/" + strings.Repeat("b", 491)
		plugin := &v1alpha1.Plugin{
			ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"},
			Spec:       v1alpha1.PluginSpec{Pod: v1alpha1.PluginPod{Image: newImg}},
			Status:     v1alpha1.PluginStatus{Image: oldImg},
		}
		c := newClient(t, plugin)
		rec := record.NewFakeRecorder(8)
		r := &PluginReconciler{Client: c, Recorder: rec}
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "p"}}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		select {
		case raw := <-rec.Events:
			msg := eventMessage(raw)
			if len(msg) > 1003 {
				t.Errorf("PluginUpdated message length = %d, want <= 1003", len(msg))
			}
			if !utf8.ValidString(msg) {
				t.Errorf("PluginUpdated message is not valid UTF-8")
			}
		default:
			t.Fatal("expected PluginUpdated event, got none")
		}
	})

	t.Run("PluginUpdated with multibyte image name cuts on a valid UTF-8 rune boundary", func(t *testing.T) {
		oldImg := "registry.example.com/" + strings.Repeat("a", 491)
		newImg := "registry.example.com/" + strings.Repeat("é", 245)
		plugin := &v1alpha1.Plugin{
			ObjectMeta: metav1.ObjectMeta{Name: "p-utf8", Namespace: "ns"},
			Spec:       v1alpha1.PluginSpec{Pod: v1alpha1.PluginPod{Image: newImg}},
			Status:     v1alpha1.PluginStatus{Image: oldImg},
		}
		c := newClient(t, plugin)
		rec := record.NewFakeRecorder(8)
		r := &PluginReconciler{Client: c, Recorder: rec}
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "p-utf8"}}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		select {
		case raw := <-rec.Events:
			msg := eventMessage(raw)
			if len(msg) > 1003 {
				t.Errorf("PluginUpdated UTF-8 message length = %d, want <= 1003", len(msg))
			}
			if !utf8.ValidString(msg) {
				t.Errorf("PluginUpdated UTF-8 message is not valid UTF-8")
			}
		default:
			t.Fatal("expected PluginUpdated event, got none")
		}
	})

	t.Run("InvalidAction with oversized fields is truncated to <=1003 bytes", func(t *testing.T) {
		longKey := "bad key " + strings.Repeat("k", 600)
		longVal := "bad val " + strings.Repeat("v", 600)
		test := newTest("ns", "t-long", func(nt *v1alpha1.NodeTest) {
			nt.Spec.Actions.Label = &v1alpha1.LabelAction{Key: longKey, Value: longVal}
		})
		test.Status.Nodes = []v1alpha1.NodeState{{Name: "n1", Verdict: v1alpha1.VerdictFail, Failing: true}}
		c := newClient(t, node("n1", nil), test)
		rec := record.NewFakeRecorder(16)
		r := &NodeHealthReconciler{Client: c, Scheme: testScheme(), Recorder: rec}
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "n1"}}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		found := false
		for len(rec.Events) > 0 {
			raw := <-rec.Events
			if !strings.Contains(raw, "InvalidAction") {
				continue
			}
			found = true
			msg := eventMessage(raw)
			if len(msg) > 1003 {
				t.Errorf("InvalidAction message length = %d, want <= 1003", len(msg))
			}
			if !utf8.ValidString(msg) {
				t.Errorf("InvalidAction message is not valid UTF-8")
			}
		}
		if !found {
			t.Fatal("expected InvalidAction event, got none")
		}
	})
}
