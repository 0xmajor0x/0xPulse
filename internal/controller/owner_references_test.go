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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// TestOwnerReferencesDoNotBlockOwnerDeletion pins the one thing the three
// sites that set a controller reference have in common: the reference carries
// blockOwnerDeletion=false. The default of
// controllerutil.SetControllerReference sets the field to true, and under the
// OwnerReferencesPermissionEnforcement admission plugin (on by default on
// OpenShift) an owner reference that blocks deletion demands the update verb
// on the finalizers subresource of the owner, which the generated role does
// not grant. The three sites are the run a slot creates, the run the adoption
// patches and the plugin Pod of a running run.
func TestOwnerReferencesDoNotBlockOwnerDeletion(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		owner string
		shape func(t *testing.T, ctx context.Context) client.Object
	}{
		{
			name:  "the run a slot creates",
			owner: "NodeTest",
			shape: func(t *testing.T, ctx context.Context) client.Object {
				t.Helper()
				c := newClient(t, node("w1", map[string]string{"role": "worker"}), echoPlugin("ns"),
					newTest("ns", "t", func(test *v1alpha1.NodeTest) {
						test.Spec.NodeSelector = map[string]string{"role": "worker"}
					}))
				r := newNodeTestReconciler(c)
				key := client.ObjectKey{Namespace: "ns", Name: "t"}
				if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				runs := listRuns(t, c, "ns")
				if len(runs) != 1 {
					t.Fatalf("got %d CheckRuns, want the one run of the slot: %+v", len(runs), runs)
				}
				return &runs[0]
			},
		},
		{
			name:  "the run the adoption patches",
			owner: "NodeTest",
			shape: func(t *testing.T, ctx context.Context) client.Object {
				t.Helper()
				test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) })
				test.UID = "test-uid"
				c := newClient(t, node("w1", nil), echoPlugin("ns"), test, manualRun("probe", "w1", v1alpha1.TriggerManual))
				r := newRunReconciler(c, passLine, nil)
				key := client.ObjectKey{Namespace: "ns", Name: "probe"}
				if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				return fetch(t, ctx, c, key, &v1alpha1.CheckRun{})
			},
		},
		{
			name:  "the pod of a running run",
			owner: "CheckRun",
			shape: func(t *testing.T, ctx context.Context) client.Object {
				t.Helper()
				test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) })
				test.UID = "test-uid"
				c := newClient(t, node("w1", nil), echoPlugin("ns"), test, manualRun("probe", "w1", v1alpha1.TriggerManual))
				r := newRunReconciler(c, passLine, nil)
				key := client.ObjectKey{Namespace: "ns", Name: "probe"}
				if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				pods := requirePods(t, ctx, c, "ns", 1)
				return &pods[0]
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj := tc.shape(t, ctx)
			ref := metav1.GetControllerOf(obj)
			if ref == nil {
				t.Fatalf("%s has no controller owner reference: %+v", obj.GetName(), obj.GetOwnerReferences())
			}
			if ref.Kind != tc.owner {
				t.Errorf("controller owner kind = %s, want %s", ref.Kind, tc.owner)
			}
			if ref.BlockOwnerDeletion == nil || *ref.BlockOwnerDeletion {
				got := "true"
				if ref.BlockOwnerDeletion == nil {
					got = "not set"
				}
				t.Errorf("the controller owner reference of %s sets blockOwnerDeletion to %s, want an explicit false: "+
					"under OwnerReferencesPermissionEnforcement the write would be Forbidden",
					obj.GetName(), got)
			}
		})
	}
}
