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

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

func TestNodeTestExpectationsRespectsPluginOutputKind(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name       string
		outputs    []v1alpha1.PluginOutput
		wantStatus metav1.ConditionStatus
		wantReason string
		wantSubstr string
	}{
		{
			name:       "detail output is not a declared metric",
			outputs:    []v1alpha1.PluginOutput{{Name: "foo", Kind: "detail"}},
			wantStatus: metav1.ConditionFalse,
			wantReason: ReasonUndeclaredMetric,
			wantSubstr: "foo (declared as detail)",
		},
		{
			name:       "explicit metric output is accepted",
			outputs:    []v1alpha1.PluginOutput{{Name: "foo", Kind: "metric"}},
			wantStatus: metav1.ConditionTrue,
			wantReason: ReasonMetricsDeclared,
		},
		{
			name:       "empty kind defaults to metric",
			outputs:    []v1alpha1.PluginOutput{{Name: "foo", Kind: ""}},
			wantStatus: metav1.ConditionTrue,
			wantReason: ReasonMetricsDeclared,
		},
		{
			name:       "plugin with no declared outputs skips check",
			outputs:    nil,
			wantStatus: metav1.ConditionTrue,
			wantReason: ReasonMetricsDeclared,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plugin := &v1alpha1.Plugin{
				ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"},
				Spec: v1alpha1.PluginSpec{
					Pod:     v1alpha1.PluginPod{Image: "example.com/p:v1"},
					Outputs: tc.outputs,
				},
			}
			nt := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
				test.Spec.Plugin = "p"
				test.Spec.Expect = []v1alpha1.Expectation{{Metric: "foo"}}
			})
			c := newClient(t, node("n1", nil), plugin, nt)
			r := &NodeTestReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(8)}
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "t"}}); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			var got v1alpha1.NodeTest
			if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "t"}, &got); err != nil {
				t.Fatalf("Get(NodeTest) error = %v", err)
			}
			cond := meta.FindStatusCondition(got.Status.Conditions, ConditionExpectations)
			if cond == nil {
				t.Fatal("Expectations condition missing")
			}
			if cond.Status != tc.wantStatus || cond.Reason != tc.wantReason {
				t.Errorf("Expectations = (%s, %s, %q), want (%s, %s)", cond.Status, cond.Reason, cond.Message, tc.wantStatus, tc.wantReason)
			}
			if tc.wantSubstr != "" && !strings.Contains(cond.Message, tc.wantSubstr) {
				t.Errorf("Expectations.Message = %q, want substring %q", cond.Message, tc.wantSubstr)
			}
		})
	}
}
