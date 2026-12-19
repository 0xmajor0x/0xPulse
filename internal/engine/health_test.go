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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

func TestAssessHealth(t *testing.T) {
	cases := map[string]struct {
		ready                            bool
		passing, failing, errored, tests int32
		want                             v1alpha1.Health
		wantReason                       string
	}{
		"nothing evaluated":              {true, 0, 0, 0, 2, v1alpha1.HealthUnknown, ReasonNotEvaluated},
		"no tests":                       {true, 0, 0, 0, 0, v1alpha1.HealthUnknown, ReasonNoTests},
		"all passing":                    {true, 3, 0, 0, 3, v1alpha1.HealthHealthy, ReasonAllPassing},
		"some failing":                   {true, 2, 1, 0, 3, v1alpha1.HealthDegraded, ReasonFailingTests},
		"some erroring":                  {true, 2, 0, 1, 3, v1alpha1.HealthDegraded, ReasonTestErrors},
		"nothing passing, tests failing": {true, 0, 2, 0, 2, v1alpha1.HealthUnhealthy, ReasonFailingTests},
		"only errors":                    {true, 0, 0, 2, 2, v1alpha1.HealthUnknown, ReasonTestErrors},
		"tests pass but the kubelet is not ready": {false, 2, 0, 0, 2, v1alpha1.HealthUnhealthy, ReasonNodeNotReady},
	}
	for name, tc := range cases {
		health, reason, message := AssessHealth(tc.ready, tc.passing, tc.failing, tc.errored, tc.tests)
		if health != tc.want || reason != tc.wantReason || message == "" {
			t.Errorf("%s: AssessHealth() = %s/%s/%q, want %s/%s", name, health, reason, message, tc.want, tc.wantReason)
		}
	}
}

func TestKubeletState(t *testing.T) {
	node := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n1"},
		Spec:       corev1.NodeSpec{Unschedulable: true, Taints: []corev1.Taint{{Key: "a"}, {Key: "b"}}},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse},
			{Type: corev1.NodeDiskPressure, Status: corev1.ConditionUnknown},
		}},
	}
	got := KubeletState(&node)
	want := v1alpha1.NodeKubeletState{Ready: true, Unschedulable: true, Taints: 2, Conditions: []string{"DiskPressure=Unknown"}}
	// A False condition of a pressure type is healthy and not reported.
	if got.Ready != want.Ready || got.Unschedulable != want.Unschedulable || got.Taints != want.Taints || strings.Join(got.Conditions, ",") != strings.Join(want.Conditions, ",") {
		t.Errorf("KubeletState() = %+v, want %+v", got, want)
	}
}

func nodeWith(taints []corev1.Taint, labels map[string]string) *corev1.Node {
	if labels == nil {
		labels = map[string]string{"kubernetes.io/hostname": "n1"}
	}
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: labels}, Spec: corev1.NodeSpec{Taints: taints}}
}

func taintAction(key, value, effect string) *v1alpha1.TaintAction {
	return &v1alpha1.TaintAction{Key: key, Value: value, Effect: effect}
}

func TestPlanNode(t *testing.T) {
	foreign := corev1.Taint{Key: "dedicated", Value: "gpu", Effect: corev1.TaintEffectNoSchedule}
	stale := corev1.Taint{Key: "nodehealth.io/old", Effect: corev1.TaintEffectNoSchedule}
	node := nodeWith([]corev1.Taint{foreign, stale}, map[string]string{
		"kubernetes.io/hostname": "n1", "nodehealth.io/old": "x", "team": "infra",
	})

	var empty NodePlan
	taints, labels, changed := PlanNode(node, empty)
	if !changed {
		t.Fatal("stale engine taints and labels must be reported as a change")
	}
	if len(taints) != 1 || taints[0].Key != "dedicated" {
		t.Errorf("taints = %+v, want only the foreign one", taints)
	}
	if _, ok := labels["nodehealth.io/old"]; ok || labels["team"] != "infra" {
		t.Errorf("labels = %v, want the engine's own removed and foreign ones kept", labels)
	}

	plan := NodePlan{}
	plan.AddAction(v1alpha1.Actions{Taint: taintAction("nodehealth.io/unhealthy", "a", "NoSchedule")}, "ns", "test")
	taints, labels, changed = PlanNode(nodeWith([]corev1.Taint{foreign}, nil), plan)
	if !changed || len(taints) != 2 {
		t.Fatalf("planned taints not applied: %+v changed=%t", taints, changed)
	}
	// Applying the plan again on the resulting node is a no-op.
	after := nodeWith(taints, labels)
	if _, _, changed := PlanNode(after, plan); changed {
		t.Error("PlanNode() must be idempotent")
	}
	// Removing the plan removes the engine taint and nothing else.
	taints, _, _ = PlanNode(after, empty)
	if len(taints) != 1 || taints[0].Key != "dedicated" {
		t.Errorf("recovery left taints behind: %+v", taints)
	}
}

func TestAddActionDefaultsAndCollapses(t *testing.T) {
	long := strings.Repeat("x", 80)
	var plan NodePlan
	plan.AddAction(v1alpha1.Actions{Taint: &v1alpha1.TaintAction{Key: "nodehealth.io/a"}, Label: &v1alpha1.LabelAction{Key: "nodehealth.io/l"}}, "ns", long)
	plan.AddAction(v1alpha1.Actions{Taint: &v1alpha1.TaintAction{Key: "nodehealth.io/a", Effect: "NoSchedule"}}, "ns", "other")
	plan.AddAction(v1alpha1.Actions{Taint: &v1alpha1.TaintAction{Key: "nodehealth.io/a", Effect: "NoExecute"}}, "ns", "other")

	if len(plan.Taints) != 2 {
		t.Fatalf("two tests with the same key and effect must collapse, got %+v", plan.Taints)
	}
	if plan.Taints[0].Effect != corev1.TaintEffectNoSchedule || len(plan.Taints[0].Value) > 63 || !strings.HasPrefix(plan.Taints[0].Value, "ns."+long[:40]) {
		t.Errorf("default taint value/effect wrong: %+v", plan.Taints[0])
	}
	if plan.Taints[1].Effect != corev1.TaintEffectNoExecute || plan.Taints[1].Value != "ns.other" {
		t.Errorf("a different effect is a different taint: %+v", plan.Taints)
	}
	if plan.Labels["nodehealth.io/l"] != DefaultLabelValue {
		t.Errorf("label default = %q", plan.Labels["nodehealth.io/l"])
	}
}
