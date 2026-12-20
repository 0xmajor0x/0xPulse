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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// A schedule that carries only a timezone prefix made the cron library panic
// inside the first thing the NodeTest reconcile does, and controller-runtime
// turned the panic into an endless retry: no condition, no run, no answer to
// a trigger. The reconcile reports the malformed schedule instead.
func TestNodeTestRejectsTimezonePrefixWithoutExpression(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "tzonly", func(test *v1alpha1.NodeTest) { test.Spec.Schedule = "CRON_TZ=Europe/Moscow" })
	c := newClient(t, node("w1", nil), echoPlugin("ns"), test)
	r := newNodeTestReconciler(c)

	result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "tzonly"}})
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if result != (ctrl.Result{}) {
		t.Errorf("Reconcile() = %+v, want no requeue", result)
	}
	requireRuns(t, c, "ns", 0)
	got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "tzonly"}, &v1alpha1.NodeTest{})
	ready := findCondition(t, got.Status.Conditions, ConditionReady)
	if ready.Status != metav1.ConditionFalse || ready.Reason != ReasonInvalidSchedule || !strings.Contains(ready.Message, "a timezone prefix needs a zone, a space and an expression") {
		t.Errorf("Ready = %s/%s %q, want False/InvalidSchedule about the missing zone, space and expression", ready.Status, ready.Reason, ready.Message)
	}
	if got.Status.NextScheduleTime != nil {
		t.Errorf("NextScheduleTime = %v, want none", got.Status.NextScheduleTime)
	}
}
