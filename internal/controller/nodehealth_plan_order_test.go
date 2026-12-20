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
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// reversingClient wraps c so that the list of NodeTests comes back in the
// opposite order. The informer cache iterates a map, so two lists can answer
// in two different orders; the wrapper makes that second order deterministic
// for the test.
func reversingClient(c client.Client) client.WithWatch {
	return intercepting(c, interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := cl.List(ctx, list, opts...); err != nil {
				return err
			}
			if tests, ok := list.(*v1alpha1.NodeTestList); ok {
				slices.Reverse(tests.Items)
			}
			return nil
		},
	})
}

// The action plan of a node must not depend on the order the informer cache
// answers the NodeTest list in (issue #121): AddAction keeps the first
// action per key, so two failing tests that claim the same taint key or the
// same label key would put a different value on the node from one reconcile
// to the next, wake the whole engine through the node fingerprint (T18) and
// flip the InvalidAction events with it.
//
// Actions has two slots per test (a taint and a label), and a test whose
// action is invalid loses that slot, so three failing tests cover the
// scenario: alpha and beta share the taint key under their default values,
// alpha and gamma share the label key with different valid values, and beta
// and gamma each carry one invalid action, which gives the two InvalidAction
// events an order that follows the list.
func TestNodeHealthPlanFollowsTheNamespaceAndNameOfTheTests(t *testing.T) {
	ctx := context.Background()
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	alpha := newTest("ns-a", "alpha", func(test *v1alpha1.NodeTest) {
		test.Spec.Actions.Taint = &v1alpha1.TaintAction{Key: "nodehealth.io/unhealthy"}
		test.Spec.Actions.Label = &v1alpha1.LabelAction{Key: "nodehealth.io/state", Value: "from-alpha"}
	})
	beta := newTest("ns-b", "beta", func(test *v1alpha1.NodeTest) {
		test.Spec.Actions.Taint = &v1alpha1.TaintAction{Key: "nodehealth.io/unhealthy"}
		test.Spec.Actions.Label = &v1alpha1.LabelAction{Key: "nodehealth.io/state", Value: "from beta"}
	})
	gamma := newTest("ns-c", "gamma", func(test *v1alpha1.NodeTest) {
		test.Spec.Actions.Taint = &v1alpha1.TaintAction{Key: "nodehealth.io/broken", Value: "not a taint value"}
		test.Spec.Actions.Label = &v1alpha1.LabelAction{Key: "nodehealth.io/state", Value: "from-beta"}
	})
	counting, w := trackWrites(newClient(t, node("n1", nil), alpha, beta, gamma,
		failedRun("ns-a", "alpha", "n1", "alpha.n1.r1", at),
		failedRun("ns-b", "beta", "n1", "beta.n1.r1", at),
		failedRun("ns-c", "gamma", "n1", "gamma.n1.r1", at),
	))
	r := newNodeHealthReconciler(counting)
	key := req("", "n1")

	// Four reconciles in alternating orders: two in whatever order the cache
	// answers with and two in its reverse. After every one of them the
	// lexically first test wins both shared keys, the checks are listed in
	// namespace/name order, the whole failure has cost exactly one patch of
	// the node, and the two invalid actions are reported in the same order.
	for i, reversed := range []bool{false, true, false, true} {
		if reversed {
			r.Client = reversingClient(counting)
		} else {
			r.Client = counting
		}
		expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)

		n := fetch(t, ctx, counting, client.ObjectKey{Name: "n1"}, &corev1.Node{})
		var taint *corev1.Taint
		for j := range n.Spec.Taints {
			if entry := &n.Spec.Taints[j]; entry.Key == "nodehealth.io/unhealthy" && entry.Effect == corev1.TaintEffectNoSchedule {
				taint = entry
			}
		}
		if taint == nil || taint.Value != "ns-a.alpha" {
			t.Errorf("reconcile %d: the shared taint = %+v, want one carrying the default value of ns-a/alpha", i+1, taint)
		}
		if got := n.Labels["nodehealth.io/state"]; got != "from-alpha" {
			t.Errorf("reconcile %d: the shared label = %q, want the value of ns-a/alpha", i+1, got)
		}
		if w.patch != 1 {
			t.Errorf("reconcile %d: %d node patches so far, want 1 for the whole failure", i+1, w.patch)
		}
		health := requireHealth(t, ctx, counting, "n1", v1alpha1.HealthUnhealthy, engine.ReasonFailingTests)
		if got := checks(health); !slices.Equal(got, []string{
			"ns-a/alpha=Fail failing=true",
			"ns-b/beta=Fail failing=true",
			"ns-c/gamma=Fail failing=true",
		}) {
			t.Errorf("reconcile %d: checks = %v, want the three tests in namespace and name order", i+1, got)
		}
	}

	// beta's label is reported before gamma's taint in every reconcile,
	// whatever order the cache answered the list in.
	betaMsg := "Warning InvalidAction label nodehealth.io/state"
	gammaMsg := "Warning InvalidAction taint nodehealth.io/broken"
	want := make([]string, 0, 8)
	for range 4 {
		want = append(want, betaMsg, gammaMsg)
	}
	requireEvents(t, r.Recorder, want...)
}
