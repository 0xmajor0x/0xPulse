//go:build integration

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

package integration

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// TestANodeTestCreatedLaterDoesNotInheritAnOrphanRun proves on the real API
// server what the unit tests pin on the fake client: a run refused with
// Error/TestNotFound is the history of no NodeTest (#109). A manual CheckRun
// that names a NodeTest which does not exist is refused at dispatch without
// an owner; a NodeTest created later under the same name must not inherit the
// run into status.nodes[] or its summary, must not adopt it, and the
// NodeHealth of the node must not count it as the verdict of the test.
// Against a manager of main the entry of the node in status.nodes[] reads
// Error with the message of the orphan (the assertion on state.Verdict and
// the one on summary.error fail there), the NodeHealth carries the check with
// verdict Error, and the run gets the new test as its owner on the next
// reconcile.
func TestANodeTestCreatedLaterDoesNotInheritAnOrphanRun(t *testing.T) {
	ctx := context.Background()
	w1 := workerWithoutManager(t, readyWorkerNodes(t))
	const test = "orphan-test"
	const runName = "orphan-run"

	runObj := &nodehealthv1alpha1.CheckRun{ObjectMeta: metav1.ObjectMeta{Name: runName, Namespace: testNamespace}}
	testObj := &nodehealthv1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{Name: test, Namespace: testNamespace}}
	pluginObj := &nodehealthv1alpha1.Plugin{ObjectMeta: metav1.ObjectMeta{Name: test, Namespace: testNamespace}}
	t.Cleanup(func() {
		_ = k8sClient.Delete(ctx, runObj)
		_ = k8sClient.Delete(ctx, testObj)
		_ = k8sClient.Delete(ctx, pluginObj)
	})

	// A manual run whose NodeTest does not exist. No Plugin is needed yet:
	// the dispatcher refuses the run before it looks for one.
	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: runName},
		Spec:       nodehealthv1alpha1.CheckRunSpec{Test: test, Node: w1},
	})
	refused := waitForRunFinal(t, runName, defaultWaitTimeout)
	if refused.Status.Phase != nodehealthv1alpha1.CheckRunError || refused.Status.Reason != engine.ReasonTestNotFound {
		t.Fatalf("the manual run without a NodeTest: %s/%s (message %q), want Error/%s",
			refused.Status.Phase, refused.Status.Reason, refused.Status.Message, engine.ReasonTestNotFound)
	}

	// The Plugin and the test under the same name appear afterwards. Nothing
	// schedules while the scenario runs: the first cron slot of @every 1h is
	// an hour away and deferFirstRun keeps the immediate run away.
	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: test},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{`echo '{"status":"Pass","summary":"ok","metrics":{"up":1}}'`},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: test},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:              test,
			Schedule:            "@every 1h",
			DeferFirstRun:       true,
			IncludeControlPlane: boolPtr(false),
			NodeSelector:        map[string]string{"kubernetes.io/hostname": w1},
		},
	})
	// The barrier: a reconcile that saw the new generation has derived the
	// node states from the history the engine retains, the orphan included.
	waitForReconcileAfter(t, test, func(nt *nodehealthv1alpha1.NodeTest) {
		nt.Spec.Schedule = "@every 2h"
	})

	var nt nodehealthv1alpha1.NodeTest
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: test}, &nt); err != nil {
		t.Fatalf("getting NodeTest %s: %v", test, err)
	}
	var entries int
	var state nodehealthv1alpha1.NodeState
	for _, s := range nt.Status.Nodes {
		if s.Name == w1 {
			entries++
			state = s
		}
	}
	if entries != 1 {
		t.Fatalf("status.nodes[] holds %d entries for %s, want exactly one: %+v", entries, w1, nt.Status.Nodes)
	}
	if state.Verdict != "" {
		t.Errorf("verdict of %s = %q (reason %q, summary %q), want empty: the orphan run is the history of no test",
			w1, state.Verdict, state.Reason, state.Summary)
	}
	if state.LastRunTime != nil {
		t.Errorf("lastRunTime of %s = %v, want nil: the orphan run is not a run of the test", w1, state.LastRunTime)
	}
	if nt.Status.Summary.Error != 0 {
		t.Errorf("summary.error = %d, want 0", nt.Status.Summary.Error)
	}

	var fresh nodehealthv1alpha1.CheckRun
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: runName}, &fresh); err != nil {
		t.Fatalf("getting CheckRun %s: %v", runName, err)
	}
	if len(fresh.OwnerReferences) != 0 {
		t.Errorf("ownerReferences of CheckRun %s = %+v, want none: the test created later never adopts the orphan",
			runName, fresh.OwnerReferences)
	}
	if fresh.Status.Phase != nodehealthv1alpha1.CheckRunError || fresh.Status.Reason != engine.ReasonTestNotFound {
		t.Errorf("CheckRun %s is %s/%s, want it still final with Error/%s",
			runName, fresh.Status.Phase, fresh.Status.Reason, engine.ReasonTestNotFound)
	}

	// The NodeHealth of the node derives the check of the test from the
	// finished runs of the node through the same conversion (issue #90), so
	// the orphan decides nothing there either; the wait polls until the
	// aggregation has arrived.
	healthKey := types.NamespacedName{Name: w1}
	var health nodehealthv1alpha1.NodeHealth
	desc := "NodeHealth " + w1 + " to carry the check of NodeTest " + test + " with an empty verdict"
	waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
		if err := k8sClient.Get(ctx, healthKey, &health); err != nil {
			return false, err
		}
		for _, check := range health.Status.Checks {
			if check.Namespace == testNamespace && check.Name == test {
				return check.Verdict == "", nil
			}
		}
		return false, nil
	})
	for _, check := range health.Status.Checks {
		if check.Namespace != testNamespace || check.Name != test {
			continue
		}
		if check.Verdict != "" || check.LastRunTime != nil {
			t.Errorf("NodeHealth %s carries the check of %s with verdict %q (lastRunTime %v), "+
				"want an empty verdict and no last run",
				w1, test, check.Verdict, check.LastRunTime)
		}
	}
}
