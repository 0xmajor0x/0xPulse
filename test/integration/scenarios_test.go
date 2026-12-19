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
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

func int32Ptr(v int32) *int32 { return &v }
func boolPtr(v bool) *bool    { return &v }
func floatPtr(v float64) *float64 {
	return &v
}

// TestDynamicTaintsPluginLifecycle verifies dynamic registration of the Go
// taints plugin, counting across effects, ignoreKeys, countEffects,
// ignoreWellKnown, and live parameter updates without restarting the engine.
func TestDynamicTaintsPluginLifecycle(t *testing.T) {
	ctx := context.Background()
	workers := readyWorkerNodes(t)
	cpNode := controlPlaneNodeName(t)
	// The NoExecute taint below must not land on the node that runs the
	// controller manager: it tolerates no taint and would be evicted.
	targetWorker := workerWithoutManager(t, workers)

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "taints-dyn"},
		Spec: nodehealthv1alpha1.PluginSpec{
			DisplayName: "Taints Dynamic",
			Pod: nodehealthv1alpha1.PluginPod{
				Image:                        taintsImage,
				ServiceAccountName:           "plugin-taints",
				AutomountServiceAccountToken: boolPtr(true),
			},
			Outputs: []nodehealthv1alpha1.PluginOutput{
				{Name: "taints"},
				{Name: "taints_total"},
				{Name: "taints_no_schedule"},
				{Name: "taints_no_execute"},
				{Name: "taints_prefer_no_schedule"},
			},
		},
	})

	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "taints-dyn"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:              "taints-dyn",
			Schedule:            "@every 1h",
			IncludeControlPlane: boolPtr(false),
		},
	})

	// Initial runs on all worker nodes must succeed with 0 taints.
	for _, w := range workers {
		waitUntil(t, defaultWaitTimeout, fmt.Sprintf("initial taints CheckRun on %s to Succeed", w), func() (bool, error) {
			var list nodehealthv1alpha1.CheckRunList
			if err := k8sClient.List(ctx, &list, client.InNamespace(testNamespace), client.MatchingLabels{
				nodehealthv1alpha1.LabelTest: "taints-dyn",
				nodehealthv1alpha1.LabelNode: w,
			}); err != nil {
				return false, err
			}
			for i := range list.Items {
				if list.Items[i].Status.Phase == nodehealthv1alpha1.CheckRunSucceeded {
					return list.Items[i].Status.Result != nil && list.Items[i].Status.Result.Metrics["taints"] == 0, nil
				}
			}
			return false, nil
		})
	}

	// Add two taints (NoSchedule + NoExecute) to targetWorker and clean up unconditionally.
	taintNS := corev1.Taint{Key: "it-nhe", Value: "a", Effect: corev1.TaintEffectNoSchedule}
	taintNE := corev1.Taint{Key: "it-nhe", Value: "b", Effect: corev1.TaintEffectNoExecute}
	taintNode(t, targetWorker, taintNS)
	taintNode(t, targetWorker, taintNE)
	t.Cleanup(func() {
		untaintNode(t, targetWorker, taintNS.Key, taintNS.Effect)
		untaintNode(t, targetWorker, taintNE.Key, taintNE.Effect)
	})

	// Trigger run and inspect counted metrics + finding details.
	triggerTest(t, "taints-dyn", "two-taints")
	r1Name := engine.TriggerRunName("taints-dyn", targetWorker, "two-taints")
	r1 := waitForRunFinal(t, r1Name, defaultWaitTimeout)
	if r1.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded || r1.Status.Result == nil {
		t.Fatalf("run %s: phase=%s reason=%s msg=%s", r1Name, r1.Status.Phase, r1.Status.Reason, r1.Status.Message)
	}
	m := r1.Status.Result.Metrics
	if m["taints"] != 2 || m["taints_total"] != 2 || m["taints_no_schedule"] != 1 || m["taints_no_execute"] != 1 {
		t.Fatalf("unexpected metrics for two taints: %+v", m)
	}
	if len(r1.Status.Result.Details) != 2 {
		t.Fatalf("expected 2 details, got %+v", r1.Status.Result.Details)
	}
	severities := map[string]string{}
	for _, d := range r1.Status.Result.Details {
		severities[d.Value] = d.Severity
	}
	if severities["NoSchedule"] != "warning" || severities["NoExecute"] != "error" {
		t.Fatalf("unexpected detail severities: %+v", severities)
	}

	// Live update params -> ignoreKeys drops both taints while taints_total remains 2.
	updateNodeTest(t, "taints-dyn", func(nt *nodehealthv1alpha1.NodeTest) {
		nt.Spec.Params = &runtime.RawExtension{Raw: []byte(`{"ignoreKeys":["it-nhe"]}`)}
	})
	triggerTest(t, "taints-dyn", "ignore-keys")
	r2 := waitForRunFinal(t, engine.TriggerRunName("taints-dyn", targetWorker, "ignore-keys"), defaultWaitTimeout)
	if r2.Status.Result == nil || r2.Status.Result.Metrics["taints"] != 0 ||
		r2.Status.Result.Metrics["taints_total"] != 2 {
		t.Fatalf("ignoreKeys run: result=%+v reason=%s msg=%s", r2.Status.Result, r2.Status.Reason, r2.Status.Message)
	}

	// Live update params -> countEffects counts only NoExecute.
	updateNodeTest(t, "taints-dyn", func(nt *nodehealthv1alpha1.NodeTest) {
		nt.Spec.Params = &runtime.RawExtension{Raw: []byte(`{"countEffects":["NoExecute"]}`)}
	})
	triggerTest(t, "taints-dyn", "count-noexec")
	r3 := waitForRunFinal(t, engine.TriggerRunName("taints-dyn", targetWorker, "count-noexec"), defaultWaitTimeout)
	if r3.Status.Result == nil || r3.Status.Result.Metrics["taints"] != 1 ||
		r3.Status.Result.Metrics["taints_no_execute"] != 1 ||
		r3.Status.Result.Metrics["taints_no_schedule"] != 0 {
		t.Fatalf("countEffects run: result=%+v reason=%s msg=%s", r3.Status.Result, r3.Status.Reason, r3.Status.Message)
	}

	// Verify ignoreWellKnown on control-plane node via a dedicated NodeTest + manual CheckRun.
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "taints-cp"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:              "taints-dyn",
			Schedule:            "@every 1h",
			DeferFirstRun:       true,
			IncludeControlPlane: boolPtr(false),
			Params:              &runtime.RawExtension{Raw: []byte(`{"ignoreWellKnown":true}`)},
		},
	})
	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: "cp-wellknown"},
		Spec: nodehealthv1alpha1.CheckRunSpec{
			Test:    "taints-cp",
			Node:    cpNode,
			Trigger: nodehealthv1alpha1.TriggerManual,
		},
	})
	rCP := waitForRunFinal(t, "cp-wellknown", defaultWaitTimeout)
	if rCP.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded || rCP.Status.Result == nil {
		t.Fatalf("control-plane run failed: phase=%s reason=%s msg=%s",
			rCP.Status.Phase, rCP.Status.Reason, rCP.Status.Message)
	}
	if rCP.Status.Result.Metrics["taints_total"] < 1 {
		t.Fatalf("expected control-plane node to have at least 1 taint, got %+v", rCP.Status.Result.Metrics)
	}
}

// TestExpectationsThresholdsActionsAndRecovery tests metric expectations,
// failureThreshold=2, successThreshold=2, Node label & taint actions,
// preservation of foreign labels/taints, NodeHealth transitions, and recovery.
func TestExpectationsThresholdsActionsAndRecovery(t *testing.T) {
	ctx := context.Background()
	targetWorker := readyWorkerNodes(t)[0]

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "taints-act"},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:                        taintsImage,
				ServiceAccountName:           "plugin-taints",
				AutomountServiceAccountToken: boolPtr(true),
			},
		},
	})

	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "taints-act"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:           "taints-act",
			Schedule:         "@every 1h",
			DeferFirstRun:    true,
			NodeSelector:     map[string]string{"kubernetes.io/hostname": targetWorker},
			Params:           &runtime.RawExtension{Raw: []byte(`{"ignoreKeys":["nodehealth.io/it-taint"]}`)},
			FailureThreshold: int32Ptr(2),
			SuccessThreshold: int32Ptr(2),
			Expect: []nodehealthv1alpha1.Expectation{{
				Metric: "taints",
				Op:     nodehealthv1alpha1.CompareLe,
				Value:  floatPtr(0),
			}},
			Actions: nodehealthv1alpha1.Actions{
				Label: &nodehealthv1alpha1.LabelAction{
					Key:   "nodehealth.io/it-unhealthy",
					Value: "taints",
				},
				Taint: &nodehealthv1alpha1.TaintAction{
					Key:    "nodehealth.io/it-taint",
					Effect: string(corev1.TaintEffectPreferNoSchedule),
				},
			},
		},
	})

	// Add a foreign label and foreign taint that must never be touched by the engine.
	labelNode(t, targetWorker, "it-nhe-keep", "preserved")
	badTaint := corev1.Taint{Key: "it-nhe-fail", Value: "bad", Effect: corev1.TaintEffectNoSchedule}
	taintNode(t, targetWorker, badTaint)
	t.Cleanup(func() {
		unlabelNode(t, targetWorker, "it-nhe-keep")
		untaintNode(t, targetWorker, badTaint.Key, badTaint.Effect)
		untaintNode(t, targetWorker, "nodehealth.io/it-taint", corev1.TaintEffectPreferNoSchedule)
		unlabelNode(t, targetWorker, "nodehealth.io/it-unhealthy")
	})

	// Trigger #1 -> Fail, but below failureThreshold=2 so actions must NOT apply yet.
	triggerTest(t, "taints-act", "step-1")
	r1 := waitForRunFinal(t, engine.TriggerRunName("taints-act", targetWorker, "step-1"), defaultWaitTimeout)
	if r1.Status.Phase != nodehealthv1alpha1.CheckRunFailed || r1.Status.Reason != engine.ReasonExpectationViolated {
		t.Fatalf("step-1: got %s/%s, want Failed/%s", r1.Status.Phase, r1.Status.Reason, engine.ReasonExpectationViolated)
	}
	assertNodeActionState(t, targetWorker, false, "it-nhe-keep", "preserved")

	// Trigger #2 -> Fail #2 -> failing=true, engine label & taint appear, foreign ones preserved, NodeHealth=Degraded.
	triggerTest(t, "taints-act", "step-2")
	r2 := waitForRunFinal(t, engine.TriggerRunName("taints-act", targetWorker, "step-2"), defaultWaitTimeout)
	if r2.Status.Phase != nodehealthv1alpha1.CheckRunFailed {
		t.Fatalf("step-2: got %s, want Failed", r2.Status.Phase)
	}
	waitUntil(t, defaultWaitTimeout, "engine label & taint applied and NodeHealth Degraded", func() (bool, error) {
		var node corev1.Node
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: targetWorker}, &node); err != nil {
			return false, err
		}
		if node.Labels["nodehealth.io/it-unhealthy"] != "taints" || node.Labels["it-nhe-keep"] != "preserved" {
			return false, nil
		}
		if !hasTaint(&node, "nodehealth.io/it-taint", testNamespace+".taints-act", corev1.TaintEffectPreferNoSchedule) {
			return false, nil
		}
		if !hasTaint(&node, badTaint.Key, badTaint.Value, badTaint.Effect) {
			return false, nil
		}
		var nh nodehealthv1alpha1.NodeHealth
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: targetWorker}, &nh); err != nil {
			return false, err
		}
		return nh.Status.Health == nodehealthv1alpha1.HealthDegraded && nh.Status.Failing >= 1, nil
	})

	// Remove the bad taint. Trigger #3 -> Pass #1, STILL failing because successThreshold=2.
	untaintNode(t, targetWorker, badTaint.Key, badTaint.Effect)
	triggerTest(t, "taints-act", "step-3")
	r3 := waitForRunFinal(t, engine.TriggerRunName("taints-act", targetWorker, "step-3"), defaultWaitTimeout)
	if r3.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded {
		t.Fatalf("step-3: got %s, want Succeeded", r3.Status.Phase)
	}
	assertNodeActionState(t, targetWorker, true, "it-nhe-keep", "preserved")

	// Trigger #4 -> Pass #2 -> recovered! Engine label & taint removed, foreign label intact, NodeHealth=Healthy.
	triggerTest(t, "taints-act", "step-4")
	r4 := waitForRunFinal(t, engine.TriggerRunName("taints-act", targetWorker, "step-4"), defaultWaitTimeout)
	if r4.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded {
		t.Fatalf("step-4: got %s, want Succeeded", r4.Status.Phase)
	}
	waitUntil(t, defaultWaitTimeout, "engine actions removed and NodeHealth Healthy", func() (bool, error) {
		var node corev1.Node
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: targetWorker}, &node); err != nil {
			return false, err
		}
		if _, exists := node.Labels["nodehealth.io/it-unhealthy"]; exists {
			return false, nil
		}
		if hasTaint(&node, "nodehealth.io/it-taint", testNamespace+".taints-act", corev1.TaintEffectPreferNoSchedule) {
			return false, nil
		}
		if node.Labels["it-nhe-keep"] != "preserved" {
			return false, nil
		}
		var nh nodehealthv1alpha1.NodeHealth
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: targetWorker}, &nh); err != nil {
			return false, err
		}
		actOK := slices.ContainsFunc(nh.Status.Checks, func(c nodehealthv1alpha1.NodeCheckState) bool {
			return c.Namespace == testNamespace && c.Name == "taints-act" &&
				!c.Failing && c.Verdict == nodehealthv1alpha1.VerdictPass
		})
		return actOK && nh.Status.Health == nodehealthv1alpha1.HealthHealthy && nh.Status.Failing == 0, nil
	})
}

func assertNodeActionState(t *testing.T, nodeName string, wantApplied bool, foreignKey, foreignVal string) {
	t.Helper()
	var node corev1.Node
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: nodeName}, &node); err != nil {
		t.Fatalf("getting node %s: %v", nodeName, err)
	}
	_, hasLabel := node.Labels["nodehealth.io/it-unhealthy"]
	hasEngineTaint := hasTaint(&node, "nodehealth.io/it-taint", testNamespace+".taints-act",
		corev1.TaintEffectPreferNoSchedule)
	if hasLabel != wantApplied || hasEngineTaint != wantApplied {
		t.Fatalf("node %s actions: label=%t taint=%t, want %t", nodeName, hasLabel, hasEngineTaint, wantApplied)
	}
	if node.Labels[foreignKey] != foreignVal {
		t.Fatalf("node %s lost foreign label %s=%s: %v", nodeName, foreignKey, foreignVal, node.Labels)
	}
}

func hasTaint(node *corev1.Node, key, value string, effect corev1.TaintEffect) bool {
	for _, taint := range node.Spec.Taints {
		if taint.Key == key && taint.Value == value && taint.Effect == effect {
			return true
		}
	}
	return false
}

// runNames names the runs of a list, for failure messages.
func runNames(runs []nodehealthv1alpha1.CheckRun) []string {
	names := make([]string, 0, len(runs))
	for i := range runs {
		names = append(names, runs[i].Name)
	}
	return names
}

// TestQueuePriorityAndConcurrencyLimits verifies high-priority runs are
// dispatched ahead of lower-priority pending runs and per-test
// maxConcurrentRuns=1 prevents overlapping executions of the same test.
func TestQueuePriorityAndConcurrencyLimits(t *testing.T) {
	workers := readyWorkerNodes(t)
	if len(workers) < 2 {
		t.Skip("need at least 2 worker nodes for queue concurrency test")
	}
	w1, w2 := workers[0], workers[1]

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "slow-echo"},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{`sleep 3; echo '{"status":"Pass","summary":"slow ok","metrics":{"ok":1}}'`},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "low-prio"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:            "slow-echo",
			Schedule:          "@every 1h",
			DeferFirstRun:     true,
			Priority:          int32Ptr(-10),
			MaxConcurrentRuns: int32Ptr(1),
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "high-prio"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:            "slow-echo",
			Schedule:          "@every 1h",
			DeferFirstRun:     true,
			Priority:          int32Ptr(50),
			MaxConcurrentRuns: int32Ptr(1),
		},
	})

	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: "q-low-1"},
		Spec:       nodehealthv1alpha1.CheckRunSpec{Test: "low-prio", Node: w1},
	})
	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: "q-low-2"},
		Spec:       nodehealthv1alpha1.CheckRunSpec{Test: "low-prio", Node: w2},
	})
	// The scenario needs the queue formed before q-high-1 arrives: q-low-1
	// holds the only slot of low-prio (maxConcurrentRuns=1) and q-low-2 waits
	// for it. The plugin sleeps for 3 s, so q-low-1 is still Running then.
	waitForQueuedBehind(t, "q-low-1", "q-low-2")
	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: "q-high-1"},
		Spec:       nodehealthv1alpha1.CheckRunSpec{Test: "high-prio", Node: w2},
	})

	low1 := waitForRunFinal(t, "q-low-1", defaultWaitTimeout)
	low2 := waitForRunFinal(t, "q-low-2", defaultWaitTimeout)
	high1 := waitForRunFinal(t, "q-high-1", defaultWaitTimeout)

	for _, r := range []*nodehealthv1alpha1.CheckRun{low1, low2, high1} {
		if r.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded {
			t.Fatalf("run %s did not succeed: %s (%s)", r.Name, r.Status.Phase, r.Status.Reason)
		}
		if r.Status.QueueDuration == nil || r.Status.Duration == nil ||
			r.Status.StartedTime == nil || r.Status.FinishedTime == nil {
			t.Fatalf("run %s missing timing fields: %+v", r.Name, r.Status)
		}
	}

	// high-1 must start before the second low-prio run starts.
	firstLow, secondLow := low1, low2
	if low2.Status.StartedTime.Before(low1.Status.StartedTime) {
		firstLow, secondLow = low2, low1
	}
	if !high1.Status.StartedTime.Before(secondLow.Status.StartedTime) {
		t.Errorf("priority ordering violated: high-1 started at %s, low-1 at %s, low-2 at %s",
			high1.Status.StartedTime, firstLow.Status.StartedTime, secondLow.Status.StartedTime)
	}
	// low-1 and low-2 must not overlap (maxConcurrentRuns=1 on low-prio).
	if secondLow.Status.StartedTime.Time.Add(200 * time.Millisecond).Before(firstLow.Status.FinishedTime.Time) {
		t.Errorf("maxConcurrentRuns=1 violated: first=%s..%s, second=%s..%s",
			firstLow.Status.StartedTime, firstLow.Status.FinishedTime,
			secondLow.Status.StartedTime, secondLow.Status.FinishedTime)
	}
}

// TestFailureModesTimeoutBadImageExitCodeAndInvalidOutput verifies that
// broken plugins, timeouts, missing images, and missing metrics are caught
// cleanly without hanging or crashing the engine.
func TestFailureModesTimeoutBadImageExitCodeAndInvalidOutput(t *testing.T) {
	w1 := readyWorkerNodes(t)[0]

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "sleep-forever"},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{"sleep 30"},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "timeout-test"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:         "sleep-forever",
			Schedule:       "@every 1h",
			DeferFirstRun:  true,
			TimeoutSeconds: int32Ptr(3),
		},
	})

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-image"},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image: "registry.invalid.example/does-not-exist:v0",
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-image-test"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:        "bad-image",
			Schedule:      "@every 1h",
			DeferFirstRun: true,
		},
	})

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "exit-two"},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{"echo 'boom from plugin' >&2; exit 2"},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "exit-two-test"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:        "exit-two",
			Schedule:      "@every 1h",
			DeferFirstRun: true,
		},
	})

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-json"},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{"echo 'not json at all'"},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-json-test"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:        "bad-json",
			Schedule:      "@every 1h",
			DeferFirstRun: true,
		},
	})

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "wrong-metric"},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{`echo '{"status":"Pass","summary":"ok","metrics":{"other":1}}'`},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "missing-metric-ok"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:        "wrong-metric",
			Schedule:      "@every 1h",
			DeferFirstRun: true,
			Expect: []nodehealthv1alpha1.Expectation{{
				Metric: "taints",
				Op:     nodehealthv1alpha1.CompareLe,
				Value:  floatPtr(0),
			}},
		},
	})

	t.Run("Timeout", func(t *testing.T) {
		createCheckRun(t, &nodehealthv1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{Name: "err-timeout"},
			Spec:       nodehealthv1alpha1.CheckRunSpec{Test: "timeout-test", Node: w1},
		})
		r := waitForRunFinal(t, "err-timeout", defaultWaitTimeout)
		if r.Status.Phase != nodehealthv1alpha1.CheckRunTimedOut || r.Status.Reason != engine.ReasonDeadlineExceeded {
			t.Fatalf("got %s/%s, want TimedOut/%s", r.Status.Phase, r.Status.Reason, engine.ReasonDeadlineExceeded)
		}
	})

	t.Run("ExitCode", func(t *testing.T) {
		createCheckRun(t, &nodehealthv1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{Name: "err-exit"},
			Spec:       nodehealthv1alpha1.CheckRunSpec{Test: "exit-two-test", Node: w1},
		})
		r := waitForRunFinal(t, "err-exit", defaultWaitTimeout)
		if r.Status.Phase != nodehealthv1alpha1.CheckRunError || r.Status.Reason != engine.ReasonPluginExited {
			t.Fatalf("got %s/%s, want Error/%s", r.Status.Phase, r.Status.Reason, engine.ReasonPluginExited)
		}
		if r.Status.ExitCode == nil || *r.Status.ExitCode != 2 {
			t.Fatalf("exitCode = %v, want 2", r.Status.ExitCode)
		}
		if !strings.Contains(r.Status.Log, "boom from plugin") {
			t.Fatalf("expected log tail to contain stderr output, got %q", r.Status.Log)
		}
	})

	t.Run("InvalidOutput", func(t *testing.T) {
		createCheckRun(t, &nodehealthv1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{Name: "err-json"},
			Spec:       nodehealthv1alpha1.CheckRunSpec{Test: "bad-json-test", Node: w1},
		})
		r := waitForRunFinal(t, "err-json", defaultWaitTimeout)
		if r.Status.Phase != nodehealthv1alpha1.CheckRunError || r.Status.Reason != engine.ReasonInvalidOutput {
			t.Fatalf("got %s/%s, want Error/%s", r.Status.Phase, r.Status.Reason, engine.ReasonInvalidOutput)
		}
	})

	t.Run("MissingMetric", func(t *testing.T) {
		createCheckRun(t, &nodehealthv1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{Name: "err-metric"},
			Spec:       nodehealthv1alpha1.CheckRunSpec{Test: "missing-metric-ok", Node: w1},
		})
		r := waitForRunFinal(t, "err-metric", defaultWaitTimeout)
		if r.Status.Phase != nodehealthv1alpha1.CheckRunError || r.Status.Reason != engine.ReasonMetricMissing {
			t.Fatalf("got %s/%s, want Error/%s", r.Status.Phase, r.Status.Reason, engine.ReasonMetricMissing)
		}
	})

	t.Run("BadImage", func(t *testing.T) {
		createCheckRun(t, &nodehealthv1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{Name: "err-image"},
			Spec:       nodehealthv1alpha1.CheckRunSpec{Test: "bad-image-test", Node: w1},
		})
		r := waitForRunFinal(t, "err-image", defaultWaitTimeout)
		if r.Status.Phase != nodehealthv1alpha1.CheckRunError || r.Status.Reason != "ImagePullBackOff" {
			t.Fatalf("got %s/%s, want Error/ImagePullBackOff", r.Status.Phase, r.Status.Reason)
		}
	})
}

// TestManualRunTriggerIdempotencyHistoryGCAndPluginHotSwap verifies trigger
// idempotency, historyLimit GC, hot-swapping a Plugin in place without
// restarting the controller, and manual CheckRuns.
func TestManualRunTriggerIdempotencyHistoryGCAndPluginHotSwap(t *testing.T) {
	ctx := context.Background()
	w1 := readyWorkerNodes(t)[0]

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "hotswap"},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{`echo '{"status":"Pass","summary":"v1","metrics":{"ver":1}}'`},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "hotswap"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:        "hotswap",
			Schedule:      "@every 1h",
			DeferFirstRun: true,
			NodeSelector:  map[string]string{"kubernetes.io/hostname": w1},
			HistoryLimit:  int32Ptr(2),
		},
	})

	// Fire the same nonce twice: must create only 1 CheckRun.
	triggerTest(t, "hotswap", "nonce-a")
	waitForRunFinal(t, engine.TriggerRunName("hotswap", w1, "nonce-a"), defaultWaitTimeout)
	triggerTest(t, "hotswap", "nonce-a")
	// The engine skips a nonce equal to status.lastTrigger and writes nothing,
	// so nothing tells when it has looked at the repeated trigger. Change the
	// schedule (no run is due under either period) and wait for the reconcile
	// that reports the new generation: it has seen the repeated nonce.
	waitForReconcileAfter(t, "hotswap", func(nt *nodehealthv1alpha1.NodeTest) {
		nt.Spec.Schedule = "@every 2h"
	})
	var runs nodehealthv1alpha1.CheckRunList
	if err := k8sClient.List(ctx, &runs, client.InNamespace(testNamespace),
		client.MatchingLabels{nodehealthv1alpha1.LabelTest: "hotswap"}); err != nil {
		t.Fatal(err)
	}
	if len(runs.Items) != 1 {
		t.Fatalf("trigger idempotency broken: got %d runs (%v), want 1", len(runs.Items), runNames(runs.Items))
	}

	// Fire 3 more distinct triggers; historyLimit=2 must prune old runs.
	for _, nonce := range []string{"nonce-b", "nonce-c", "nonce-d"} {
		triggerTest(t, "hotswap", nonce)
		waitForRunFinal(t, engine.TriggerRunName("hotswap", w1, nonce), defaultWaitTimeout)
	}
	waitUntil(t, defaultWaitTimeout, "history GC to prune finished CheckRuns down to 2", func() (bool, error) {
		var list nodehealthv1alpha1.CheckRunList
		if err := k8sClient.List(ctx, &list, client.InNamespace(testNamespace),
			client.MatchingLabels{nodehealthv1alpha1.LabelTest: "hotswap"}); err != nil {
			return false, err
		}
		return len(list.Items) == 2, nil
	})

	// Hot-swap Plugin to v2 in place (no controller restart!).
	updatePlugin(t, "hotswap", func(plug *nodehealthv1alpha1.Plugin) {
		plug.Spec.Pod.Args = []string{`echo '{"status":"Pass","summary":"v2","metrics":{"ver":2}}'`}
	})
	triggerTest(t, "hotswap", "nonce-e")
	rV2 := waitForRunFinal(t, engine.TriggerRunName("hotswap", w1, "nonce-e"), defaultWaitTimeout)
	if rV2.Status.Result == nil || rV2.Status.Result.Metrics["ver"] != 2 || rV2.Status.Result.Summary != "v2" {
		t.Fatalf("hot-swapped plugin did not take effect: result=%+v", rV2.Status.Result)
	}

	// Manual CheckRun runs independently.
	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: "hotswap-manual"},
		Spec: nodehealthv1alpha1.CheckRunSpec{
			Test:    "hotswap",
			Node:    w1,
			Trigger: nodehealthv1alpha1.TriggerManual,
		},
	})
	rManual := waitForRunFinal(t, "hotswap-manual", defaultWaitTimeout)
	if rManual.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded || rManual.Status.Result.Metrics["ver"] != 2 {
		t.Fatalf("manual CheckRun: phase=%s result=%+v", rManual.Status.Phase, rManual.Status.Result)
	}

	// A manual run is created without an owner. When the engine dispatches
	// it, the NodeTest becomes its controller owner, so deleting the NodeTest
	// takes the manual run with it like a scheduled one: no run outlives its
	// test to feed the history of a test created later under the same name.
	var hotswap nodehealthv1alpha1.NodeTest
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: "hotswap"}, &hotswap); err != nil {
		t.Fatal(err)
	}
	if !metav1.IsControlledBy(rManual, &hotswap) {
		t.Fatalf("manual CheckRun ownerReferences=%+v, want the NodeTest as controller", rManual.OwnerReferences)
	}
	if err := k8sClient.Delete(ctx, &hotswap); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, defaultWaitTimeout, "the runs of the deleted NodeTest to be collected", func() (bool, error) {
		var list nodehealthv1alpha1.CheckRunList
		if err := k8sClient.List(ctx, &list, client.InNamespace(testNamespace)); err != nil {
			return false, err
		}
		for _, run := range list.Items {
			if run.Name == "hotswap-manual" || run.Labels[nodehealthv1alpha1.LabelTest] == "hotswap" {
				return false, nil
			}
		}
		return true, nil
	})
}

// TestCRDValidationAndImmutability verifies OpenAPI schema and CEL rules on
// the installed CRDs in the real API server.
func TestCRDValidationAndImmutability(t *testing.T) {
	ctx := context.Background()
	w1 := readyWorkerNodes(t)[0]

	// 1. Taint key outside nodehealth.io/ must be rejected.
	badAction := &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-action", Namespace: testNamespace},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:   "any",
			Schedule: "@every 1h",
			Actions: nodehealthv1alpha1.Actions{
				Taint: &nodehealthv1alpha1.TaintAction{
					Key:    "bad.example.com/not-owned",
					Effect: "NoSchedule",
				},
			},
		},
	}
	if err := k8sClient.Create(ctx, badAction); err == nil {
		t.Fatal("API server accepted a taint action outside nodehealth.io/")
	}

	// 2. Invalid expectation op must be rejected.
	badExpect := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "nodehealth.io/v1alpha1",
			"kind":       "NodeTest",
			"metadata":   map[string]any{"name": "bad-expect", "namespace": testNamespace},
			"spec": map[string]any{
				"plugin":   "any",
				"schedule": "@every 1h",
				"expect":   []any{map[string]any{"metric": "taints", "op": "NotAnOp", "value": 1.0}},
			},
		},
	}
	if err := k8sClient.Create(ctx, badExpect); err == nil {
		t.Fatal("API server accepted invalid expectation op")
	}

	// 3. CheckRun.spec is immutable (CEL rule: self == oldSelf).
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "immut-test"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:        "nonexistent",
			Schedule:      "@every 1h",
			DeferFirstRun: true,
		},
	})
	run := &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: "immut-run", Namespace: testNamespace},
		Spec:       nodehealthv1alpha1.CheckRunSpec{Test: "immut-test", Node: w1},
	}
	createCheckRun(t, run)
	run.Spec.Node = "other-node"
	err := k8sClient.Update(ctx, run)
	if err == nil || !strings.Contains(err.Error(), "spec is immutable") {
		t.Fatalf("expected CEL immutability error, got: %v", err)
	}
}

// TestControllerRestartPreservesState verifies restarting the controller
// manager preserves derived NodeTest verdicts and continues executing runs.
func TestControllerRestartPreservesState(t *testing.T) {
	ctx := context.Background()
	w1 := readyWorkerNodes(t)[0]

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "restart-echo"},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{`echo '{"status":"Pass","summary":"alive","metrics":{"up":1}}'`},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "restart-check"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:        "restart-echo",
			Schedule:      "@every 1h",
			DeferFirstRun: true,
			NodeSelector:  map[string]string{"kubernetes.io/hostname": w1},
		},
	})
	triggerTest(t, "restart-check", "before-restart")
	rBefore := waitForRunFinal(t, engine.TriggerRunName("restart-check", w1, "before-restart"), defaultWaitTimeout)
	if rBefore.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded {
		t.Fatalf("before-restart run failed: %s/%s", rBefore.Status.Phase, rBefore.Status.Reason)
	}

	// Restart controller manager Deployment.
	var deploy appsv1.Deployment
	deployKey := types.NamespacedName{Namespace: systemNamespace, Name: managerDeploymentName}
	if err := k8sClient.Get(ctx, deployKey, &deploy); err != nil {
		t.Fatalf("getting controller deployment: %v", err)
	}
	if deploy.Spec.Template.Annotations == nil {
		deploy.Spec.Template.Annotations = map[string]string{}
	}
	restartedAt := time.Now().Format(time.RFC3339Nano)
	deploy.Spec.Template.Annotations["nodehealth.io/restartedAt"] = restartedAt
	after, err := jsonMarshal(deploy.Spec.Template)
	if err != nil {
		t.Fatal(err)
	}
	patch := fmt.Appendf(nil, `[{"op":"replace","path":"/spec/template","value":%s}]`, after)
	if err := k8sClient.Patch(ctx, &deploy, client.RawPatch(types.JSONPatchType, patch)); err != nil {
		t.Fatalf("patching controller deployment: %v", err)
	}

	// Wait until the restarted manager is the one in charge: every Pod of the
	// Deployment was created from the patched template and is Ready. The
	// counters of the Deployment do not tell: updatedReplicas only says that
	// the new Pod exists, and readyReplicas and availableReplicas are those
	// of the old Pod, which keeps serving runs, until the rollout completes.
	waitUntil(t, 120*time.Second, "the restarted controller manager to replace the previous one", func() (bool, error) {
		var d appsv1.Deployment
		if err := k8sClient.Get(ctx, deployKey, &d); err != nil {
			return false, err
		}
		if d.Generation > d.Status.ObservedGeneration || d.Spec.Selector == nil {
			return false, nil
		}
		var pods corev1.PodList
		if err := k8sClient.List(ctx, &pods, client.InNamespace(systemNamespace),
			client.MatchingLabels(d.Spec.Selector.MatchLabels)); err != nil {
			return false, err
		}
		if len(pods.Items) == 0 {
			return false, nil
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			ready := slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
				return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
			})
			if !ready || pod.Annotations["nodehealth.io/restartedAt"] != restartedAt {
				return false, nil
			}
		}
		return true, nil
	})

	// Verify state survived restart and new runs execute cleanly.
	waitUntil(t, defaultWaitTimeout, "NodeTest restart-check to retain Pass verdict", func() (bool, error) {
		var nt nodehealthv1alpha1.NodeTest
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: "restart-check"}, &nt); err != nil {
			return false, err
		}
		return slices.ContainsFunc(nt.Status.Nodes, func(s nodehealthv1alpha1.NodeState) bool {
			return s.Name == w1 && s.Verdict == nodehealthv1alpha1.VerdictPass
		}), nil
	})

	triggerTest(t, "restart-check", "after-restart")
	rAfter := waitForRunFinal(t, engine.TriggerRunName("restart-check", w1, "after-restart"), defaultWaitTimeout)
	if rAfter.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded {
		t.Fatalf("after-restart run failed: %s/%s", rAfter.Status.Phase, rAfter.Status.Reason)
	}
}

func jsonMarshal(v any) ([]byte, error) {
	return json.Marshal(v)
}
