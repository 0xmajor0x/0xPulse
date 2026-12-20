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
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

const (
	// omitFakeNodes is the number of Nodes the scenario creates: with the
	// control-plane node and the two workers of the kind cluster the test of
	// the scenario has 1002 targets, two more than the engine.MaxStatusNodes
	// entries the status of a NodeTest carries.
	omitFakeNodes = 999
	// omitLabel is the label the fake Nodes carry and are deleted by. The
	// key is scenarioLabel, the one marker of the suite (helpers_test.go),
	// so the guard of TestMain removes them when a killed run left them
	// behind; the scenario keeps its value "omitted" on the shared key.
	omitLabel = scenarioLabel
	// omitTaintKey is the taint the actions of the failing test ask for.
	omitTaintKey = "nodehealth.io/omit-fail"
)

// omitFakeName names the fake Node i. The names sort after the
// control-plane node and before the workers, so the trimmed status of the
// test leaves the workers out.
func omitFakeName(i int) string {
	return fmt.Sprintf("nhe-omit-%04d", i)
}

// TestNodeHealthOfANodeTheStatusLeavesOut proves on a real cluster that the
// NodeHealth of a node the capped status report of a NodeTest leaves out
// still carries the test (#90): 999 fake Nodes push the targets of the test
// over the engine.MaxStatusNodes cap, so status.nodes[] has no entry for the
// workers, and the worker under test still gets its check, its verdict and,
// once a run of a failing test has failed there, the taint of its actions.
func TestNodeHealthOfANodeTheStatusLeavesOut(t *testing.T) {
	ctx := context.Background()
	workers := readyWorkerNodes(t)
	if len(workers) < 2 {
		t.Fatalf("need two Ready workers: the trimmed status has to leave both out, and a skip would prove nothing")
	}
	slices.Sort(workers)
	controlPlane := controlPlaneNodeName(t)
	target := workers[len(workers)-1]

	// Whatever a killed run of the suite left behind goes first: a leaked
	// fake Node joins the targets of every NodeTest without a
	// nodeSelector, the whole suite over.
	if err := k8sClient.DeleteAllOf(ctx, &corev1.Node{}, client.MatchingLabels{omitLabel: "omitted"}); err != nil {
		t.Fatalf("deleting fake Nodes of an earlier run: %v", err)
	}
	waitUntil(t, defaultWaitTimeout, "fake Nodes of an earlier run to be gone", func() (bool, error) {
		var nodes corev1.NodeList
		if err := k8sClient.List(ctx, &nodes, client.MatchingLabels{omitLabel: "omitted"}); err != nil {
			return false, err
		}
		return len(nodes.Items) == 0, nil
	})

	// The fake Nodes: no kubelet, a label of their own. The creates go
	// through a client-go clientset of their own at a higher rate: 999
	// Nodes through the client of the suite spend minutes in its
	// client-side throttling.
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if explicit := os.Getenv("KUBECONFIG"); explicit != "" {
		loadingRules.ExplicitPath = explicit
	}
	restCfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		loadingRules, &clientcmd.ConfigOverrides{},
	).ClientConfig()
	if err != nil {
		t.Fatalf("building the rest config for the bulk creates: %v", err)
	}
	restCfg.QPS = 50
	restCfg.Burst = 100
	bulkClient, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		t.Fatalf("building the bulk clientset: %v", err)
	}

	start := time.Now()
	errs := make([]error, 0, omitFakeNodes)
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	for i := range omitFakeNodes {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			fake := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name:   omitFakeName(i),
					Labels: map[string]string{omitLabel: "omitted"},
				},
			}
			_, err := bulkClient.CoreV1().Nodes().Create(ctx, fake, metav1.CreateOptions{})
			if err != nil && !apierrors.IsAlreadyExists(err) {
				mu.Lock()
				errs = append(errs, fmt.Errorf("creating %s: %w", fake.Name, err))
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		t.Fatalf("creating the fake Nodes: %v (after %s)", err, time.Since(start).Round(time.Millisecond))
	}

	// Whatever happens below: the tests are deleted, the taint is waited
	// for until the engine lifted it, the fake Nodes are deleted by their
	// label and waited for until they are gone.
	t.Cleanup(func() {
		for _, name := range []string{"omit-pass", "omit-fail"} {
			test := &nodehealthv1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: name}}
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, test))
		}
		pollInCleanup(t, "the taint of the failing test to be lifted from "+target, func() (bool, error) {
			var node corev1.Node
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: target}, &node); err != nil {
				return false, err
			}
			return !hasTaint(&node, omitTaintKey, omitTaintValue(), corev1.TaintEffectPreferNoSchedule), nil
		})
		if err := k8sClient.DeleteAllOf(ctx, &corev1.Node{}, client.MatchingLabels{omitLabel: "omitted"}); err != nil {
			t.Errorf("deleting the fake Nodes: %v", err)
		}
		pollInCleanup(t, "the fake Nodes to be gone", func() (bool, error) {
			var nodes corev1.NodeList
			if err := k8sClient.List(ctx, &nodes, client.MatchingLabels{omitLabel: "omitted"}); err != nil {
				return false, err
			}
			return len(nodes.Items) == 0, nil
		})
	})

	// The passing test targets every node: 1002 of them, two more than fit
	// into the status report.
	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "omit-pass"},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{`echo '{"status":"Pass","summary":"ok","metrics":{"up":1}}'`},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "omit-pass"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:              "omit-pass",
			Schedule:            "@every 1h",
			DeferFirstRun:       true,
			IncludeControlPlane: boolPtr(true),
		},
	})

	// The status report of the test: 1002 targets, the cap of 1000 entries,
	// the two workers left out. The manager's cache has to list the fake
	// Nodes for this, so the wait is the barrier of the scenario.
	total := 1 + len(workers) + omitFakeNodes
	omitted := total - engine.MaxStatusNodes
	testKey := types.NamespacedName{Namespace: testNamespace, Name: "omit-pass"}
	listed := map[string]bool{}
	desc := fmt.Sprintf("the status of the test to report %d targets, %d listed and %d omitted",
		total, engine.MaxStatusNodes, omitted)
	waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
		var test nodehealthv1alpha1.NodeTest
		if err := k8sClient.Get(ctx, testKey, &test); err != nil {
			return false, err
		}
		if test.Status.Summary.Total != int32(total) {
			return false, nil
		}
		if test.Status.NodesListed != engine.MaxStatusNodes || test.Status.NodesOmitted != int32(omitted) {
			return false, fmt.Errorf("nodesListed %d, nodesOmitted %d, want %d and %d",
				test.Status.NodesListed, test.Status.NodesOmitted, engine.MaxStatusNodes, omitted)
		}
		listed = map[string]bool{}
		for _, state := range test.Status.Nodes {
			listed[state.Name] = true
		}
		for _, worker := range workers {
			if listed[worker] {
				return false, fmt.Errorf("worker %s has an entry in status.nodes[], want it left out", worker)
			}
		}
		return listed[controlPlane], nil
	})

	// The NodeHealth of each omitted worker carries the check of the test
	// before any run: an empty verdict, the test counted.
	for _, worker := range workers {
		desc := fmt.Sprintf("NodeHealth %s to carry the check of the test without an entry in status.nodes[]", worker)
		waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
			var health nodehealthv1alpha1.NodeHealth
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: worker}, &health); err != nil {
				if apierrors.IsNotFound(err) {
					return false, nil
				}
				return false, err
			}
			check, found := checkOf(&health, testNamespace, "omit-pass")
			if !found {
				return false, nil
			}
			return check.Verdict == "" && !check.Failing && health.Status.Tests >= 1, nil
		})
	}

	// The flood the fake Nodes create has drained: every target has its
	// NodeHealth. Without this barrier a manual run starts while the manager
	// is still digesting the 999 creates, and on a busy runner its Pod then
	// misses the start deadline (the cache of the manager lags behind the
	// kubelet, the run ends PodStuck) - such a run says nothing about the
	// derivation.
	desc = fmt.Sprintf("a NodeHealth for every %d targets to exist", total)
	waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
		var healths nodehealthv1alpha1.NodeHealthList
		if err := k8sClient.List(ctx, &healths); err != nil {
			return false, err
		}
		return len(healths.Items) >= total, nil
	})

	// One manual run on the omitted worker passes: the check shows Pass with
	// the finish time of that run.
	run := runManualUntilResult(t, "omit-pass", target, nodehealthv1alpha1.VerdictPass)
	desc = fmt.Sprintf("NodeHealth %s to derive Pass from CheckRun %s", target, run.Name)
	waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
		var health nodehealthv1alpha1.NodeHealth
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: target}, &health); err != nil {
			return false, err
		}
		check, found := checkOf(&health, testNamespace, "omit-pass")
		if !found {
			return false, nil
		}
		return check.Verdict == nodehealthv1alpha1.VerdictPass && check.LastRunTime != nil &&
			check.LastRunTime.Equal(run.Status.FinishedTime), nil
	})

	// A second test whose plugin fails, with failureThreshold 1 and a taint
	// action: one failed run on the omitted worker puts the taint on the
	// Node, although the node has no entry in either status.
	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "omit-fail"},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{`echo '{"status":"Fail","summary":"disk full"}'`},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "omit-fail"},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:              "omit-fail",
			Schedule:            "@every 1h",
			DeferFirstRun:       true,
			FailureThreshold:    int32Ptr(1),
			IncludeControlPlane: boolPtr(true),
			Actions: nodehealthv1alpha1.Actions{
				Taint: &nodehealthv1alpha1.TaintAction{
					Key:    omitTaintKey,
					Effect: string(corev1.TaintEffectPreferNoSchedule),
				},
			},
		},
	})
	// The manager has the new test and its full report before the manual run
	// is created: a run created in the same breath as its NodeTest can be
	// dispatched before the informer of the manager lists the test, and is
	// then refused Error/TestNotFound on the cache miss (#100) - the run
	// would say nothing about the derivation. The report also re-proves the
	// premise for the second test: with no run finished, the failing test
	// leaves the worker out as well. (The first manual run waits behind the
	// report of omit-pass above, which is its barrier.)
	desc = fmt.Sprintf("the status of the failing test to report %d targets, %d listed and %d omitted",
		total, engine.MaxStatusNodes, omitted)
	waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
		var test nodehealthv1alpha1.NodeTest
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: "omit-fail"}, &test); err != nil {
			return false, err
		}
		if test.Status.ObservedGeneration < test.Generation || test.Status.Summary.Total != int32(total) {
			return false, nil
		}
		if test.Status.NodesListed != engine.MaxStatusNodes || test.Status.NodesOmitted != int32(omitted) {
			return false, fmt.Errorf("nodesListed %d, nodesOmitted %d, want %d and %d",
				test.Status.NodesListed, test.Status.NodesOmitted, engine.MaxStatusNodes, omitted)
		}
		for _, state := range test.Status.Nodes {
			if slices.Contains(workers, state.Name) {
				return false, fmt.Errorf("worker %s has an entry in the status of omit-fail, want it left out", state.Name)
			}
		}
		return true, nil
	})
	runManualUntilResult(t, "omit-fail", target, nodehealthv1alpha1.VerdictFail)
	desc = fmt.Sprintf("NodeHealth %s to fail the second test and the Node to carry its taint", target)
	waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
		var health nodehealthv1alpha1.NodeHealth
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: target}, &health); err != nil {
			return false, err
		}
		check, found := checkOf(&health, testNamespace, "omit-fail")
		if !found || !check.Failing || check.Verdict != nodehealthv1alpha1.VerdictFail {
			return false, nil
		}
		var node corev1.Node
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: target}, &node); err != nil {
			return false, err
		}
		return hasTaint(&node, omitTaintKey, omitTaintValue(), corev1.TaintEffectPreferNoSchedule), nil
	})

	// The trim of #88 keeps the failing nodes first: omit-fail lists the
	// worker again now that it fails there, while omit-pass, where the
	// worker passes, still leaves it out. The NodeHealth carried both
	// checks all along - the state comes from the runs of the node, not
	// from an entry in either report.
	var omitFail, omitPass nodehealthv1alpha1.NodeTest
	failKey := types.NamespacedName{Namespace: testNamespace, Name: "omit-fail"}
	if err := k8sClient.Get(ctx, failKey, &omitFail); err != nil {
		t.Fatalf("getting NodeTest omit-fail: %v", err)
	}
	failing := nodeStateOf(&omitFail, target)
	if failing == nil || !failing.Failing {
		t.Errorf("status.nodes[] of omit-fail has no failing entry for %s, want it listed first by the trim: %+v",
			target, omitFail.Status.Nodes)
	}
	passKey := types.NamespacedName{Namespace: testNamespace, Name: "omit-pass"}
	if err := k8sClient.Get(ctx, passKey, &omitPass); err != nil {
		t.Fatalf("getting NodeTest omit-pass: %v", err)
	}
	if nodeStateOf(&omitPass, target) != nil {
		t.Errorf("status.nodes[] of omit-pass lists %s, want it left out: the cap cuts the passing tail", target)
	}
}

// nodeStateOf returns the entry of node in the status of the test, if any.
func nodeStateOf(test *nodehealthv1alpha1.NodeTest, node string) *nodehealthv1alpha1.NodeState {
	for i := range test.Status.Nodes {
		if test.Status.Nodes[i].Name == node {
			return &test.Status.Nodes[i]
		}
	}
	return nil
}

// omitTaintValue is the value the taint action of the failing test carries:
// the namespace and the name of the test, the default of an action without a
// value.
func omitTaintValue() string {
	return testNamespace + ".omit-fail"
}

// runAttempts is how many manual runs the scenario gives one expected
// result.
const runAttempts = 3

// retryableOutcome reports whether the load a busy runner is under explains
// the final outcome: the Pod missed its start deadline under the churn of the
// fake Nodes, was lost, or the run ran into its deadline. Any other final
// outcome is a refusal of the engine, and a second attempt would hide exactly
// the defect the scenario exists to catch.
func retryableOutcome(phase nodehealthv1alpha1.CheckRunPhase, reason string) bool {
	switch {
	case phase == nodehealthv1alpha1.CheckRunError && reason == engine.ReasonPodStuck,
		phase == nodehealthv1alpha1.CheckRunError && reason == engine.ReasonPodLost,
		phase == nodehealthv1alpha1.CheckRunTimedOut && reason == engine.ReasonDeadlineExceeded:
		return true
	}
	return false
}

// runManualUntilResult creates a manual CheckRun of test on node and waits
// until it is final with the plugin result the plugin of the scenario
// reports. Under the churn the fake Nodes create, a Pod can miss its start
// deadline on a busy runner (PodStuck), be lost, or run into its deadline:
// such a run says nothing about the derivation, so it is deleted and a fresh
// one is created, at most runAttempts of them. The deletion is deliberate:
// the run would stay behind as the history of the test, and its Error would
// show as the verdict of the node until the next run of the same test
// finishes. Any other final outcome - a refusal of the engine, a result of
// the other kind - ends the scenario at once with what the run reported.
func runManualUntilResult(
	t *testing.T, test, node string, status nodehealthv1alpha1.Verdict,
) *nodehealthv1alpha1.CheckRun {
	t.Helper()
	ctx := context.Background()
	var last *nodehealthv1alpha1.CheckRun
	lastAttempt := ""
	for attempt := 1; attempt <= runAttempts; attempt++ {
		name := fmt.Sprintf("%s-manual-%d", test, attempt)
		lastAttempt = name
		createCheckRun(t, &nodehealthv1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       nodehealthv1alpha1.CheckRunSpec{Test: test, Node: node},
		})
		deadline := time.Now().Add(defaultWaitTimeout)
		for time.Now().Before(deadline) {
			run := getRun(ctx, t, name)
			if run.Status.Phase.Final() {
				if run.Status.Result != nil && run.Status.Result.Status == string(status) {
					return run
				}
				if !retryableOutcome(run.Status.Phase, run.Status.Reason) {
					t.Fatalf("CheckRun %s ended %s/%s (message %q, log tail %q), want a result with status %s: "+
						"a refusal of the engine is not retried",
						name, run.Status.Phase, run.Status.Reason, run.Status.Message, run.Status.Log, status)
				}
				last = run
				t.Logf("CheckRun %s ended %s/%s (message %q) without the result %s; trying the next attempt",
					name, run.Status.Phase, run.Status.Reason, run.Status.Message, status)
				if run.Status.Log != "" {
					t.Logf("CheckRun %s carried the log tail %q", name, run.Status.Log)
				}
				break
			}
			time.Sleep(pollInterval)
		}
		stale := &nodehealthv1alpha1.CheckRun{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: name}}
		_ = client.IgnoreNotFound(k8sClient.Delete(ctx, stale))
	}
	if last == nil {
		t.Fatalf("%d manual runs of %s on %s did not finish in time; the last attempt was %s",
			runAttempts, test, node, lastAttempt)
	}
	t.Fatalf("%d manual runs of %s on %s ended without the result %s; the last ended %s/%s (message %q, log tail %q)",
		runAttempts, test, node, status,
		last.Status.Phase, last.Status.Reason, last.Status.Message, last.Status.Log)
	return nil
}

// checkOf returns the check of the test in the NodeHealth.
func checkOf(health *nodehealthv1alpha1.NodeHealth, namespace, name string) (nodehealthv1alpha1.NodeCheckState, bool) {
	for _, check := range health.Status.Checks {
		if check.Namespace == namespace && check.Name == name {
			return check, true
		}
	}
	return nodehealthv1alpha1.NodeCheckState{}, false
}

// pollInCleanup is waitUntil for a cleanup: a fact that did not happen
// within the wait budget fails the test without stopping the rest of the
// cleanup.
func pollInCleanup(t *testing.T, desc string, check func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(defaultWaitTimeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ok, err := check()
		if err != nil {
			lastErr = err
		} else if ok {
			return
		}
		time.Sleep(pollInterval)
	}
	if lastErr != nil {
		t.Errorf("cleanup: timed out after %s waiting for %s (last error: %v)", defaultWaitTimeout, desc, lastErr)
		return
	}
	t.Errorf("cleanup: timed out after %s waiting for %s", defaultWaitTimeout, desc)
}
