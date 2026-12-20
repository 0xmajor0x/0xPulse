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
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// TestARunIsNotRefusedWhileItsTestIsStillInTransit creates twenty NodeTests
// and, immediately after each one - no wait, no Ready check - the manual
// CheckRun of it on the same worker. A run that reaches the dispatcher before
// its NodeTest or Plugin is in the informer cache used to be refused for
// good, because the miss of the cache was taken for a deletion (#100); the
// dispatcher now confirms a miss with the API server before it refuses. None
// of the twenty runs may end TestNotFound or PluginNotFound, and each must be
// Succeeded.
//
// This is a guard, not the proof: against the manager of main it fails only
// when the race hits, that is when a CheckRun reaches the dispatcher in the
// few hundred milliseconds its NodeTest needs on the watch stream. The
// deterministic proof is the unit tests in
// internal/controller/checkrun_cache_miss_test.go, which make the cache
// answer NotFound while the API server serves the object.
func TestARunIsNotRefusedWhileItsTestIsStillInTransit(t *testing.T) {
	worker := readyWorkerNodes(t)[0]
	const count = 20
	const pluginName = "cache-miss"

	// Created first, so the API server has it before the runs exist: a Plugin
	// that does not exist at all is refused legitimately. Its trip into the
	// informer cache, like the one of the NodeTests, is what the scenario
	// races against.
	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: pluginName},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{`echo '{"status":"Pass","summary":"ok","metrics":{"up":1}}'`},
			},
		},
	})

	tests := make([]string, 0, count)
	runs := make([]string, 0, count)
	for i := 0; i < count; i++ {
		testName := fmt.Sprintf("cache-miss-%02d", i)
		runName := testName + "-run"
		// Back to back, with no wait and no Ready check between the objects:
		// the CheckRun may reach the dispatcher while its NodeTest is still on
		// the way into the informer cache, which is the race of #100.
		createNodeTest(t, &nodehealthv1alpha1.NodeTest{
			ObjectMeta: metav1.ObjectMeta{Name: testName},
			Spec: nodehealthv1alpha1.NodeTestSpec{
				Plugin:        pluginName,
				Schedule:      "@every 1h",
				DeferFirstRun: true,
			},
		})
		createCheckRun(t, &nodehealthv1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{Name: runName},
			Spec: nodehealthv1alpha1.CheckRunSpec{
				Test:    testName,
				Node:    worker,
				Trigger: nodehealthv1alpha1.TriggerManual,
			},
		})
		tests = append(tests, testName)
		runs = append(runs, runName)
	}

	t.Cleanup(func() {
		cleanup := context.Background()
		for _, name := range runs {
			_ = k8sClient.Delete(cleanup, &nodehealthv1alpha1.CheckRun{
				ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: name},
			})
		}
		for _, name := range tests {
			_ = k8sClient.Delete(cleanup, &nodehealthv1alpha1.NodeTest{
				ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: name},
			})
		}
		_ = k8sClient.Delete(cleanup, &nodehealthv1alpha1.Plugin{
			ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: pluginName},
		})
		// The runs go with the tests through the garbage collector; the
		// scenario waits until they are gone, so the next run of the suite
		// starts from a clean namespace.
		err := pollUntil(defaultWaitTimeout, "the twenty CheckRuns to be gone", func() error {
			for _, name := range runs {
				err := k8sClient.Get(cleanup, types.NamespacedName{Namespace: testNamespace, Name: name},
					&nodehealthv1alpha1.CheckRun{})
				if apierrors.IsNotFound(err) {
					continue
				}
				if err != nil {
					return err
				}
				return errNotYet
			}
			return nil
		})
		if err != nil {
			t.Errorf("cleaning up: %v", err)
		}
	})

	for _, name := range runs {
		run := waitForRunFinal(t, name, defaultWaitTimeout)
		switch {
		case run.Status.Reason == engine.ReasonTestNotFound || run.Status.Reason == engine.ReasonPluginNotFound:
			t.Errorf("CheckRun %s of NodeTest %s was refused while its objects exist on the API server: %s/%s (message %q)",
				name, run.Spec.Test, run.Status.Phase, run.Status.Reason, run.Status.Message)
		case run.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded:
			t.Errorf("CheckRun %s: %s/%s (message %q), want Succeeded",
				name, run.Status.Phase, run.Status.Reason, run.Status.Message)
		}
	}
}
