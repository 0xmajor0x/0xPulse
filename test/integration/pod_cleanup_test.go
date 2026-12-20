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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// TestAFinishedRunLeavesNoPod deletes the Plugin of an active run and waits
// for the Pod of the finished run to go. The run ends Error/PluginNotFound on
// a path of the executor that never looks at its Pod, so the net under the
// immediate cleanup — the pass of the reconciler over the final run — is what
// deletes the Pod. Against a manager without the net the Pod stays until the
// CheckRun is pruned and the last wait ends at its deadline; the assertion
// that fails there is the second waitUntil, and requireNoPluginPod after it.
// The manager runs with --keep-failed-pods=false, the default of the
// Kustomize manifests and of the chart.
func TestAFinishedRunLeavesNoPod(t *testing.T) {
	ctx := context.Background()
	node := workerWithoutManager(t, readyWorkerNodes(t))
	const test = "pod-cleanup"

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: test},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				// Longer than every wait of the scenario: the run is still
				// active when the Plugin goes.
				Args: []string{`sleep 60`},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: test},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:   test,
			Schedule: "@every 1h",
			// No scheduled run while the scenario runs: the manual run below
			// is the only one, and it runs on the worker without the manager.
			DeferFirstRun: true,
			NodeSelector:  map[string]string{"kubernetes.io/hostname": node},
		},
	})

	runName := test + "-manual"
	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: runName},
		Spec:       nodehealthv1alpha1.CheckRunSpec{Test: test, Node: node},
	})
	runObj := &nodehealthv1alpha1.CheckRun{ObjectMeta: metav1.ObjectMeta{Name: runName, Namespace: testNamespace}}
	testObj := &nodehealthv1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{Name: test, Namespace: testNamespace}}
	pluginObj := &nodehealthv1alpha1.Plugin{ObjectMeta: metav1.ObjectMeta{Name: test, Namespace: testNamespace}}
	t.Cleanup(func() {
		_ = k8sClient.Delete(ctx, runObj)
		_ = k8sClient.Delete(ctx, testObj)
		_ = k8sClient.Delete(ctx, pluginObj)
	})

	// The Pod of the run carries the deterministic name the engine derives
	// from the UID of the run.
	var run nodehealthv1alpha1.CheckRun
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: runName}, &run); err != nil {
		t.Fatalf("getting CheckRun %s: %v", runName, err)
	}
	podName := engine.PodName(run.UID, run.Namespace, run.Name)
	podKey := types.NamespacedName{Namespace: testNamespace, Name: podName}
	runningDesc := fmt.Sprintf("the plugin Pod %s of CheckRun %s to run", podName, runName)
	waitUntil(t, defaultWaitTimeout, runningDesc, func() (bool, error) {
		var pod corev1.Pod
		err := k8sClient.Get(ctx, podKey, &pod)
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return pod.Status.Phase == corev1.PodRunning, nil
	})

	plugin := &nodehealthv1alpha1.Plugin{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: test}, plugin); err != nil {
		t.Fatalf("getting Plugin %s: %v", test, err)
	}
	if err := k8sClient.Delete(ctx, plugin); err != nil {
		t.Fatalf("deleting Plugin %s: %v", test, err)
	}

	finished := waitForRunFinal(t, runName, defaultWaitTimeout)
	if finished.Status.Phase != nodehealthv1alpha1.CheckRunError || finished.Status.Reason != engine.ReasonPluginNotFound {
		t.Fatalf("the run whose Plugin was deleted: %s/%s (message %q), want Error/%s",
			finished.Status.Phase, finished.Status.Reason, finished.Status.Message, engine.ReasonPluginNotFound)
	}

	// The net: the pass over the final run deletes the Pod the finishing path
	// never looked at. Without it the Pod lives until the CheckRun is pruned
	// and this wait ends at its deadline.
	goneDesc := fmt.Sprintf("the plugin Pod %s of the finished CheckRun %s to be deleted", podName, runName)
	waitUntil(t, defaultWaitTimeout, goneDesc, func() (bool, error) {
		err := k8sClient.Get(ctx, podKey, &corev1.Pod{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return false, nil
	})
	requireNoPluginPod(t, finished)
}
