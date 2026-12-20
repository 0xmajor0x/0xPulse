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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// TestPluginUsageFollowsItsNodeTests proves on the real API server what the
// unit tests cannot (they call Reconcile on the Plugin directly, which
// computes the count itself): the usage of a Plugin in its status is kept
// fresh while the NodeTests that use it change, because the Plugin controller
// watches them. The life of one NodeTest is walked end to end: the Plugin
// starts at 0, the test raises the count to 1, repointing the test to a
// second plugin moves the count from the first to the second, and deleting
// the test drops it to 0 again. The first run is deferred and the schedule is
// an hour, so no CheckRun is ever created: only the usage count moves.
//
// Against the manager of main the first wait that follows the creation of the
// NodeTest ends at its deadline: nothing reconciles a Plugin after its
// create, so status.tests stays 0 while the test exists.
func TestPluginUsageFollowsItsNodeTests(t *testing.T) {
	ctx := context.Background()
	const (
		firstPlugin  = "usage-a"
		secondPlugin = "usage-b"
		testName     = "usage-follows"
	)

	// Two plugins, both a Pass at once: the scenario never runs one, the
	// image is only there so the plugins are valid.
	for _, name := range []string{firstPlugin, secondPlugin} {
		createPlugin(t, &nodehealthv1alpha1.Plugin{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: nodehealthv1alpha1.PluginSpec{
				Pod: nodehealthv1alpha1.PluginPod{
					Image:   busyboxImage,
					Command: []string{"sh", "-c"},
					Args:    []string{`echo '{"status":"Pass","summary":"ok","metrics":{"up":1}}'`},
				},
			},
		})
	}
	t.Cleanup(func() {
		cleanupCtx := context.Background()
		for _, name := range []string{firstPlugin, secondPlugin} {
			plugin := &nodehealthv1alpha1.Plugin{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace}}
			_ = client.IgnoreNotFound(k8sClient.Delete(cleanupCtx, plugin))
		}
		test := &nodehealthv1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{Name: testName, Namespace: testNamespace}}
		_ = client.IgnoreNotFound(k8sClient.Delete(cleanupCtx, test))
	})

	// usageIs fails the test unless status.tests of the plugin reports want
	// within the default timeout.
	usageIs := func(name string, want int32) {
		t.Helper()
		desc := fmt.Sprintf("status.tests of Plugin %s to report %d", name, want)
		waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
			var plugin nodehealthv1alpha1.Plugin
			if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: name}, &plugin); err != nil {
				return false, err
			}
			if plugin.Status.Tests != want {
				return false, nil
			}
			return true, nil
		})
	}

	// Both plugins were created and reconciled: nobody uses them yet.
	usageIs(firstPlugin, 0)

	// A NodeTest joins the first plugin. deferFirstRun keeps the engine from
	// creating runs, so the only thing that changes is the usage.
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: testName},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:              firstPlugin,
			Schedule:            "@every 1h",
			DeferFirstRun:       true,
			IncludeControlPlane: boolPtr(false),
		},
	})
	usageIs(firstPlugin, 1)

	// The test is repointed to the second plugin: the first plugin loses the
	// user and the second one gains it, from the same event.
	testKey := types.NamespacedName{Namespace: testNamespace, Name: testName}
	err := retryOnConflict(ctx, func() error {
		var test nodehealthv1alpha1.NodeTest
		if err := k8sClient.Get(ctx, testKey, &test); err != nil {
			return err
		}
		test.Spec.Plugin = secondPlugin
		return k8sClient.Update(ctx, &test)
	})
	if err != nil {
		t.Fatalf("repointing NodeTest %s to %s: %v", testName, secondPlugin, err)
	}
	usageIs(firstPlugin, 0)
	usageIs(secondPlugin, 1)

	// Deleting the test drops the count of the plugin it used last.
	test := &nodehealthv1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{Name: testName, Namespace: testNamespace}}
	if err := k8sClient.Delete(ctx, test); err != nil {
		t.Fatalf("deleting NodeTest %s: %v", testName, err)
	}
	usageIs(secondPlugin, 0)
}
