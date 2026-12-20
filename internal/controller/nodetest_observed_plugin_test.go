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
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// pluginVersion names the resourceVersion of the Plugin that
// status.observedPluginResourceVersion must carry after a case.
type pluginVersion int

const (
	// versionStored is what the field carried before the case.
	versionStored pluginVersion = iota
	// versionCurrent is the resourceVersion the client serves for the Plugin
	// at the end of the case.
	versionCurrent
	// versionPrevious is the resourceVersion the Plugin had before the case
	// changed it.
	versionPrevious
)

// TestNodeTestReportsTheVersionOfThePluginItRead pins
// status.observedPluginResourceVersion: the reconciler reports the Plugin it
// read, from the cache the dispatcher shares, and writes no status while that
// version stays the same. The hot-swap scenario of the integration suite
// waits for the field (issue #6): a run created after it equals the
// resourceVersion of a Plugin cannot run that Plugin as it was before.
func TestNodeTestReportsTheVersionOfThePluginItRead(t *testing.T) {
	ctx := context.Background()
	testKey := types.NamespacedName{Namespace: "ns", Name: "t"}
	pluginKey := types.NamespacedName{Namespace: "ns", Name: "echo"}

	for _, tc := range []struct {
		name string
		// plugin says that a Plugin exists when the first reconcile runs.
		plugin bool
		// stored is the value of status.observedPluginResourceVersion
		// before the case.
		stored string
		// between changes the Plugin between two reconciles; nil runs a
		// single reconcile.
		between func(t *testing.T, c client.Client)
		// want is the version the field must carry after the last
		// reconcile.
		want pluginVersion
		// writes is how many status updates the reconciler made in total.
		writes int
	}{
		{
			name:   "the Plugin is reported by the version it was read at",
			plugin: true,
			want:   versionCurrent,
			writes: 1,
		},
		{
			name:    "a reconcile that sees the same Plugin writes no status again",
			plugin:  true,
			between: func(*testing.T, client.Client) {},
			want:    versionCurrent,
			writes:  1,
		},
		{
			name:   "a changed Plugin is reported by its new version",
			plugin: true,
			between: func(t *testing.T, c client.Client) {
				plugin := &v1alpha1.Plugin{}
				if err := c.Get(ctx, pluginKey, plugin); err != nil {
					t.Fatal(err)
				}
				plugin.Spec.Pod.Args = []string{"echo changed"}
				if err := c.Update(ctx, plugin); err != nil {
					t.Fatal(err)
				}
			},
			want:   versionCurrent,
			writes: 2,
		},
		{
			name: "a Plugin that appears is reported",
			between: func(t *testing.T, c client.Client) {
				if err := c.Create(ctx, echoPlugin("ns")); err != nil {
					t.Fatal(err)
				}
			},
			want:   versionCurrent,
			writes: 2,
		},
		{
			name:   "no Plugin yet leaves an empty field empty",
			want:   versionStored,
			writes: 1,
		},
		{
			name:   "a Plugin that is missing leaves the last reported version in place",
			stored: "777",
			want:   versionStored,
			writes: 1,
		},
		{
			name:   "a deleted Plugin leaves its last version in place",
			plugin: true,
			between: func(t *testing.T, c client.Client) {
				gone := &v1alpha1.Plugin{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "echo"}}
				if err := c.Delete(ctx, gone); err != nil {
					t.Fatal(err)
				}
			},
			want:   versionPrevious,
			writes: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.DeferFirstRun = true })
			test.Status.ObservedPluginResourceVersion = tc.stored
			objects := []client.Object{node("w1", nil), test}
			if tc.plugin {
				objects = append(objects, echoPlugin("ns"))
			}
			c, writes := trackWrites(newClient(t, objects...))
			r := &NodeTestReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(64)}
			reconcile := func() {
				t.Helper()
				if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: testKey}); err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
			}

			reconcile()
			previous := ""
			if tc.plugin {
				previous = servedPluginVersion(t, c, pluginKey)
			}
			if tc.between != nil {
				tc.between(t, c)
				reconcile()
			}

			var updated v1alpha1.NodeTest
			if err := c.Get(ctx, testKey, &updated); err != nil {
				t.Fatal(err)
			}
			want := tc.stored
			switch tc.want {
			case versionCurrent:
				want = servedPluginVersion(t, c, pluginKey)
			case versionPrevious:
				want = previous
			}
			if got := updated.Status.ObservedPluginResourceVersion; got != want {
				t.Errorf("status.observedPluginResourceVersion = %q, want %q", got, want)
			}
			if writes.status != tc.writes {
				t.Errorf("%d status updates in total, want %d", writes.status, tc.writes)
			}
		})
	}
}

// servedPluginVersion is the resourceVersion the client serves for the Plugin.
// It fails when there is none, so that a comparison never passes on two empty
// strings.
func servedPluginVersion(t *testing.T, c client.Client, key types.NamespacedName) string {
	t.Helper()
	var plugin v1alpha1.Plugin
	if err := c.Get(context.Background(), key, &plugin); err != nil {
		t.Fatalf("getting Plugin %s: %v", key.Name, err)
	}
	if plugin.ResourceVersion == "" {
		t.Fatalf("the client serves no resourceVersion for Plugin %s", key.Name)
	}
	return plugin.ResourceVersion
}
