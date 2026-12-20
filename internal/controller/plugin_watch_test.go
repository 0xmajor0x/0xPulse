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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// TestPluginUsageOfMapsANodeTestToItsPlugins pins what a NodeTest event means
// for the usage count of a Plugin: the create and the delete move one count,
// a repoint hands the count from the plugin it left to the one it joined, and
// every event that cannot change who uses which plugin enqueues nothing.
func TestPluginUsageOfMapsANodeTestToItsPlugins(t *testing.T) {
	testAt := func(namespace, plugin string, generation int64) *v1alpha1.NodeTest {
		return newTest(namespace, "t", func(test *v1alpha1.NodeTest) {
			test.Spec.Plugin = plugin
			test.Generation = generation
		})
	}
	for _, tc := range []struct {
		name string
		old  client.Object
		next client.Object
		want []string
	}{
		{
			name: "a created test joins its plugin",
			next: testAt("ns", "echo", 1),
			want: []string{"ns/echo"},
		},
		{
			name: "a deleted test leaves its plugin",
			old:  testAt("ns", "echo", 1),
			want: []string{"ns/echo"},
		},
		{
			name: "a repointed test leaves one plugin and joins another",
			old:  testAt("ns", "echo", 1),
			next: testAt("ns", "echo2", 2),
			want: []string{"ns/echo", "ns/echo2"},
		},
		{
			name: "a repoint in another namespace stays in it",
			old:  testAt("other", "echo", 1),
			next: testAt("other", "echo2", 2),
			want: []string{"other/echo", "other/echo2"},
		},
		{
			name: "a spec change that keeps the plugin enqueues it once",
			old:  testAt("ns", "echo", 1),
			next: newTest("ns", "t", func(test *v1alpha1.NodeTest) {
				test.Spec.Schedule = "@every 2h"
				test.Generation = 2
			}),
			want: []string{"ns/echo"},
		},
		{
			name: "a status write of the test changes no usage",
			old:  testAt("ns", "echo", 2),
			next: testAt("ns", "echo", 2),
			want: nil,
		},
		{
			name: "anything that is not a NodeTest produces nothing",
			old:  &corev1.ConfigMap{},
			next: &corev1.ConfigMap{},
			want: nil,
		},
		{
			name: "two nils produce nothing",
			want: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := requestKeys(pluginUsageOf(tc.old, tc.next))
			if !slices.Equal(got, tc.want) {
				t.Errorf("pluginUsageOf() = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestNodeTestToPluginsEnqueuesTheUsage drives the event handler the
// controller registers, through a workqueue of its own: every kind of event
// lands on the queue exactly the way pluginUsageOf computes it.
func TestNodeTestToPluginsEnqueuesTheUsage(t *testing.T) {
	ctx := context.Background()
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	defer q.ShutDown()
	h := nodeTestToPlugins()
	created := newTest("ns", "t", nil)

	h.Create(ctx, event.TypedCreateEvent[client.Object]{Object: created}, q)
	if got := drainUsageQueue(t, q); !slices.Equal(got, []string{"ns/echo"}) {
		t.Errorf("a create enqueued %v, want ns/echo", got)
	}

	repointed := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.Plugin = "echo2" })
	repointed.Generation = 1
	h.Update(ctx, event.TypedUpdateEvent[client.Object]{ObjectOld: created, ObjectNew: repointed}, q)
	if got := drainUsageQueue(t, q); !slices.Equal(got, []string{"ns/echo", "ns/echo2"}) {
		t.Errorf("a repoint enqueued %v, want ns/echo and ns/echo2", got)
	}

	h.Update(ctx, event.TypedUpdateEvent[client.Object]{ObjectOld: created, ObjectNew: created}, q)
	if got := drainUsageQueue(t, q); len(got) != 0 {
		t.Errorf("an update without a generation change enqueued %v, want nothing", got)
	}

	h.Delete(ctx, event.TypedDeleteEvent[client.Object]{Object: created}, q)
	if got := drainUsageQueue(t, q); !slices.Equal(got, []string{"ns/echo"}) {
		t.Errorf("a delete enqueued %v, want ns/echo", got)
	}
}

// drainUsageQueue pops everything the handler put on the queue and returns
// the requests as "namespace/name".
func drainUsageQueue(t *testing.T, q workqueue.TypedRateLimitingInterface[reconcile.Request]) []string {
	t.Helper()
	var got []string
	for q.Len() > 0 {
		item, _ := q.Get()
		got = append(got, item.Namespace+"/"+item.Name)
		q.Done(item)
	}
	return got
}

// TestPluginUsageFollowsItsNodeTests walks the life of a NodeTest through the
// fake client and watches status.tests of the Plugin follow it: a Plugin
// alone reports 0, a test that joins it raises the count on the next
// reconcile, a repoint moves it to the second plugin, and a delete drops it
// again. No step announces anything: a change of usage is not an event.
func TestPluginUsageFollowsItsNodeTests(t *testing.T) {
	ctx := context.Background()
	second := echoPlugin("ns")
	second.Name = "echo2"
	c := newClient(t, echoPlugin("ns"), second)
	r := &PluginReconciler{Client: c, Recorder: record.NewFakeRecorder(64)}
	echoKey := client.ObjectKey{Namespace: "ns", Name: "echo"}
	echo2Key := client.ObjectKey{Namespace: "ns", Name: "echo2"}

	// A Plugin that was never used reports zero and is Ready.
	expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
	plugin := fetch(t, ctx, c, echoKey, &v1alpha1.Plugin{})
	if plugin.Status.Tests != 0 {
		t.Errorf("status.tests of an unused plugin = %d, want 0", plugin.Status.Tests)
	}
	if ready := findCondition(t, plugin.Status.Conditions, ConditionReady); ready.Status != metav1.ConditionTrue {
		t.Errorf("Ready = %q, want True on the first reconcile", ready.Status)
	}

	// A NodeTest joins the plugin: the count follows on the next reconcile,
	// and the Ready condition survives the second status write.
	first := newTest("ns", "a", nil)
	if err := c.Create(ctx, first); err != nil {
		t.Fatalf("creating NodeTest a: %v", err)
	}
	expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
	plugin = fetch(t, ctx, c, echoKey, &v1alpha1.Plugin{})
	if plugin.Status.Tests != 1 {
		t.Errorf("status.tests after the first NodeTest = %d, want 1", plugin.Status.Tests)
	}
	ready := findCondition(t, plugin.Status.Conditions, ConditionReady)
	if ready.Status != metav1.ConditionTrue || ready.Reason != "Accepted" {
		t.Errorf("Ready = %q/%q after the second reconcile, want True/Accepted", ready.Status, ready.Reason)
	}
	// A change of usage is not an event.
	requireEvents(t, r.Recorder)

	// A second test of the namespace raises the count again.
	other := newTest("ns", "b", nil)
	if err := c.Create(ctx, other); err != nil {
		t.Fatalf("creating NodeTest b: %v", err)
	}
	expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
	if got := fetch(t, ctx, c, echoKey, &v1alpha1.Plugin{}); got.Status.Tests != 2 {
		t.Errorf("status.tests after the second NodeTest = %d, want 2", got.Status.Tests)
	}

	// A test of another namespace that points at a plugin of the same name
	// is not a user of this one.
	elsewhere := newTest("other", "c", nil)
	if err := c.Create(ctx, elsewhere); err != nil {
		t.Fatalf("creating NodeTest c: %v", err)
	}
	expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
	if got := fetch(t, ctx, c, echoKey, &v1alpha1.Plugin{}); got.Status.Tests != 2 {
		t.Errorf("status.tests with a same-named test elsewhere = %d, want 2", got.Status.Tests)
	}

	// The second plugin reports zero while nobody uses it.
	expectReconcile(t, ctx, r, req("ns", "echo2"), ctrl.Result{}, nil)
	if got := fetch(t, ctx, c, echo2Key, &v1alpha1.Plugin{}); got.Status.Tests != 0 {
		t.Errorf("status.tests of the second plugin = %d, want 0", got.Status.Tests)
	}

	// The first test is repointed to the second plugin: the counts swap on
	// the next reconcile of each plugin.
	moved := fetch(t, ctx, c, client.ObjectKeyFromObject(first), &v1alpha1.NodeTest{})
	moved.Spec.Plugin = "echo2"
	if err := c.Update(ctx, moved); err != nil {
		t.Fatalf("repointing NodeTest a: %v", err)
	}
	expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
	if got := fetch(t, ctx, c, echoKey, &v1alpha1.Plugin{}); got.Status.Tests != 1 {
		t.Errorf("status.tests after the repoint = %d, want 1", got.Status.Tests)
	}
	expectReconcile(t, ctx, r, req("ns", "echo2"), ctrl.Result{}, nil)
	if got := fetch(t, ctx, c, echo2Key, &v1alpha1.Plugin{}); got.Status.Tests != 1 {
		t.Errorf("status.tests of the second plugin after the repoint = %d, want 1", got.Status.Tests)
	}

	// Deleting the repointed test drops the count of its plugin.
	if err := c.Delete(ctx, first); err != nil {
		t.Fatalf("deleting NodeTest a: %v", err)
	}
	expectReconcile(t, ctx, r, req("ns", "echo2"), ctrl.Result{}, nil)
	if got := fetch(t, ctx, c, echo2Key, &v1alpha1.Plugin{}); got.Status.Tests != 0 {
		t.Errorf("status.tests after the delete = %d, want 0", got.Status.Tests)
	}
	// The same for the test that stayed with the first plugin.
	if err := c.Delete(ctx, other); err != nil {
		t.Fatalf("deleting NodeTest b: %v", err)
	}
	expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
	if got := fetch(t, ctx, c, echoKey, &v1alpha1.Plugin{}); got.Status.Tests != 0 {
		t.Errorf("status.tests after the last delete = %d, want 0", got.Status.Tests)
	}

	// Nothing over the whole sequence was announced.
	requireEvents(t, r.Recorder)
}
