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
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// PluginReconciler reconciles a Plugin object. Plugins need no reconciliation
// to work: every CheckRun resolves its Plugin when it is dispatched. The
// controller only reports usage and announces image changes. The usage is a
// snapshot, so the controller also watches the NodeTests that can move it:
// without that watch the count would be stale from the first NodeTest on.
type PluginReconciler struct {
	client.Client
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=nodehealth.io,resources=plugins,verbs=get;list;watch
// +kubebuilder:rbac:groups=nodehealth.io,resources=plugins/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nodehealth.io,resources=nodetests,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile is part of the main Kubernetes reconciliation loop.
func (r *PluginReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return requeueOnConflict(ctrl.Result{}, r.reconcile(ctx, req))
}

func (r *PluginReconciler) reconcile(ctx context.Context, req ctrl.Request) error {
	var plugin v1alpha1.Plugin
	if err := r.Get(ctx, req.NamespacedName, &plugin); err != nil {
		return client.IgnoreNotFound(err)
	}

	var tests v1alpha1.NodeTestList
	if err := r.List(ctx, &tests, client.InNamespace(plugin.Namespace), client.MatchingFields{NodeTestPluginIndex: plugin.Name}); err != nil {
		return err
	}

	previousImage := plugin.Status.Image
	status := *plugin.Status.DeepCopy()
	status.ObservedGeneration = plugin.Generation
	status.Image = plugin.Spec.Pod.Image
	status.Tests = int32(len(tests.Items))
	meta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type:               ConditionReady,
		Status:             metav1.ConditionTrue,
		Reason:             "Accepted",
		Message:            "the plugin can be used by NodeTests",
		ObservedGeneration: plugin.Generation,
	})

	// The image change is decided while the previous status is still at hand
	// and recorded once the status write below has made it durable or no
	// write was needed (issue #156): a write that fails is a requeue, and
	// the retry records the event once, not once per failed attempt.
	var updatedMsg string
	if previousImage != "" && previousImage != plugin.Spec.Pod.Image {
		updatedMsg = fmt.Sprintf("Image changed from %q to %q; the next CheckRun uses the new one", previousImage, plugin.Spec.Pod.Image)
	}
	if !apiequality.Semantic.DeepEqual(plugin.Status, status) {
		plugin.Status = status
		if err := r.Status().Update(ctx, &plugin); err != nil {
			return err
		}
	}
	if updatedMsg != "" && r.Recorder != nil {
		r.Recorder.Eventf(&plugin, corev1.EventTypeNormal, "PluginUpdated", "%s", truncateUTF8(updatedMsg, 1000))
	}
	return nil
}

// SetupWithManager sets up the controller with the Manager. Besides the
// Plugin itself the controller watches the NodeTests whose events can move
// the usage count in the status: the create and the delete of a test, and the
// spec change that repoints a test from one plugin to another. A status write
// of a NodeTest changes no usage and reaches this controller never.
func (r *PluginReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.Plugin{}).
		Named("plugin").
		Watches(&v1alpha1.NodeTest{}, nodeTestToPlugins()).
		WithOptions(controller.Options{MaxConcurrentReconciles: 2}).
		Complete(r)
}

// nodeTestToPlugins maps the events of a NodeTest to the Plugins whose usage
// count the event can move. The generation check lives in pluginUsageOf;
// handler.Funcs forwards each kind of event to it, because a mapping built
// with handler.EnqueueRequestsFromMapFunc sees only the new object of an
// update and would miss the plugin a repointed test left.
func nodeTestToPlugins() handler.EventHandler {
	return &handler.Funcs{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueuePluginUsage(q, pluginUsageOf(nil, e.Object))
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueuePluginUsage(q, pluginUsageOf(e.ObjectOld, e.ObjectNew))
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueuePluginUsage(q, pluginUsageOf(e.Object, nil))
		},
	}
}

func enqueuePluginUsage(q workqueue.TypedRateLimitingInterface[reconcile.Request], requests []reconcile.Request) {
	for _, request := range requests {
		q.Add(request)
	}
}

// pluginUsageOf returns the deduplicated requests for the Plugins whose usage
// count a NodeTest event can change. Exactly one of old and next is nil on a
// create or a delete, and both are set on an update; an update produces
// requests only when metadata.generation moved, because the engine rewrites
// the status of a test on every pass and none of those writes changes who
// uses which plugin. A repointed test hands its count from the plugin it left
// to the one it joined, so both are enqueued; a spec change that keeps the
// plugin enqueues it once. Anything that is not a NodeTest produces nothing.
func pluginUsageOf(old, next client.Object) []reconcile.Request {
	previous := asNodeTest(old)
	test := asNodeTest(next)
	switch {
	case test == nil && previous == nil:
		return nil
	case test == nil:
		return []reconcile.Request{pluginOfTest(previous)}
	case previous == nil:
		return []reconcile.Request{pluginOfTest(test)}
	case previous.Generation == test.Generation:
		return nil
	}
	requests := []reconcile.Request{pluginOfTest(previous)}
	if joined := pluginOfTest(test); joined != requests[0] {
		requests = append(requests, joined)
	}
	return requests
}

// asNodeTest returns obj as a NodeTest, or nil when it is none.
func asNodeTest(obj client.Object) *v1alpha1.NodeTest {
	test, _ := obj.(*v1alpha1.NodeTest)
	return test
}

// pluginOfTest is the request of the Plugin a NodeTest uses: spec.plugin in
// the namespace of the test, never a plugin of the same name elsewhere.
func pluginOfTest(test *v1alpha1.NodeTest) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: test.Namespace, Name: test.Spec.Plugin}}
}
