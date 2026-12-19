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

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// PluginReconciler reconciles a Plugin object. Plugins need no reconciliation
// to work: every CheckRun resolves its Plugin when it is dispatched. The
// controller only reports usage and announces image changes.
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

	if previousImage != "" && previousImage != plugin.Spec.Pod.Image && r.Recorder != nil {
		r.Recorder.Eventf(&plugin, corev1.EventTypeNormal, "PluginUpdated",
			"Image changed from %q to %q; the next CheckRun uses the new one", previousImage, plugin.Spec.Pod.Image)
	}
	if !apiequality.Semantic.DeepEqual(plugin.Status, status) {
		plugin.Status = status
		if err := r.Status().Update(ctx, &plugin); err != nil {
			return err
		}
	}
	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *PluginReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.Plugin{}).
		Named("plugin").
		WithOptions(controller.Options{MaxConcurrentReconciles: 2}).
		Complete(r)
}
