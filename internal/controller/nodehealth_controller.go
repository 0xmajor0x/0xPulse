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
	"cmp"
	"context"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// NodeHealthReconciler reconciles a NodeHealth object. It keeps one
// NodeHealth per node that aggregates every NodeTest targeting the node, and
// applies the taint and label actions of the tests the node is failing.
type NodeHealthReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=nodehealth.io,resources=nodehealths,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=nodehealth.io,resources=nodehealths/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nodehealth.io,resources=nodetests,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile is part of the main Kubernetes reconciliation loop.
func (r *NodeHealthReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return requeueOnConflict(ctrl.Result{}, r.reconcile(ctx, req))
}

// reconcile aggregates the tests of the node named in the request and
// applies the actions of the tests it is failing.
func (r *NodeHealthReconciler) reconcile(ctx context.Context, req ctrl.Request) error {
	key := req.NamespacedName

	var node corev1.Node
	if err := r.Get(ctx, key, &node); err != nil {
		if !apierrors.IsNotFound(err) {
			return err
		}
		// The node is gone; its NodeHealth usually goes through the owner
		// reference, this covers the case where the GC did not run.
		engine.DeleteNodeHealth(req.Name)
		stale := &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: req.Name}}
		return client.IgnoreNotFound(r.Delete(ctx, stale))
	}

	var tests v1alpha1.NodeTestList
	if err := r.List(ctx, &tests); err != nil {
		return err
	}

	status := v1alpha1.NodeHealthStatus{}
	plan := engine.NodePlan{}
	for i := range tests.Items {
		test := &tests.Items[i]
		state, ok := stateOnNode(test, node.Name)
		if !ok {
			continue
		}
		status.Tests++
		status.Checks = append(status.Checks, v1alpha1.NodeCheckState{
			Namespace:   test.Namespace,
			Name:        test.Name,
			Verdict:     state.Verdict,
			Failing:     state.Failing,
			Since:       state.Since,
			LastRunTime: state.LastRunTime,
			Summary:     state.Summary,
			Metrics:     state.Metrics,
		})
		if state.Failing {
			status.Failing++
			plan.AddAction(test.Spec.Actions, test.Namespace, test.Name)
		} else if state.Verdict == v1alpha1.VerdictPass {
			status.Passing++
		}
		if !state.Failing && state.Verdict == v1alpha1.VerdictError {
			status.Errored++
		}
		if state.LastRunTime != nil && (status.LastEvaluatedTime == nil || state.LastRunTime.After(status.LastEvaluatedTime.Time)) {
			status.LastEvaluatedTime = state.LastRunTime
		}
	}
	slices.SortFunc(status.Checks, func(a, b v1alpha1.NodeCheckState) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})

	status.Kubelet = engine.KubeletState(&node)
	status.Health, status.Reason, status.Message = engine.AssessHealth(
		status.Kubelet.Ready, status.Passing, status.Failing, status.Errored, status.Tests)

	// Taints and labels the failing tests ask for. Only the nodehealth.io/
	// prefix is touched; everything else on the node is left alone.
	if taints, labels, changed := engine.PlanNode(&node, plan); changed {
		previous := node.DeepCopy()
		node.Spec.Taints = taints
		node.Labels = labels
		if err := r.Patch(ctx, &node, client.MergeFromWithOptions(previous, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
	}

	health := &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: node.Name}}
	err := r.Get(ctx, key, health)
	switch {
	case apierrors.IsNotFound(err):
		health.Labels = map[string]string{v1alpha1.LabelManaged: "true", v1alpha1.LabelNode: labelValue(node.Name)}
		// The garbage collector removes the NodeHealth with its node.
		health.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: node.Name, UID: node.UID}}
		if err := r.Create(ctx, health); err != nil {
			return err
		}
		// Status is a subresource and dropped by Create in a real cluster.
		health.Status = status
		if err := r.Status().Update(ctx, health); err != nil {
			return err
		}
	case err != nil:
		return err
	case !apiequality.Semantic.DeepEqual(health.Status, status):
		previous := health.Status.Health
		health.Status = status
		if err := r.Status().Update(ctx, health); err != nil {
			return err
		}
		r.announce(health, previous)
	}
	if r.Recorder != nil {
		for _, msg := range plan.Invalid {
			r.Recorder.Eventf(health, corev1.EventTypeWarning, "InvalidAction", "%s", truncateUTF8(msg, 1000))
		}
	}
	engine.SetNodeHealth(node.Name, status.Health)
	return nil
}

// stateOnNode returns the state of a NodeTest on a node and whether the test
// targets the node.
func stateOnNode(test *v1alpha1.NodeTest, node string) (v1alpha1.NodeState, bool) {
	for _, state := range test.Status.Nodes {
		if state.Name == node {
			return state, true
		}
	}
	return v1alpha1.NodeState{}, false
}

// announce reports a change of health as an Event on the NodeHealth.
func (r *NodeHealthReconciler) announce(health *v1alpha1.NodeHealth, previous v1alpha1.Health) {
	if r.Recorder == nil || health.Status.Health == previous || previous == "" {
		return
	}
	eventType, reason := corev1.EventTypeNormal, "Node"+string(health.Status.Health)
	if health.Status.Health != v1alpha1.HealthHealthy {
		eventType = corev1.EventTypeWarning
	}
	r.Recorder.Eventf(health, eventType, reason, "%s: %s", health.Status.Reason, health.Status.Message)
}

// SetupWithManager sets up the controller with the Manager. A NodeHealth is
// reconciled when its node, any NodeTest status or the NodeHealth itself
// changes.
func (r *NodeHealthReconciler) SetupWithManager(mgr ctrl.Manager, concurrency int) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.NodeHealth{}).
		Named("nodehealth").
		Watches(&corev1.Node{}, &handler.EnqueueRequestForObject{}, builder.WithPredicates(nodeUpdatesOnly())).
		Watches(&v1alpha1.NodeTest{}, handler.EnqueueRequestsFromMapFunc(testToNodes)).
		WithOptions(controller.Options{MaxConcurrentReconciles: concurrency}).
		Complete(r)
}

func testToNodes(_ context.Context, obj client.Object) []reconcile.Request {
	test, ok := obj.(*v1alpha1.NodeTest)
	if !ok {
		return nil
	}
	requests := make([]reconcile.Request, 0, len(test.Status.Nodes))
	for _, state := range test.Status.Nodes {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: state.Name}})
	}
	return requests
}
