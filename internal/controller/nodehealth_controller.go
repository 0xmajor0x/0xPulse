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
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"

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
// +kubebuilder:rbac:groups=nodehealth.io,resources=checkruns,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile is part of the main Kubernetes reconciliation loop.
func (r *NodeHealthReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return requeueOnConflict(ctrl.Result{}, r.reconcile(ctx, req))
}

// reconcile aggregates the tests of the node named in the request and
// applies the actions of the tests it is failing. The state of every test is
// derived from the finished runs of the node - the CheckRuns the spec.node
// index lists, judged the way the NodeTest controller judges them - so a
// node the status report of a test leaves out (status.nodes[] is capped,
// issue #80) keeps its check, its health and its actions (#90).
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
	// The cache answers a list in an order that changes from one reconcile
	// to the next, and AddAction keeps the first action per key. Without an
	// order of our own, two failing tests that claim the same taint key or
	// label key would put a different value on the node each time, wake the
	// whole engine through the node fingerprint (T18) and flip the
	// InvalidAction events with it. By namespace and name, the plan, the
	// checks and the events are the same on every reconcile and replica
	// (issue #121); the first of a shared key is the lexically first
	// namespace/name.
	slices.SortFunc(tests.Items, func(a, b v1alpha1.NodeTest) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})

	// The finished runs of this node, in every namespace: NodeHealth is
	// cluster-scoped and the tests of several namespaces run on one node.
	var runs v1alpha1.CheckRunList
	if err := r.List(ctx, &runs, client.MatchingFields{CheckRunNodeIndex: node.Name}); err != nil {
		return err
	}
	history := historyByTest(runs.Items)

	status := v1alpha1.NodeHealthStatus{}
	plan := engine.NodePlan{}
	for i := range tests.Items {
		test := &tests.Items[i]
		// A test counts for the node when it targets it, whether or not the
		// node has an entry in its status report.
		if !engine.Targets(&node, &test.Spec) {
			continue
		}
		runsOfTest := history[client.ObjectKey{Namespace: test.Namespace, Name: test.Name}]
		engine.SortRuns(runsOfTest)
		settings := engine.SettingsOf(test)
		state := engine.DeriveNodeState(runsOfTest, settings.FailureThreshold, settings.SuccessThreshold)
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
	// The listed checks come out failing first, then by namespace and name
	// (the order of the sorted tests within each group), capped by count and
	// by bytes; what does not fit is counted, and the counters above stay
	// the numbers of the full set (issue #115).
	listed, omitted := engine.TrimCheckStates(status.Checks)
	status.Checks = listed
	status.ChecksListed = int32(len(listed))
	status.ChecksOmitted = int32(omitted)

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

// historyByTest groups the finished runs of one node by the NodeTest they
// belong to (namespace and name), converting each into the RunView the node
// state is replayed from. Runs that are not final, or final without a
// finishedTime, are not history and are left out.
func historyByTest(runs []v1alpha1.CheckRun) map[client.ObjectKey][]engine.RunView {
	history := make(map[client.ObjectKey][]engine.RunView, len(runs))
	for i := range runs {
		run := &runs[i]
		view, finished := runViewOf(run)
		if !finished {
			continue
		}
		key := client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.Test}
		history[key] = append(history[key], view)
	}
	return history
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
// reconciled when its node, the NodeHealth itself, a run of its node changes
// phase, or a NodeTest changes what the derivation reads from it.
func (r *NodeHealthReconciler) SetupWithManager(mgr ctrl.Manager, concurrency int) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.NodeHealth{}).
		Named("nodehealth").
		Watches(&corev1.Node{}, &handler.EnqueueRequestForObject{}, builder.WithPredicates(nodeUpdatesOnly())).
		Watches(&v1alpha1.CheckRun{}, handler.EnqueueRequestsFromMapFunc(checkRunToNodeHealth),
			builder.WithPredicates(checkRunPhaseChanged())).
		Watches(&v1alpha1.NodeTest{}, nodeTestEvents{Client: r.Client}).
		WithOptions(controller.Options{MaxConcurrentReconciles: concurrency}).
		Complete(r)
}
