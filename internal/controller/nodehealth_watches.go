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

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// checkRunToNodeHealth maps a CheckRun to the NodeHealth of the node it ran
// on: NodeHealths are named after their node, so spec.node is the name of the
// request. A run carries the verdict of one node, and that node is the only
// NodeHealth its result can change.
func checkRunToNodeHealth(_ context.Context, obj client.Object) []reconcile.Request {
	run, ok := obj.(*v1alpha1.CheckRun)
	if !ok || run.Spec.Node == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: run.Spec.Node}}}
}

// nodeTestEvents routes the NodeTest events that can change what a NodeHealth
// derives to the NodeHealths of the affected nodes. Create and delete pass;
// an update passes only when something the derivation depends on moved - the
// spec (metadata.generation: targets, thresholds, actions) or the shape of
// the status report (which nodes it lists, how many it left out). A status
// write that only moves verdicts, streaks or summaries is dropped: the run
// behind it already woke the NodeHealth through the CheckRun watch.
type nodeTestEvents struct {
	client.Client
}

// nodeTestUpdateRelevant reports whether an update of a NodeTest can change
// what a NodeHealth derives. The set of names is compared as a set: the list
// in status.nodes[] is ordered (failing nodes first), so a verdict that
// flips moves an entry without changing who is listed.
func nodeTestUpdateRelevant(old, next *v1alpha1.NodeTest) bool {
	if next.Generation != old.Generation {
		return true
	}
	if next.Status.NodesListed != old.Status.NodesListed || next.Status.NodesOmitted != old.Status.NodesOmitted {
		return true
	}
	return !slices.Equal(sortedNodeNames(old.Status.Nodes), sortedNodeNames(next.Status.Nodes))
}

// sortedNodeNames renders the names of node states as a sorted slice, so two
// lists compare as sets.
func sortedNodeNames(states []v1alpha1.NodeState) []string {
	names := make([]string, 0, len(states))
	for _, state := range states {
		names = append(names, state.Name)
	}
	slices.Sort(names)
	return names
}

// nodeHealthRequests returns the NodeHealths a NodeTest can affect: the nodes
// its status lists and, when the status leaves nodes out (it is capped,
// issue #80), every NodeHealth - any of them may be a target the report
// trimmed. The requests are deduplicated, a node can be both.
func (h nodeTestEvents) nodeHealthRequests(ctx context.Context, test *v1alpha1.NodeTest) []reconcile.Request {
	seen := make(map[string]bool, len(test.Status.Nodes))
	var requests []reconcile.Request
	add := func(name string) {
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	}
	for _, state := range test.Status.Nodes {
		add(state.Name)
	}
	if test.Status.NodesOmitted > 0 {
		var healths v1alpha1.NodeHealthList
		// A cache that cannot be read here only costs a wake that happens on
		// the next relevant event; the mapping must not fail the informer.
		if err := h.List(ctx, &healths); err == nil {
			for i := range healths.Items {
				add(healths.Items[i].Name)
			}
		}
	}
	return requests
}

// Create implements EventHandler: the NodeHealths of the listed nodes wake,
// plus every NodeHealth when the status leaves nodes out.
func (h nodeTestEvents) Create(ctx context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	test, ok := e.Object.(*v1alpha1.NodeTest)
	if !ok {
		return
	}
	for _, request := range h.nodeHealthRequests(ctx, test) {
		q.Add(request)
	}
}

// Update implements EventHandler: an irrelevant status write (a verdict, a
// streak, a summary) is dropped, the rest wakes the old and the new listed
// nodes, plus every NodeHealth when the new status leaves nodes out.
func (h nodeTestEvents) Update(ctx context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	old, oldOK := e.ObjectOld.(*v1alpha1.NodeTest)
	next, nextOK := e.ObjectNew.(*v1alpha1.NodeTest)
	if !oldOK || !nextOK || !nodeTestUpdateRelevant(old, next) {
		return
	}
	for _, request := range h.nodeHealthRequests(ctx, old) {
		q.Add(request)
	}
	for _, request := range h.nodeHealthRequests(ctx, next) {
		q.Add(request)
	}
}

// Delete implements EventHandler: the nodes the test listed keep their state
// derived, so they wake to drop its check.
func (h nodeTestEvents) Delete(ctx context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	test, ok := e.Object.(*v1alpha1.NodeTest)
	if !ok {
		return
	}
	for _, request := range h.nodeHealthRequests(ctx, test) {
		q.Add(request)
	}
}

// Generic implements EventHandler: a synthetic NodeTest event is handled like
// a creation, it carries no previous state.
func (h nodeTestEvents) Generic(ctx context.Context, e event.TypedGenericEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	test, ok := e.Object.(*v1alpha1.NodeTest)
	if !ok {
		return
	}
	for _, request := range h.nodeHealthRequests(ctx, test) {
		q.Add(request)
	}
}
