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
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// The transition events of a NodeTest once the status cap is in play
// (issue #97). A node the status leaves out records nothing, in either
// direction, and a node the previous status did not list is a new target
// only when the previous status left nothing out.

// bigTargets is the shape of TestNodeTestKeepsStatusNodesUnderTheLimit: a
// test over targets named n0000 onwards, each with one finished failed run,
// so that every target is failing in the derivation of every reconcile. The
// test defers its first run, so no further runs are created.
func bigTargets(objects []client.Object, count int) ([]client.Object, *v1alpha1.NodeTest) {
	name := func(i int) string { return fmt.Sprintf("n%04d", i) }
	for i := range count {
		objects = append(objects, node(name(i), map[string]string{"pool": "big"}))
	}
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.NodeSelector = map[string]string{"pool": "big"}
		test.Spec.DeferFirstRun = true
		test.Spec.FailureThreshold = enginePtr(int32(1))
		test.Spec.SuccessThreshold = enginePtr(int32(1))
	})
	for i := range count {
		objects = append(objects, finishedRun("ns", "run-"+name(i), name(i), time.Now().Add(-time.Minute), v1alpha1.CheckRunFailed))
	}
	return objects, test
}

// A test whose failing targets do not fit into the status must not report
// the omitted ones again on every reconcile: they have no entry in the
// previous status, and the previous status left nodes out, so the engine
// cannot tell them from targets that have been failing all along. Without
// the fix each reconcile records two NodeCheckFailed events for the two
// omitted nodes (issue #97).
func TestNodeTransitionsOmittedFailingNodesStaySilent(t *testing.T) {
	ctx := context.Background()
	const targets = engine.MaxStatusNodes + 2
	name := func(i int) string { return fmt.Sprintf("n%04d", i) }

	objects, test := bigTargets(nil, targets)
	// The stored status is what the previous reconcile wrote: the first 1000
	// failing nodes by name, and two left out.
	test.Status.Nodes = make([]v1alpha1.NodeState, 0, engine.MaxStatusNodes)
	for i := range engine.MaxStatusNodes {
		test.Status.Nodes = append(test.Status.Nodes, v1alpha1.NodeState{Name: name(i), Verdict: v1alpha1.VerdictFail, Failing: true})
	}
	test.Status.NodesListed = engine.MaxStatusNodes
	test.Status.NodesOmitted = targets - engine.MaxStatusNodes
	objects = append(objects, echoPlugin("ns"), test)
	c := newClient(t, objects...)
	if err := c.Status().Update(ctx, test); err != nil {
		t.Fatal(err)
	}
	r := newNodeTestReconciler(c)
	key := req("ns", "t")

	// Two reconciles over the same history: not a single event, on either
	// of them.
	for range 2 {
		reconcileOK(t, ctx, r, key)
		requireEvents(t, r.Recorder)
	}

	got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
	if got.Status.NodesListed != engine.MaxStatusNodes || got.Status.NodesOmitted != targets-engine.MaxStatusNodes ||
		len(got.Status.Nodes) != engine.MaxStatusNodes {
		t.Fatalf("listed %d, omitted %d, %d entries; want %d listed and %d omitted",
			got.Status.NodesListed, got.Status.NodesOmitted, len(got.Status.Nodes), engine.MaxStatusNodes, targets-engine.MaxStatusNodes)
	}
	// The omitted nodes are still counted: the summary is derived from every
	// target, the status cap does not touch it.
	if got.Status.Summary.Failing != targets || got.Status.Summary.Total != targets {
		t.Errorf("summary = %+v, want all %d targets failing", got.Status.Summary, targets)
	}
	for i, state := range got.Status.Nodes {
		if state.Name != name(i) || !state.Failing {
			t.Errorf("nodes[%d] = %+v, want %s still failing", i, state, name(i))
		}
	}
}

// A listed failing node that the next status leaves out - because a target
// that joined pushed it beyond the cap - is still failing, but it crosses
// the cap: nothing is recorded for it, neither when it leaves the status nor
// on the reconcile after. The joiner itself is reported, since the previous
// status left nothing out (issue #97).
func TestNodeTransitionsListedNodeLeavingTheStatusWhileFailing(t *testing.T) {
	ctx := context.Background()
	name := func(i int) string { return fmt.Sprintf("n%04d", i) }

	objects, test := bigTargets(nil, engine.MaxStatusNodes+1)
	// The stored status lists n0001..n1000, all failing, and left nothing
	// out: n1000 is the listed node the next status omits, because n0000 -
	// which joined and failed after that status was written - sorts before
	// it and pushes it beyond the cap.
	test.Status.Nodes = make([]v1alpha1.NodeState, 0, engine.MaxStatusNodes)
	for i := range engine.MaxStatusNodes {
		test.Status.Nodes = append(test.Status.Nodes, v1alpha1.NodeState{Name: name(i + 1), Verdict: v1alpha1.VerdictFail, Failing: true})
	}
	test.Status.NodesListed = engine.MaxStatusNodes
	objects = append(objects, echoPlugin("ns"), test)
	c := newClient(t, objects...)
	if err := c.Status().Update(ctx, test); err != nil {
		t.Fatal(err)
	}
	r := newNodeTestReconciler(c)
	key := req("ns", "t")

	// The join is reported; the node the status leaves out is not.
	reconcileOK(t, ctx, r, key)
	requireEvents(t, r.Recorder, "Warning NodeCheckFailed Node n0000 fails: run-n0000 (Failed)")

	// On the next reconcile n1000 has no baseline (the previous status left
	// it out) and is still failing: nothing is recorded. Without the fix
	// this reconcile reports NodeCheckFailed for it.
	reconcileOK(t, ctx, r, key)
	requireEvents(t, r.Recorder)

	got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
	if got.Status.NodesListed != engine.MaxStatusNodes || got.Status.NodesOmitted != 1 {
		t.Fatalf("listed %d, omitted %d; want %d listed, n1000 omitted",
			got.Status.NodesListed, got.Status.NodesOmitted, engine.MaxStatusNodes)
	}
	// n1000 is still failing - the summary counts every target - and it is
	// out of the status without an event of its own.
	if got.Status.Summary.Failing != engine.MaxStatusNodes+1 {
		t.Errorf("summary.failing = %d, want %d", got.Status.Summary.Failing, engine.MaxStatusNodes+1)
	}
	for _, state := range got.Status.Nodes {
		if state.Name == name(engine.MaxStatusNodes) {
			t.Errorf("%s is still listed: %+v", state.Name, state)
		}
	}
}

// The recovery of a node the status omits records nothing. The engine never
// announced that node's failure - the status left it out - so announcing its
// recovery would report a transition that was never reported; its state
// shows in summary.failing and in the NodeHealth of the node. Pinned so that
// nobody "completes" the rule the other way round (issue #97).
func TestNodeTransitionsRecoveryOfAnOmittedNode(t *testing.T) {
	ctx := context.Background()
	name := func(i int) string { return fmt.Sprintf("n%04d", i) }

	objects, test := bigTargets(nil, engine.MaxStatusNodes)
	// n1000 recovers: its passed run finished after its failed one.
	objects = append(objects, node(name(engine.MaxStatusNodes), map[string]string{"pool": "big"}),
		finishedRun("ns", "fail-"+name(engine.MaxStatusNodes), name(engine.MaxStatusNodes), time.Now().Add(-2*time.Minute), v1alpha1.CheckRunFailed),
		finishedRun("ns", "pass-"+name(engine.MaxStatusNodes), name(engine.MaxStatusNodes), time.Now().Add(-time.Minute), v1alpha1.CheckRunSucceeded))
	// The stored status is what the previous reconcile wrote, when all 1001
	// targets were failing: the first 1000 by name listed, n1000 left out.
	test.Status.Nodes = make([]v1alpha1.NodeState, 0, engine.MaxStatusNodes)
	for i := range engine.MaxStatusNodes {
		test.Status.Nodes = append(test.Status.Nodes, v1alpha1.NodeState{Name: name(i), Verdict: v1alpha1.VerdictFail, Failing: true})
	}
	test.Status.NodesListed = engine.MaxStatusNodes
	test.Status.NodesOmitted = 1
	objects = append(objects, echoPlugin("ns"), test)
	c := newClient(t, objects...)
	if err := c.Status().Update(ctx, test); err != nil {
		t.Fatal(err)
	}
	r := newNodeTestReconciler(c)
	key := req("ns", "t")

	reconcileOK(t, ctx, r, key)
	requireEvents(t, r.Recorder)

	got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
	if got.Status.NodesOmitted != 1 {
		t.Fatalf("omitted = %d, want 1: n1000 recovered, and a passing node sorts after the failing ones", got.Status.NodesOmitted)
	}
	if got.Status.Summary.Failing != engine.MaxStatusNodes || got.Status.Summary.Pass != 1 || got.Status.Summary.Total != engine.MaxStatusNodes+1 {
		t.Errorf("summary = %+v, want %d failing and the recovered n1000 passing", got.Status.Summary, engine.MaxStatusNodes)
	}
}

// A target that joins a test with room in the status and fails at once is
// reported once: with nothing omitted, a node without a baseline is a new
// target (issue #97; unchanged behaviour).
func TestNodeTransitionsJoiningTargetThatFails(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.DeferFirstRun = true
		test.Spec.FailureThreshold = enginePtr(int32(1))
	})
	// w1 and w2 were the targets of the previous reconcile and passed; w3
	// joined afterwards and failed its first run.
	c := newClient(t, node("w1", nil), node("w2", nil), node("w3", nil), echoPlugin("ns"), test,
		finishedRun("ns", "run-w1", "w1", time.Now().Add(-3*time.Minute), v1alpha1.CheckRunSucceeded),
		finishedRun("ns", "run-w2", "w2", time.Now().Add(-3*time.Minute), v1alpha1.CheckRunSucceeded),
		finishedRun("ns", "run-w3", "w3", time.Now().Add(-time.Minute), v1alpha1.CheckRunFailed))
	test.Status.Nodes = []v1alpha1.NodeState{
		{Name: "w1", Verdict: v1alpha1.VerdictPass},
		{Name: "w2", Verdict: v1alpha1.VerdictPass},
	}
	if err := c.Status().Update(ctx, test); err != nil {
		t.Fatal(err)
	}
	r := newNodeTestReconciler(c)
	key := req("ns", "t")

	reconcileOK(t, ctx, r, key)
	requireEvents(t, r.Recorder, "Warning NodeCheckFailed Node w3 fails: run-w3 (Failed)")

	got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
	if got.Status.NodesOmitted != 0 || got.Status.NodesListed != 3 || len(got.Status.Nodes) != 3 {
		t.Fatalf("listed %d, omitted %d, %d entries; want all three targets listed",
			got.Status.NodesListed, got.Status.NodesOmitted, len(got.Status.Nodes))
	}
	for _, state := range got.Status.Nodes {
		if state.Name == "w3" && !state.Failing {
			t.Errorf("w3 = %+v, want it failing", state)
		}
	}
}

// A listed failing node that recovers and stays listed is reported as before
// (issue #97; unchanged behaviour).
func TestNodeTransitionsListedNodeRecovers(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.DeferFirstRun = true
		test.Spec.FailureThreshold = enginePtr(int32(1))
		test.Spec.SuccessThreshold = enginePtr(int32(1))
	})
	// w1 was failing in the previous status; a passed run has since arrived.
	c := newClient(t, node("w1", nil), echoPlugin("ns"), test,
		finishedRun("ns", "run-fail", "w1", time.Now().Add(-2*time.Minute), v1alpha1.CheckRunFailed),
		finishedRun("ns", "run-pass", "w1", time.Now().Add(-time.Minute), v1alpha1.CheckRunSucceeded))
	test.Status.Nodes = []v1alpha1.NodeState{{Name: "w1", Verdict: v1alpha1.VerdictFail, Failing: true}}
	if err := c.Status().Update(ctx, test); err != nil {
		t.Fatal(err)
	}
	r := newNodeTestReconciler(c)
	key := req("ns", "t")

	reconcileOK(t, ctx, r, key)
	requireEvents(t, r.Recorder, "Normal NodeRecovered Node w1 passes again: run-pass (Succeeded)")

	got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
	if got.Status.NodesOmitted != 0 || len(got.Status.Nodes) != 1 || got.Status.Nodes[0].Name != "w1" || got.Status.Nodes[0].Failing {
		t.Fatalf("nodes = %+v, omitted %d; want w1 listed and recovered", got.Status.Nodes, got.Status.NodesOmitted)
	}
}
