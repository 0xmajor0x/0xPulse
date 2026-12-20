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
	"errors"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// The events of a NodeTest are recorded after the status write that makes
// their cause durable (issue #118): a conflict on the write is a requeue,
// and the retry records each event once, not twice.

// statusWritesFailWith wraps c so that the first failures status updates of a
// NodeTest fail with a fresh copy of newError.
func statusWritesFailWith(c client.Client, failures int, newError func() error) client.Client {
	seen := 0
	return intercepting(c, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, cl client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if _, isTest := obj.(*v1alpha1.NodeTest); isTest && subResource == "status" && seen < failures {
				seen++
				return newError()
			}
			return cl.SubResource(subResource).Update(ctx, obj, opts...)
		},
	})
}

// conflictOnStatus is the error of a status write that lost an optimistic
// concurrency race.
func conflictOnStatus() error {
	return apierrors.NewConflict(schema.GroupResource{Group: v1alpha1.GroupVersion.Group, Resource: "nodetests"}, "t", errors.New("another writer moved on"))
}

// A trigger whose status write is lost to a conflict is retried: the retry
// finds its runs already created, writes the status and records Triggered
// once, with the count of its own attempt. The trigger block of main
// recorded the event before the write, so the retry repeated it.
func TestNodeTestTriggeredEventWaitsForTheStatusWrite(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.DeferFirstRun = true
		test.Annotations = map[string]string{v1alpha1.AnnotationTrigger: "nonce-1"}
	})
	c := statusWritesFailWith(newClient(t, node("w1", nil), echoPlugin("ns"), test), 1, conflictOnStatus)
	r := newNodeTestReconciler(c)
	key := req("ns", "t")

	// The first attempt creates the runs and loses the write: no event.
	reconcileOK(t, ctx, r, key)
	requireEvents(t, r.Recorder)

	// The retry finds the run already created - the count of its own attempt
	// is 0 - writes the status and records the event once.
	reconcileOK(t, ctx, r, key)
	requireEvents(t, r.Recorder, "Normal Triggered Created 0 run(s) across 1 target node(s)")

	got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
	if got.Status.LastTrigger != "nonce-1" {
		t.Errorf("status.lastTrigger = %q, want nonce-1", got.Status.LastTrigger)
	}
	if names := requireRuns(t, c, "ns", 1); names[0] != engine.TriggerRunName("t", "w1", "nonce-1") {
		t.Errorf("CheckRun = %v, want the run of the nonce", names)
	}
}

// A transition whose status write is lost to a conflict is recomputed by the
// retry from the same history and the same baseline: exactly one
// NodeCheckFailed, not one per attempt.
func TestNodeTestTransitionEventWaitsForTheStatusWrite(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.DeferFirstRun = true
		test.Spec.FailureThreshold = enginePtr(int32(1))
	})
	c := statusWritesFailWith(newClient(t, node("w1", nil), echoPlugin("ns"), test,
		finishedRun("ns", "run-w1", "w1", time.Now().Add(-time.Minute), v1alpha1.CheckRunFailed)), 1, conflictOnStatus)
	r := newNodeTestReconciler(c)
	key := req("ns", "t")

	// The first attempt derives the transition and loses the write: no event.
	reconcileOK(t, ctx, r, key)
	requireEvents(t, r.Recorder)

	// The retry recomputes it from the same history and baseline and records
	// it once.
	reconcileOK(t, ctx, r, key)
	requireEvents(t, r.Recorder, "Warning NodeCheckFailed Node w1 fails: run-w1 (Failed)")

	got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
	if len(got.Status.Nodes) != 1 || got.Status.Nodes[0].Name != "w1" || !got.Status.Nodes[0].Failing {
		t.Errorf("nodes = %+v, want w1 listed and failing", got.Status.Nodes)
	}
}

// A status write that fails with anything but a conflict comes back as an
// error of the reconcile, and no event was recorded: the attempt made no
// change durable, so it says nothing.
func TestNodeTestRecordsNoEventWhenTheStatusWriteFails(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.DeferFirstRun = true
		test.Annotations = map[string]string{v1alpha1.AnnotationTrigger: "nonce-1"}
	})
	c := statusWritesFailWith(newClient(t, node("w1", nil), echoPlugin("ns"), test), 100, func() error {
		return apierrors.NewInternalError(errors.New("etcd is having a bad day"))
	})
	r := newNodeTestReconciler(c)

	if _, err := r.Reconcile(ctx, req("ns", "t")); err == nil {
		t.Fatal("Reconcile() error = nil, want the error of the status write")
	} else if apierrors.IsConflict(err) {
		t.Errorf("Reconcile() error = %v, want one that is not a conflict", err)
	}
	requireEvents(t, r.Recorder)
}
