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
	"reflect"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// refused is a final run the way a refusal at dispatch leaves it when the
// owner patch after the refusal failed: Error with the reason and the
// message of the refusal, finished, and without an owner reference.
func refused(name string) *v1alpha1.CheckRun {
	now := metav1.NewTime(time.Now())
	run := manualRun(name, "cp", v1alpha1.TriggerManual)
	run.Status = v1alpha1.CheckRunStatus{
		Phase:        v1alpha1.CheckRunError,
		Reason:       engine.ReasonNodeNotTargeted,
		Message:      `Node "cp" is not a target of NodeTest "t", so the manual run was refused`,
		FinishedTime: &now,
	}
	return run
}

// ownedByTest hands a run the NodeTest t as its controller owner, the way the
// API server serves a run the engine adopted.
func ownedByTest(run *v1alpha1.CheckRun) *v1alpha1.CheckRun {
	isController := true
	run.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: v1alpha1.GroupVersion.String(),
		Kind:       "NodeTest",
		Name:       "t",
		UID:        "test-uid",
		Controller: &isController,
	}}
	return run
}

// deleting stamps a deletion timestamp on a run, the way the API server does
// for an object whose finalizers hold it.
func deleting(run *v1alpha1.CheckRun) *v1alpha1.CheckRun {
	run.Finalizers = []string{"example.com/hold"}
	run.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	return run
}

// countingPatches wraps c so that every Patch on a CheckRun is counted, a
// failed one included; with fail set, every such patch fails.
func countingPatches(c client.Client, fail bool) (client.WithWatch, *int) {
	count := new(int)
	return intercepting(c, interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			_, isRun := obj.(*v1alpha1.CheckRun)
			if isRun {
				*count++
				if fail {
					return errAPIDown
				}
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	}), count
}

// countingWrites wraps c so that every Patch and Update on a CheckRun is
// counted: the pass over a final run must reach for nothing but reads.
func countingWrites(c client.Client) (client.WithWatch, *int) {
	count := new(int)
	return intercepting(c, interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, isRun := obj.(*v1alpha1.CheckRun); isRun {
				*count++
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, isRun := obj.(*v1alpha1.CheckRun); isRun {
				*count++
			}
			return cl.Update(ctx, obj, opts...)
		},
	}), count
}

// A final run is never active, so the executor never repeats its adoption:
// the reconcile that the status write of the refusal or of the outcome woke
// is the last chance. It adopts a final run that has no controller owner as
// long as its NodeTest exists, and the error of the patch is returned, so
// the retry comes back with the backoff of the controller. A run whose
// NodeTest is gone stays as it is, and the status of the run is never
// touched on the path. A run that is being deleted is left alone, and a
// pending run is dispatched and adopted as before.
func TestCheckRunAdoptsAFinalRunWithoutController(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) })
	test.UID = "test-uid"

	for _, tc := range []struct {
		name           string
		run            func() *v1alpha1.CheckRun
		withoutTest    bool
		failPatches    bool
		wantResult     ctrl.Result
		wantErr        error
		wantPatch      int
		wantOwned      bool
		wantStatusSame bool
		wantPods       int
	}{
		{
			name:           "a final run without an owner is adopted",
			run:            func() *v1alpha1.CheckRun { return refused("probe") },
			wantResult:     ctrl.Result{},
			wantPatch:      1,
			wantOwned:      true,
			wantStatusSame: true,
			wantPods:       0,
		},
		{
			name:           "a failed owner patch is returned for the retry",
			run:            func() *v1alpha1.CheckRun { return refused("probe") },
			failPatches:    true,
			wantResult:     ctrl.Result{},
			wantErr:        errAPIDown,
			wantPatch:      1,
			wantOwned:      false,
			wantStatusSame: true,
			wantPods:       0,
		},
		{
			name:           "a run whose NodeTest is gone is left as it is",
			run:            func() *v1alpha1.CheckRun { return refused("probe") },
			withoutTest:    true,
			wantResult:     ctrl.Result{},
			wantPatch:      0,
			wantOwned:      false,
			wantStatusSame: true,
			wantPods:       0,
		},
		{
			name:           "a final run that already has the controller is not patched",
			run:            func() *v1alpha1.CheckRun { return ownedByTest(refused("probe")) },
			wantResult:     ctrl.Result{},
			wantPatch:      0,
			wantOwned:      true,
			wantStatusSame: true,
			wantPods:       0,
		},
		{
			name:           "a final run that is being deleted is left alone",
			run:            func() *v1alpha1.CheckRun { return deleting(refused("probe")) },
			wantResult:     ctrl.Result{},
			wantPatch:      0,
			wantOwned:      false,
			wantStatusSame: true,
			wantPods:       0,
		},
		{
			name:           "a pending run is dispatched and adopted as before",
			run:            func() *v1alpha1.CheckRun { return manualRun("probe", "w1", v1alpha1.TriggerManual) },
			wantResult:     ctrl.Result{RequeueAfter: watchInterval},
			wantPatch:      1,
			wantOwned:      true,
			wantStatusSame: false,
			wantPods:       1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.run()
			// The run is seeded through the builder: Create of the fake client
			// does not keep a deletion timestamp, WithObjects does.
			objects := []client.Object{node("w1", nil), echoPlugin("ns"), test.DeepCopy(), run}
			if tc.withoutTest {
				objects = []client.Object{node("w1", nil), echoPlugin("ns"), run}
			}
			base := newClient(t, objects...)
			c, patches := countingPatches(base, tc.failPatches)
			r := newRunReconciler(c, passLine, nil)
			key := client.ObjectKey{Namespace: run.Namespace, Name: run.Name}
			before := fetch(t, ctx, base, key, &v1alpha1.CheckRun{})

			got, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Reconcile() error = %v, want %v", err, tc.wantErr)
			}
			if got != tc.wantResult {
				t.Errorf("Reconcile() = %+v, want %+v", got, tc.wantResult)
			}
			if *patches != tc.wantPatch {
				t.Errorf("%d patches on CheckRuns, want %d", *patches, tc.wantPatch)
			}
			after := fetch(t, ctx, base, key, &v1alpha1.CheckRun{})
			if metav1.IsControlledBy(after, test) != tc.wantOwned {
				t.Errorf("owner references = %+v, want controlled by the NodeTest: %t", after.OwnerReferences, tc.wantOwned)
			}
			if tc.wantStatusSame && !reflect.DeepEqual(before.Status, after.Status) {
				t.Errorf("the pass wrote the status:\nbefore %+v\nafter  %+v", before.Status, after.Status)
			}
			requirePods(t, ctx, base, "ns", tc.wantPods)
		})
	}
}

// TestCheckRunLeavesARunRefusedForAMissingTestAlone pins that a run refused
// with Error/TestNotFound is never adopted, not even when a NodeTest now
// carries the name it was created for (#109): the run is the history of no
// test, so adopting it would hand it to that test for the garbage collector
// to delete, and a retry could never make it right. The pass writes nothing.
func TestCheckRunLeavesARunRefusedForAMissingTestAlone(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) })
	now := metav1.NewTime(time.Now())
	run := manualRun("probe", "w1", v1alpha1.TriggerManual)
	run.Status = v1alpha1.CheckRunStatus{
		Phase:        v1alpha1.CheckRunError,
		Reason:       engine.ReasonTestNotFound,
		Message:      `NodeTest "t" was deleted before the run was dispatched`,
		FinishedTime: &now,
	}
	base := newClient(t, node("w1", nil), echoPlugin("ns"), test, run)
	c, writes := countingWrites(base)
	r := newRunReconciler(c, passLine, nil)
	key := client.ObjectKey{Namespace: run.Namespace, Name: run.Name}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if *writes != 0 {
		t.Errorf("%d writes on CheckRuns, want 0: the pass leaves the orphan as it is", *writes)
	}
	after := fetch(t, ctx, base, key, &v1alpha1.CheckRun{})
	if len(after.OwnerReferences) != 0 {
		t.Errorf("owner references = %+v, want none: a NodeTest created later under the same name never adopts the run",
			after.OwnerReferences)
	}
}
