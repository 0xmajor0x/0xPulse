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
	"io"
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// countingPodDeletes wraps c so that every Delete of a Pod is counted; with
// fail set, the first of them fails with errAPIDown, the way an API server
// that does not answer loses a delete.
func countingPodDeletes(c client.Client, fail bool) (client.WithWatch, *int) {
	count := new(int)
	return intercepting(c, interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			pod, ok := obj.(*corev1.Pod)
			if !ok {
				return cl.Delete(ctx, obj, opts...)
			}
			*count++
			if fail && *count == 1 {
				return errAPIDown
			}
			return cl.Delete(ctx, pod, opts...)
		},
	}), count
}

// TestCheckRunFinalPathCleansUpAfterAFinishedRun finishes a run on a path
// that never looks at its Pod — the Plugin or the NodeTest was deleted, the
// logs stayed unread past the grace period — and checks that the next pass,
// the final path of the reconciler, deletes the Pod. The pass that finishes
// the run writes the status and nothing else; the Pod is still there after
// it. The net writes no status either, and a Pod that is kept for debugging
// (KeepFailedPods with a run that did not succeed) stays.
func TestCheckRunFinalPathCleansUpAfterAFinishedRun(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	for _, tc := range []struct {
		name            string
		keep            bool
		noPlugin        bool
		noTest          bool
		logsUnavailable bool
		wantReason      string
	}{
		{"the Plugin was deleted while the run was active", false, true, false, false, engine.ReasonPluginNotFound},
		{"the Plugin was deleted and the Pod is kept for debugging", true, true, false, false, engine.ReasonPluginNotFound},
		{"the NodeTest was deleted while the run was active", false, false, true, false, engine.ReasonTestNotFound},
		{"the logs stayed unread past the grace period", false, false, false, true, engine.ReasonLogsUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			startedAgo := 10 * time.Second
			if tc.logsUnavailable {
				startedAgo = 2 * time.Minute
			}
			run := started("ns", "r1", "t", "w1", startedAgo, 1)
			pod := pluginPod(run, func(pod *corev1.Pod) {
				if tc.logsUnavailable {
					done(pod, corev1.PodSucceeded, 0)
				} else {
					pod.Status.Phase = corev1.PodRunning
				}
			})
			objects := []client.Object{node("w1", nil), run, pod}
			if !tc.noTest {
				objects = append(objects, newTest("ns", "t", nil))
			}
			if !tc.noPlugin {
				objects = append(objects, echoPlugin("ns"))
			}
			c := newClient(t, objects...)
			r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.KeepFailedPods = tc.keep })
			if tc.logsUnavailable {
				r.LogReader = func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
					return nil, errAPIDown
				}
			}
			key := client.ObjectKeyFromObject(run)

			// The first pass finishes the run on a path that never looks at
			// the Pod: the Pod is still there.
			expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
			requirePhase(t, ctx, c, key, v1alpha1.CheckRunError, tc.wantReason)
			requirePods(t, ctx, c, "ns", 1)

			// The next pass is the net: the Pod goes, and no status is
			// written. A kept Pod stays.
			before := fetch(t, ctx, c, key, &v1alpha1.CheckRun{})
			expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, nil)
			after := fetch(t, ctx, c, key, &v1alpha1.CheckRun{})
			if !reflect.DeepEqual(before.Status, after.Status) {
				t.Errorf("the net wrote the status:\nbefore %+v\nafter  %+v", before.Status, after.Status)
			}
			wantPods := 0
			if tc.keep {
				wantPods = 1
			}
			requirePods(t, ctx, c, "ns", wantPods)
		})
	}
}

// TestCheckRunFinalPathLeavesAloneWhatNeedsNoCleanup walks the final path
// over runs whose Pod needs nothing from it: a Pod that is gone is not
// deleted, a Pod that is already going away is not deleted a second time, a
// run that is being deleted is not touched at all — and the Pod of a
// succeeded run goes even under KeepFailedPods, which keeps only the Pods of
// runs that did not succeed.
func TestCheckRunFinalPathLeavesAloneWhatNeedsNoCleanup(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name        string
		keep        bool
		run         func() *v1alpha1.CheckRun
		pod         func(*corev1.Pod) // nil: there is no Pod
		wantDeletes int
		wantPods    int
	}{
		{
			name: "the Pod of a final run is already gone",
			run: func() *v1alpha1.CheckRun {
				return finishedRun("ns", "r1", "w1", time.Now(), v1alpha1.CheckRunSucceeded)
			},
			pod:         nil,
			wantDeletes: 0,
			wantPods:    0,
		},
		{
			name: "a succeeded run is cleaned even under KeepFailedPods",
			keep: true,
			run: func() *v1alpha1.CheckRun {
				return finishedRun("ns", "r1", "w1", time.Now(), v1alpha1.CheckRunSucceeded)
			},
			pod:         func(pod *corev1.Pod) { done(pod, corev1.PodSucceeded, 0) },
			wantDeletes: 1,
			wantPods:    0,
		},
		{
			name: "a final run that is being deleted is not touched",
			run: func() *v1alpha1.CheckRun {
				return deleting(finishedRun("ns", "r1", "w1", time.Now(), v1alpha1.CheckRunError))
			},
			pod:         func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodRunning },
			wantDeletes: 0,
			wantPods:    1,
		},
		{
			name: "the Pod of a final run is already going away",
			run: func() *v1alpha1.CheckRun {
				return finishedRun("ns", "r1", "w1", time.Now(), v1alpha1.CheckRunSucceeded)
			},
			pod: func(pod *corev1.Pod) {
				pod.Finalizers = []string{"example.com/hold"}
				pod.DeletionTimestamp = &metav1.Time{Time: time.Now()}
			},
			wantDeletes: 0,
			wantPods:    1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.run()
			objects := []client.Object{node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run}
			if tc.pod != nil {
				objects = append(objects, pluginPod(run, tc.pod))
			}
			base := newClient(t, objects...)
			c, deletes := countingPodDeletes(base, false)
			r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.KeepFailedPods = tc.keep })

			expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, nil)
			if *deletes != tc.wantDeletes {
				t.Errorf("%d deletes of Pods, want %d", *deletes, tc.wantDeletes)
			}
			requirePods(t, ctx, base, "ns", tc.wantPods)
		})
	}
}

// TestCheckRunRetriesAFailedPodDeleteOnTheFinalPath fails the delete of the
// immediate cleanup once: the error goes back to the queue, and the next
// pass — the final path — retries the delete and the Pod goes, without a
// second status write.
func TestCheckRunRetriesAFailedPodDeleteOnTheFinalPath(t *testing.T) {
	ctx := context.Background()
	run := started("ns", "r1", "t", "w1", 10*time.Second, 1)
	base := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run,
		pluginPod(run, func(pod *corev1.Pod) { done(pod, corev1.PodSucceeded, 0) }))
	counting, deletes := countingPodDeletes(base, true)
	c, writes := countWritesOf(counting, "r1")
	r := newRunReconciler(c, passLine, nil)
	key := client.ObjectKeyFromObject(run)

	// The first pass records the outcome; its delete of the Pod fails, and
	// the error sends the reconcile back to the queue.
	expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, errAPIDown)
	if writes.status != 1 {
		t.Errorf("%d status writes, want 1", writes.status)
	}
	requirePhase(t, ctx, c, key, v1alpha1.CheckRunSucceeded, "")
	requirePods(t, ctx, base, "ns", 1)

	// The next pass is the net: the delete is retried, the Pod goes, and the
	// status of the run is left as it is.
	expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, nil)
	if *deletes != 2 {
		t.Errorf("%d deletes of Pods, want 2", *deletes)
	}
	if writes.status != 1 {
		t.Errorf("%d status writes after the net, want 1", writes.status)
	}
	requirePods(t, ctx, base, "ns", 0)
}
