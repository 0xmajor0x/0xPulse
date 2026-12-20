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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// terminating marks a Pod as stuck in Terminating: a finalizer holds it, so
// the delete of the executor only stamps the DeletionTimestamp again and
// nobody ever removes it — the way a Pod on a node without a working kubelet
// stays until it is force-deleted.
func terminating(pod *corev1.Pod) {
	pod.Finalizers = []string{"example.com/hold"}
	pod.DeletionTimestamp = &metav1.Time{Time: time.Now()}
}

// TestCheckRunWhosePodIsStuckTerminating drives a Running run whose plugin Pod
// carries a DeletionTimestamp — a drain, an eviction, a manual delete — and is
// never removed. Inside the deadline the run keeps waiting for the Pod, exactly
// as for a Pod that is not going away; past the deadline the run ends TimedOut
// even though the Pod never finishes and never disappears, so a node whose
// kubelet is gone cannot pin queue slots forever.
func TestCheckRunWhosePodIsStuckTerminating(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	for _, tc := range []struct {
		name         string
		keep         bool
		startTimeout time.Duration
		run          func() *v1alpha1.CheckRun
		pod          func(*corev1.Pod)
		wantPhase    v1alpha1.CheckRunPhase
		wantReason   string
		wantMessage  string
		wantDeletes  int
		wantStatuses int
	}{
		{
			name:         "overdue: the run times out although the Pod never goes away",
			run:          func() *v1alpha1.CheckRun { return started("ns", "r1", "t", "w1", 2*time.Minute, 1) },
			pod:          terminating,
			wantPhase:    v1alpha1.CheckRunTimedOut,
			wantReason:   engine.ReasonDeadlineExceeded,
			wantMessage:  "the plugin Pod is being deleted and did not go away within 1m0s",
			wantDeletes:  1,
			wantStatuses: 1,
		},
		{
			name:         "overdue with KeepFailedPods: the run times out and the Pod is kept",
			keep:         true,
			run:          func() *v1alpha1.CheckRun { return started("ns", "r1", "t", "w1", 2*time.Minute, 1) },
			pod:          terminating,
			wantPhase:    v1alpha1.CheckRunTimedOut,
			wantReason:   engine.ReasonDeadlineExceeded,
			wantMessage:  "the plugin Pod is being deleted and did not go away within 1m0s",
			wantDeletes:  0,
			wantStatuses: 1,
		},
		{
			name:        "inside the deadline the run keeps waiting",
			run:         func() *v1alpha1.CheckRun { return started("ns", "r1", "t", "w1", 10*time.Second, 1) },
			pod:         terminating,
			wantPhase:   v1alpha1.CheckRunRunning,
			wantDeletes: 0,
		},
		{
			name:         "past the start timeout but inside the deadline: no PodStuck",
			startTimeout: time.Second,
			run:          func() *v1alpha1.CheckRun { return started("ns", "r1", "t", "w1", 10*time.Second, 1) },
			pod: func(pod *corev1.Pod) {
				waiting("ContainerCreating", "the kubelet is still creating the container")(pod)
				terminating(pod)
			},
			wantPhase:   v1alpha1.CheckRunRunning,
			wantDeletes: 0,
		},
		{
			name: "without StartedTime the deadline is judged from the creation time",
			run: func() *v1alpha1.CheckRun {
				run := started("ns", "r1", "t", "w1", 0, 1)
				run.Status.StartedTime = nil
				run.CreationTimestamp = metav1.Time{Time: time.Now().Add(-2 * time.Minute)}
				return run
			},
			pod:          terminating,
			wantPhase:    v1alpha1.CheckRunTimedOut,
			wantReason:   engine.ReasonDeadlineExceeded,
			wantMessage:  "the plugin Pod is being deleted and did not go away within 1m0s",
			wantDeletes:  1,
			wantStatuses: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.run()
			base := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run,
				pluginPod(run, tc.pod))
			counting, deletes := countingPodDeletes(base, false)
			c, writes := countWritesOf(counting, "r1")
			r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) {
				r.KeepFailedPods = tc.keep
				if tc.startTimeout != 0 {
					r.PodStartTimeout = tc.startTimeout
				}
			})
			key := client.ObjectKeyFromObject(run)

			expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
			got := requirePhase(t, ctx, c, key, tc.wantPhase, tc.wantReason)
			if tc.wantMessage != "" && got.Status.Message != tc.wantMessage {
				t.Errorf("status.message = %q, want %q", got.Status.Message, tc.wantMessage)
			}
			if writes.status != tc.wantStatuses {
				t.Errorf("%d status writes, want %d", writes.status, tc.wantStatuses)
			}
			if *deletes != tc.wantDeletes {
				t.Errorf("%d deletes of Pods, want %d", *deletes, tc.wantDeletes)
			}
			// The Pod is stuck terminating: the delete of the executor changes
			// nothing, and no pass removes it behind the run's back.
			requirePods(t, ctx, base, "ns", 1)
		})
	}
}
