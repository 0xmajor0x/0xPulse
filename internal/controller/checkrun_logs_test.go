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
	"io"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// TestCheckRunPollsTheLogsOfAFinishedPod drives the reconciler the way the
// controller drives it while a finished Pod keeps refusing to give up its
// logs: a reconcile that fails goes through the rate limiter of the work
// queue, a reconcile that asks for a requeue waits for the delay of the
// result. The run starts 65 s old — the moment its Pod has finished, at the
// default timeout of 60 s plus the reconcile that noticed it — so the grace
// of timeout + logGrace (90 s) ends 25 simulated seconds later, and the run
// must end Error/LogsUnavailable at the first reconcile after it: at most
// one watch interval past the grace, with no overshoot, because a poll does
// not pay the exponential backoff of the queue (#104).
//
// collect reads the wall clock through time.Since(startedAt(run)), so before
// every reconcile the test moves StartedTime of the run back by the
// simulated time the driver has advanced so far; the run then reads as 65 s
// old at the first step.
func TestCheckRunPollsTheLogsOfAFinishedPod(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("the kubelet is not answering")
	run := started("ns", "r1", "t", "w1", 65*time.Second, 1)
	base := run.Status.StartedTime.Time
	c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run,
		pluginPod(run, func(pod *corev1.Pod) { done(pod, corev1.PodSucceeded, 0) }))
	r := newRunReconciler(c, "", nil)
	reads, failed := 0, 0
	r.LogReader = func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
		reads++
		return nil, boom
	}
	key := client.ObjectKeyFromObject(run)
	request := req("ns", "r1")
	limiter := workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]()

	grace := time.Duration(v1alpha1.DefaultTimeoutSeconds)*time.Second + logGrace
	bound := grace + watchInterval

	// age is how old the run reads at the reconcile of the current step: 65 s
	// at the first, then one delay at a time. The fractions of a second the
	// wall clock adds are noise the assertion does not look at.
	age := 65 * time.Second
	steps := 0
	var final *v1alpha1.CheckRun
	for steps < 2000 && final == nil {
		steps++
		fresh := fetch(t, ctx, c, key, &v1alpha1.CheckRun{})
		fresh.Status.StartedTime = &metav1.Time{Time: base.Add(-(age - 65*time.Second))}
		if err := c.Status().Update(ctx, fresh); err != nil {
			t.Fatalf("moving StartedTime back for step %d: %v", steps, err)
		}
		res, err := r.Reconcile(ctx, request)
		var delay time.Duration
		if err != nil {
			failed++
			delay = limiter.When(request)
		} else {
			delay = res.RequeueAfter
			if delay == 0 {
				t.Fatalf("step %d returned no error and no requeue while the run is still active", steps)
			}
		}
		got := fetch(t, ctx, c, key, &v1alpha1.CheckRun{})
		if got.Status.Phase.Final() {
			final = got
			break
		}
		age += delay
	}

	if final == nil {
		t.Fatalf("the run never became final in %d steps (%d reads, %d of them failed reconciles)", steps, reads, failed)
	}
	if final.Status.Phase != v1alpha1.CheckRunError || final.Status.Reason != engine.ReasonLogsUnavailable {
		t.Errorf("the run is %s/%s after %d steps, want Error/%s", final.Status.Phase, final.Status.Reason, steps, engine.ReasonLogsUnavailable)
	}
	if finalAge := age; finalAge > bound {
		t.Errorf("the run ended at simulated age %s, want at most %s (timeout + logGrace + one watch interval)", finalAge, bound)
	}
	t.Logf("the run ended after %d steps (%d reads, %d failed reconciles through the rate limiter) at simulated age %s, bound %s",
		steps, reads, failed, age, bound)
}
