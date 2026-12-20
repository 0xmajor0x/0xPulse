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
	"k8s.io/apimachinery/pkg/fields"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// staleLists holds what the fake client answered for the two indexed lists of
// CheckRuns at the moment the test froze it.
type staleLists struct {
	pending v1alpha1.CheckRunList
	running v1alpha1.CheckRunList
}

// takeStaleSnapshot lists the Pending and the Running runs through c and
// freezes the answers — the picture an informer cache had at that moment.
func takeStaleSnapshot(t *testing.T, ctx context.Context, c client.Client) *staleLists {
	t.Helper()
	snap := &staleLists{}
	if err := c.List(ctx, &snap.pending, client.MatchingFields{CheckRunPhaseIndex: string(v1alpha1.CheckRunPending)}); err != nil {
		t.Fatalf("listing the pending runs for the snapshot: %v", err)
	}
	if err := c.List(ctx, &snap.running, client.MatchingFields{CheckRunPhaseIndex: string(v1alpha1.CheckRunRunning)}); err != nil {
		t.Fatalf("listing the running runs for the snapshot: %v", err)
	}
	return snap
}

// staleListClient wraps c so that, for as long as *lagging is true, a List of
// CheckRuns by the phase index answers with the frozen snapshot instead of
// what c holds now — the lag of an informer cache behind the writes of the
// reconciler (T8), which the strongly consistent fake client cannot show
// (T14). Any other list, and every call after the release, goes through to c.
func staleListClient(c client.Client, snap *staleLists, lagging *bool) client.WithWatch {
	return intercepting(c, interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			checkRuns, ok := list.(*v1alpha1.CheckRunList)
			if !ok || !*lagging {
				return cl.List(ctx, list, opts...)
			}
			var options client.ListOptions
			options.ApplyOptions(opts)
			switch {
			case options.FieldSelector != nil && options.FieldSelector.Matches(fields.Set{CheckRunPhaseIndex: string(v1alpha1.CheckRunPending)}):
				checkRuns.Items = copiedRuns(snap.pending.Items)
			case options.FieldSelector != nil && options.FieldSelector.Matches(fields.Set{CheckRunPhaseIndex: string(v1alpha1.CheckRunRunning)}):
				checkRuns.Items = copiedRuns(snap.running.Items)
			default:
				return cl.List(ctx, list, opts...)
			}
			return nil
		},
	})
}

// copiedRuns copies a slice of runs, so that a caller of the snapshot cannot
// reach into it.
func copiedRuns(items []v1alpha1.CheckRun) []v1alpha1.CheckRun {
	copied := make([]v1alpha1.CheckRun, 0, len(items))
	for i := range items {
		copied = append(copied, *items[i].DeepCopy())
	}
	return copied
}

// metricNameDispatchPasses is node_health_engine_dispatch_passes_total, the
// counter of the dispatcher passes.
const metricNameDispatchPasses = "node_health_engine_dispatch_passes_total"

// counterValue returns the value the named counter holds in the shared
// registry. The registry accumulates over the whole test binary, so a test
// reads it before and after its reconciles and compares the difference.
func counterValue(t *testing.T, name string) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering the metrics: %v", err)
	}
	var total float64
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			total += m.GetCounter().GetValue()
		}
	}
	return total
}

// TestCheckRunRefreshesTheActiveGaugeOnceTheCacheCaughtUp finishes a run
// while the lists of CheckRuns still answer with the picture from before the
// finish — the lag of an informer cache behind the writes of the reconciler
// (T8). While the lag lasts, the final reconcile republishes the stale
// picture and asks to be woken again; once the cache caught up, it publishes
// the truth and stops. A manager without the refresh returns after the finish
// without a requeue, and a cluster that went idle keeps the last value of the
// gauge forever (#107).
func TestCheckRunRefreshesTheActiveGaugeOnceTheCacheCaughtUp(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	run := started("ns", "r1", "t", "w1", 10*time.Second, 1)
	pod := pluginPod(run, func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodRunning })
	// The Plugin of the test is gone: the first pass ends the run as
	// Error/PluginNotFound, the simplest finish there is.
	base := newClient(t, node("w1", nil), newTest("ns", "t", nil), run, pod)
	c, writes := countWritesOf(base, "r1")
	// The snapshot is what the cache held while the run was active; the
	// wrapper serves it until the test releases it.
	snap := takeStaleSnapshot(t, ctx, base)
	lagging := false
	c = staleListClient(c, snap, &lagging)
	r := newRunReconciler(c, passLine, nil)
	key := client.ObjectKeyFromObject(run)

	// The first pass finishes the run.
	expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
	requirePhase(t, ctx, c, key, v1alpha1.CheckRunError, engine.ReasonPluginNotFound)

	// The cache still lists the run as Running: the final reconcile
	// republishes the stale picture and comes back with the watch interval.
	lagging = true
	expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
	requireGauge(t, "check_runs_active", map[string]string{"phase": string(v1alpha1.CheckRunRunning)}, 1)

	// The cache caught up: the truth goes out, and the reconcile is done.
	lagging = false
	expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, nil)
	requireGauge(t, "check_runs_active", map[string]string{"phase": string(v1alpha1.CheckRunPending)}, 0)
	requireGauge(t, "check_runs_active", map[string]string{"phase": string(v1alpha1.CheckRunRunning)}, 0)

	// One more look writes nothing and returns the same.
	written := *writes
	expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, nil)
	if *writes != written {
		t.Errorf("the last reconcile wrote %+v, want no write at all", *writes)
	}
}

// TestAFinishedRunRefreshesTheGaugeAfterAThrottledDispatch runs one run with
// a finished Pod through the dispatcher. The pass of the first reconcile
// publishes the queue as it read it — the run still Pending — and the run
// then finishes inside the same reconcile, whose dispatch call falls into the
// cooldown, so no second pass follows. The final reconcile of the run is what
// publishes the truth; without it the gauge would keep the queue of the last
// pass on a cluster that went idle (#107).
func TestAFinishedRunRefreshesTheGaugeAfterAThrottledDispatch(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	run := queued("ns", "r1", "t", "w1", time.Now())
	run.UID = "uid-r1"
	pod := pluginPod(run, func(pod *corev1.Pod) { done(pod, corev1.PodSucceeded, 0) })
	c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run, pod)
	// The clock advances 100 ms per read. The dispatch of the first reconcile
	// spends two reads on its pass; the dispatch that collect asks for after
	// the finish is then 200 ms into the 500 ms cooldown and is throttled.
	r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) {
		r.now = steppedClock(time.Now(), 100*time.Millisecond)
	})
	key := client.ObjectKeyFromObject(run)

	passes := counterValue(t, metricNameDispatchPasses)
	expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
	requirePhase(t, ctx, c, key, v1alpha1.CheckRunSucceeded, "")
	if got := counterValue(t, metricNameDispatchPasses) - passes; got != 1 {
		t.Fatalf("%s advanced by %v over the first reconcile, want 1: the dispatch of collect was not throttled", metricNameDispatchPasses, got)
	}
	// The pass read the queue before it started the run: the run still counts
	// as Pending.
	requireGauge(t, "check_runs_active", map[string]string{"phase": string(v1alpha1.CheckRunPending)}, 1)

	// No pass followed the finish; the final reconcile publishes the truth.
	expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, nil)
	requireGauge(t, "check_runs_active", map[string]string{"phase": string(v1alpha1.CheckRunPending)}, 0)
	requireGauge(t, "check_runs_active", map[string]string{"phase": string(v1alpha1.CheckRunRunning)}, 0)
}
