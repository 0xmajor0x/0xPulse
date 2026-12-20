//go:build integration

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

package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

const (
	// dispatchTestPrefix names the NodeTests of the dispatch scenario
	// ("dispatch-load-<n>") and, through the nodehealth.io/test label, their
	// CheckRuns.
	dispatchTestPrefix = "dispatch-load-"
	// dispatchTestCount is how many NodeTests the scenario creates. While the
	// window runs, most of their CheckRuns wait in the queue.
	dispatchTestCount = 40
	// dispatchPluginName is the shared Plugin of the dispatch scenario: a
	// busybox shell that sleeps long enough to keep the running slots busy
	// for the whole window.
	dispatchPluginName = "dispatch-sleep"
	// dispatchScenarioLabel marks the NodeTests the scenario created, so the
	// cleanup can delete them all with one call.
	dispatchScenarioLabel = "nhe.io/dispatch-test"
	// dispatchWindow is the one deliberate wait of the scenario: the pass
	// counter of the manager is sampled at its start and at its end.
	dispatchWindow = 20 * time.Second
	// dispatchPassLimit is the bound the scenario asserts. With the cooldown
	// of the dispatcher the manager runs at most two passes a second, so 40
	// passes is the ceiling of a quiet window; 100 leaves room for the
	// transitions at the start and the end. A manager without the cooldown
	// would count above 350 here: every one of the 36 waiting runs provokes
	// a full pass on each of its 2 s ticks.
	dispatchPassLimit = 100
)

// TestDispatchPassesAreBounded is the proof of issue #8 that CI runs: with
// 40 NodeTests whose runs wait in the queue, the dispatcher runs at most two
// passes a second, whatever the number of waiting runs asks for passes.
//
// The scenario fails against a manager without the cooldown in either of two
// ways: it does not export the pass counter at all, or, once it does, the
// window counts more passes than the bound allows.
func TestDispatchPassesAreBounded(t *testing.T) {
	ctx := context.Background()
	workers := readyWorkerNodes(t)
	// The deployed manager allows two runs per node, so the queue holds
	// running and waiting runs for the whole window.
	runningSlots := 2 * len(workers)
	t.Logf("dispatch bound: %d NodeTests over workers %v, every plugin sleeps 30s, window %s",
		dispatchTestCount, workers, dispatchWindow)

	// The cleanup runs on every path out of the test, also a failed one:
	// without it the leftover NodeTests keep dozens of waiting runs and their
	// plugin Pods alive and disturb every scenario after this one.
	t.Cleanup(func() { deleteScenarioObjects(t, dispatchScenarioLabel, dispatchPluginName, dispatchTestPrefix) })

	// The scrape needs an identity of its own and a tunnel to the metrics
	// endpoint (see setupMetricsScraper and startMetricsForward in
	// load_test.go). Set both up before the NodeTests, so that a broken setup
	// fails before dozens of objects are created.
	scrapeToken := setupMetricsScraper(t)
	fetcher := startMetricsForward(t, scrapeToken)

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: dispatchPluginName},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{"sleep 30"},
			},
		},
	})

	for i := range dispatchTestCount {
		createNodeTest(t, &nodehealthv1alpha1.NodeTest{
			ObjectMeta: metav1.ObjectMeta{
				Name:   fmt.Sprintf("%s%d", dispatchTestPrefix, i),
				Labels: map[string]string{dispatchScenarioLabel: "true"},
			},
			Spec: nodehealthv1alpha1.NodeTestSpec{
				Plugin:              dispatchPluginName,
				Schedule:            "@every 1h",
				IncludeControlPlane: boolPtr(false),
				NodeSelector:        map[string]string{"kubernetes.io/hostname": workers[i%len(workers)]},
			},
		})
	}

	// The window starts when every NodeTest has made its CheckRun and the
	// slots are full: the queue is then at its busiest and every pass is one
	// the waiting runs asked for.
	wantRuns := fmt.Sprintf("%d CheckRuns of the dispatch NodeTests to exist and %d to be Running",
		dispatchTestCount, runningSlots)
	waitUntil(t, loadRunsTimeout, wantRuns, func() (bool, error) {
		counts, err := runPhasesByTestPrefix(ctx, dispatchTestPrefix)
		if err != nil {
			return false, err
		}
		return counts.total() >= dispatchTestCount && counts.running == runningSlots, nil
	})

	before, _ := sampleManager(t, fetcher, passesLine)

	t.Logf("queue is full: counting the dispatch passes over %s; this wait is deliberate", dispatchWindow)
	time.Sleep(dispatchWindow)

	end, _ := sampleManager(t, fetcher, passesLine)

	passes, ok := end.lines[passesLine]
	if !ok {
		waiting := dispatchTestCount - runningSlots
		t.Fatalf("the manager does not export %s: no dispatch cooldown, and the %d waiting runs here are not bounded (#8)",
			passesLine, waiting)
	}
	count := passes - before.lines[passesLine]
	t.Logf("dispatch passes over the %s window: %d (bound %d)", dispatchWindow, int64(count), dispatchPassLimit)
	if count > dispatchPassLimit {
		waiting := dispatchTestCount - runningSlots
		t.Fatalf("%d dispatch passes in %s, want at most %d: more than two passes a second for %d waiting runs",
			int64(count), dispatchWindow, dispatchPassLimit, waiting)
	}
}
