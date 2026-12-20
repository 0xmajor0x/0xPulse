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
	"encoding/json"
	"fmt"
	"testing"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// The checks of a node are capped by count (issue #115): 1500 tests target
// the node, ten of them failing and spread through the names, so the
// failing-first order differs from the plain name order. The counters and
// the health stay the numbers of the full set, the list carries 1000 entries
// with the failing ones first, and what does not fit is counted. On main the
// list is uncapped: it would carry all 1500 entries and count none as
// omitted.
func TestNodeHealthCapsTheChecksOfABusyNode(t *testing.T) {
	ctx := context.Background()
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	const (
		total   = 1500
		failing = 10
		gap     = total / failing // 150: t0000, t0150, ... t1350 fail
	)
	objects := make([]client.Object, 0, 2*total+1)
	objects = append(objects, node("n1", nil))
	for i := range total {
		name := fmt.Sprintf("t%04d", i)
		objects = append(objects, newTest("load", name, nil))
		if i%gap == 0 {
			objects = append(objects, failedRun("load", name, "n1", name+".n1.r1", at))
		} else {
			objects = append(objects, passedRun("load", name, "n1", name+".n1.r1", at))
		}
	}
	c, w := trackWrites(newClient(t, objects...))
	r := newNodeHealthReconciler(c)
	key := req("", "n1")

	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	health := requireHealth(t, ctx, c, "n1", v1alpha1.HealthDegraded, engine.ReasonFailingTests)
	status := health.Status
	if status.Tests != total || status.Failing != failing || status.Passing != total-failing {
		t.Errorf("counters = %+v, want the numbers of the full set of %d tests", status, total)
	}
	if len(status.Checks) != engine.MaxStatusChecks || int(status.ChecksListed) != engine.MaxStatusChecks {
		t.Errorf("checks listed = %d (len %d), want %d", status.ChecksListed, len(status.Checks), engine.MaxStatusChecks)
	}
	if status.ChecksOmitted != total-engine.MaxStatusChecks {
		t.Errorf("checksOmitted = %d, want %d", status.ChecksOmitted, total-engine.MaxStatusChecks)
	}
	for i := range failing {
		check := &status.Checks[i]
		if !check.Failing || check.Name != fmt.Sprintf("t%04d", i*gap) {
			t.Errorf("check %d = %s/%s failing=%t, want the failing check t%04d first", i, check.Namespace, check.Name, check.Failing, i*gap)
		}
	}
	// The status stays writable: far below the 1.5 MiB the API server refuses.
	raw, err := json.Marshal(status)
	if err != nil {
		t.Fatalf("marshaling the status: %v", err)
	}
	if len(raw) >= 1500000 {
		t.Errorf("the status marshals to %d bytes, want it under the 1.5 MiB the API server refuses", len(raw))
	}

	// Nothing changed, so the second reconcile writes nothing.
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	if w.status != 1 {
		t.Errorf("%d status writes for two reconciles, want 1", w.status)
	}
}

// The checks of a node are capped by bytes (issue #115): 150 failing tests
// each report the worst-case result, 128 metrics of 128-byte names, about
// 18 KiB of JSON per check and about 2.6 MiB in total, more than the request
// the API server accepts. The listed checks stay under the byte budget, the
// cut is greedy, and the counters stay the numbers of the full set. On main
// the whole status is listed: it would marshal to the full 2.6 MiB, which a
// real cluster refuses with "Request entity too large", freezing the health,
// the counters and the events of the node.
func TestNodeHealthCapsTheChecksByBytes(t *testing.T) {
	ctx := context.Background()
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	const (
		total       = 150
		metricsEach = 128
	)
	objects := make([]client.Object, 0, 2*total+1)
	objects = append(objects, node("n1", nil))
	for i := range total {
		name := fmt.Sprintf("h%03d", i)
		run := runOf("heavy", name, "n1", name+".n1.r1", at, v1alpha1.CheckRunFailed, func(run *v1alpha1.CheckRun) {
			run.Status.Result = &v1alpha1.PluginResult{
				Status:  string(v1alpha1.VerdictFail),
				Summary: "the node is unhealthy",
				Metrics: worstCaseMetrics(metricsEach),
			}
		})
		objects = append(objects, newTest("heavy", name, nil), run)
	}
	c, w := trackWrites(newClient(t, objects...))
	r := newNodeHealthReconciler(c)
	key := req("", "n1")

	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	health := requireHealth(t, ctx, c, "n1", v1alpha1.HealthUnhealthy, engine.ReasonFailingTests)
	status := health.Status
	if status.Tests != total || status.Failing != total {
		t.Errorf("counters = %+v, want the numbers of the full set of %d failing tests", status, total)
	}
	if len(status.Checks) != int(status.ChecksListed) || status.ChecksOmitted == 0 {
		t.Fatalf("listed = %d, omitted = %d, want a cut list with the rest counted", status.ChecksListed, status.ChecksOmitted)
	}
	if first := status.Checks[0]; first.Namespace != "heavy" || first.Name != "h000" {
		t.Errorf("the first check = %s/%s, want heavy/h000: the beginning of the ordered list survives the cut", first.Namespace, first.Name)
	}

	// The kept entries stay under the byte budget, and the first omitted one
	// would have burst it.
	size := 0
	for i := range status.Checks {
		raw, err := json.Marshal(status.Checks[i])
		if err != nil {
			t.Fatalf("marshaling kept check %d: %v", i, err)
		}
		size += len(raw)
	}
	if size > engine.MaxStatusNodesBytes {
		t.Errorf("the kept checks marshal to %d bytes, want at most %d", size, engine.MaxStatusNodesBytes)
	}
	next := v1alpha1.NodeCheckState{
		Namespace: "heavy",
		Name:      fmt.Sprintf("h%03d", status.ChecksListed),
		Failing:   true,
		Summary:   "the node is unhealthy",
		Metrics:   worstCaseMetrics(metricsEach),
	}
	rawNext, err := json.Marshal(next)
	if err != nil {
		t.Fatalf("marshaling the next check: %v", err)
	}
	if size+len(rawNext) <= engine.MaxStatusNodesBytes {
		t.Errorf("the next check would still fit (%d + %d bytes), want a greedy cut at the budget", size, len(rawNext))
	}

	// The whole status stays far below the size the API server refuses.
	all, err := json.Marshal(status)
	if err != nil {
		t.Fatalf("marshaling the status: %v", err)
	}
	if len(all) >= 1500000 {
		t.Errorf("the status marshals to %d bytes, want it under the 1.5 MiB the API server refuses", len(all))
	}

	// Nothing changed, so the second reconcile writes nothing.
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	if w.status != 1 {
		t.Errorf("%d status writes for two reconciles, want 1", w.status)
	}
}

// worstCaseMetrics builds the largest metric map a plugin may report: n
// metric names of 128 characters each, the cap of ParseResult.
func worstCaseMetrics(n int) map[string]float64 {
	metrics := make(map[string]float64, n)
	for i := range n {
		metrics[fmt.Sprintf("%0128d", i)] = float64(i)
	}
	return metrics
}
