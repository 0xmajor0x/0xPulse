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
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// worstMetrics is 128 metric names of 128 bytes, the caps of ParseResult.
func worstMetrics() map[string]float64 {
	metrics := make(map[string]float64, engine.MaxResultMetrics)
	for i := range engine.MaxResultMetrics {
		metrics[fmt.Sprintf("%03d_%s", i, strings.Repeat("m", engine.MaxMetricNameLength-4))] = float64(i)
	}
	return metrics
}

// A report of metric-heavy nodes busts the byte budget of status.nodes[]
// long before the count cap: the reconcile goes through, reports what it
// left out, and the marshaled entries stay within the budget. Without the
// budget (main) all 150 entries went into the status, which the API server
// refused with "Request entity too large" past about 80 such nodes - an
// error, not a conflict - so the status never moved again.
func TestNodeTestKeepsTheStatusWithinTheByteBudget(t *testing.T) {
	ctx := context.Background()
	const targets = 150
	name := func(i int) string { return fmt.Sprintf("n%04d", i) }

	objects := make([]client.Object, 0, targets+targets+2)
	for i := range targets {
		objects = append(objects, node(name(i), map[string]string{"pool": "worst"}))
	}
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.DeferFirstRun = true
		test.Spec.NodeSelector = map[string]string{"pool": "worst"}
		test.Spec.FailureThreshold = enginePtr(int32(1))
	})
	for i := range targets {
		run := finishedRun("ns", "run-"+name(i), name(i), time.Now().Add(-time.Minute), v1alpha1.CheckRunFailed)
		run.Status.Result.Summary = strings.Repeat("s", engine.MaxSummaryBytes)
		run.Status.Result.Metrics = worstMetrics()
		objects = append(objects, run)
	}
	objects = append(objects, echoPlugin("ns"), test)
	c := newClient(t, objects...)
	r := newNodeTestReconciler(c)

	reconcileOK(t, ctx, r, req("ns", "t"))

	got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
	wire, err := json.Marshal(got.Status.Nodes)
	if err != nil {
		t.Fatal(err)
	}
	if len(wire) > engine.MaxStatusNodesBytes {
		t.Errorf("status.nodes[] marshals to %d bytes, want at most %d", len(wire), engine.MaxStatusNodesBytes)
	}
	if int(got.Status.NodesOmitted) != targets-len(got.Status.Nodes) || got.Status.NodesOmitted == 0 {
		t.Errorf("nodesOmitted = %d over %d listed entries, want the %d the budget left out",
			got.Status.NodesOmitted, len(got.Status.Nodes), targets-len(got.Status.Nodes))
	}
	if int(got.Status.NodesListed) != len(got.Status.Nodes) {
		t.Errorf("nodesListed = %d, want %d", got.Status.NodesListed, len(got.Status.Nodes))
	}
	if len(got.Status.Nodes) == 0 || !got.Status.Nodes[0].Failing {
		t.Errorf("nodes[0] = %+v, want a failing node kept first", got.Status.Nodes)
	}
	// The cap touches the list, not the derivation: the summary counts every
	// target.
	if got.Status.Summary.Failing != targets || got.Status.Summary.Total != targets {
		t.Errorf("summary = %+v, want all %d targets failing", got.Status.Summary, targets)
	}
}
