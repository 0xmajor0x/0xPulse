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

package engine

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

const (
	metricsPrefix  = "node_health_engine_"
	labelNamespace = "namespace"
	labelNode      = "node"
	labelReason    = "reason"
	labelTest      = "test"
)

var (
	checkRunsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: metricsPrefix + "check_runs_total",
		Help: "CheckRuns that reached a final phase, by phase and reason.",
	}, []string{labelNamespace, labelTest, labelNode, "trigger", "phase", labelReason})
	checkRunDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    metricsPrefix + "check_run_duration_seconds",
		Help:    "Time from dispatch to the final phase of a CheckRun.",
		Buckets: []float64{0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300},
	}, []string{labelNamespace, labelTest, labelNode})
	checkRunQueue = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    metricsPrefix + "check_run_queue_seconds",
		Help:    "Time a CheckRun spent in the queue before it was dispatched.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300},
	}, []string{labelNamespace, labelTest})
	checkRunsActive = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: metricsPrefix + "check_runs_active",
		Help: "CheckRuns that are pending or running.",
	}, []string{"phase"})
	nodeVerdict = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: metricsPrefix + "node_verdict",
		Help: "1 for every node a NodeTest targets, labelled with the node's verdict and whether it is failing.",
	}, []string{"namespace", labelTest, labelNode, "verdict", "failing"})
	pluginMetric = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: metricsPrefix + "plugin_metric",
		Help: "The metrics plugins report, e.g. taints. Stale series are removed when the NodeTest or the node is deleted.",
	}, []string{"namespace", labelTest, labelNode, "plugin", "metric"})
	nodeHealth = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: metricsPrefix + "node_health",
		Help: "1 for every node, labelled with its health. Stale series are removed when the node is deleted.",
	}, []string{labelNode, "health"})
	dispatchCapacity = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: metricsPrefix + "dispatch_capacity",
		Help: "Configured concurrency limits of the queue dispatcher; 0 means unlimited.",
	}, []string{"limit"})
	dispatchPasses = prometheus.NewCounter(prometheus.CounterOpts{
		Name: metricsPrefix + "dispatch_passes_total",
		Help: "Dispatch passes the dispatcher ran: one walk over the Pending and Running runs of the queue.",
	})
	dispatchDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    metricsPrefix + "dispatch_duration_seconds",
		Help:    "How long one dispatch pass took, from the cooldown check to the last admission.",
		Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
	})
)

func init() {
	metrics.Registry.MustRegister(
		checkRunsTotal, checkRunDuration, checkRunQueue, checkRunsActive,
		nodeVerdict, pluginMetric, nodeHealth, dispatchCapacity,
		dispatchPasses, dispatchDuration,
	)
}

// SetDispatchCapacity publishes the configured concurrency limits.
func SetDispatchCapacity(global, perNode int) {
	dispatchCapacity.Reset()
	dispatchCapacity.WithLabelValues("global").Set(float64(global))
	dispatchCapacity.WithLabelValues("per_node").Set(float64(perNode))
}

// ObserveDispatch records that a run left the queue.
func ObserveDispatch(run *v1alpha1.CheckRun, waited float64) {
	checkRunQueue.WithLabelValues(run.Namespace, run.Spec.Test).Observe(waited)
}

// ObserveDispatchPass records that the dispatcher ran one pass of the queue
// and how long the pass took.
func ObserveDispatchPass(duration float64) {
	dispatchPasses.Inc()
	dispatchDuration.Observe(duration)
}

// CountRun counts a run that reached its final phase, by phase and reason.
// Every final run goes through it exactly once, also a run refused at
// dispatch that never started and carries no duration.
func CountRun(run *v1alpha1.CheckRun, trigger string) {
	checkRunsTotal.WithLabelValues(run.Namespace, run.Spec.Test, run.Spec.Node, trigger, string(run.Status.Phase), run.Status.Reason).Inc()
}

// ObserveRun records a run that started and reached its final phase: it
// counts the run and observes how long it took.
func ObserveRun(run *v1alpha1.CheckRun, trigger string, duration float64) {
	CountRun(run, trigger)
	checkRunDuration.WithLabelValues(run.Namespace, run.Spec.Test, run.Spec.Node).Observe(duration)
}

// SetActive publishes how many runs are pending and running.
func SetActive(pending, running int) {
	checkRunsActive.Reset()
	checkRunsActive.WithLabelValues(string(v1alpha1.CheckRunPending)).Set(float64(pending))
	checkRunsActive.WithLabelValues(string(v1alpha1.CheckRunRunning)).Set(float64(running))
}

// SetTestStates replaces the series of a NodeTest with its current node
// states and the metrics their plugins reported.
func SetTestStates(test *v1alpha1.NodeTest, plugin string) {
	nodeVerdict.DeletePartialMatch(prometheus.Labels{labelNamespace: test.Namespace, labelTest: test.Name})
	pluginMetric.DeletePartialMatch(prometheus.Labels{labelNamespace: test.Namespace, labelTest: test.Name})
	for _, state := range test.Status.Nodes {
		verdict := string(state.Verdict)
		if verdict == "" {
			verdict = "None"
		}
		nodeVerdict.WithLabelValues(test.Namespace, test.Name, state.Name, verdict, formatBool(state.Failing)).Set(1)
		for metric, value := range state.Metrics {
			pluginMetric.WithLabelValues(test.Namespace, test.Name, state.Name, plugin, metric).Set(value)
		}
	}
}

// DeleteTest removes the series of a NodeTest that is gone: the verdicts and
// plugin metrics of its nodes and every run series it accumulated. A counter
// of a test that is deleted and created again under the same name starts at
// zero.
func DeleteTest(namespace, name string) {
	ofTest := prometheus.Labels{labelNamespace: namespace, labelTest: name}
	nodeVerdict.DeletePartialMatch(ofTest)
	pluginMetric.DeletePartialMatch(ofTest)
	checkRunsTotal.DeletePartialMatch(ofTest)
	checkRunDuration.DeletePartialMatch(ofTest)
	checkRunQueue.DeletePartialMatch(ofTest)
}

// SetNodeHealth replaces the series of a node with its current health.
func SetNodeHealth(node string, health v1alpha1.Health) {
	nodeHealth.DeletePartialMatch(prometheus.Labels{labelNode: node})
	if health != "" {
		nodeHealth.WithLabelValues(node, string(health)).Set(1)
	}
}

// DeleteNodeHealth removes the series of a node that is gone, from every
// family that carries the node label. The queue histogram has no node label
// and stays with its test.
func DeleteNodeHealth(node string) {
	ofNode := prometheus.Labels{labelNode: node}
	nodeHealth.DeletePartialMatch(ofNode)
	nodeVerdict.DeletePartialMatch(ofNode)
	pluginMetric.DeletePartialMatch(ofNode)
	checkRunsTotal.DeletePartialMatch(ofNode)
	checkRunDuration.DeletePartialMatch(ofNode)
}

func formatBool(b bool) string {
	if b {
		return "true"
	}
	return "false"
}
