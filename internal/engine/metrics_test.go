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
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// The metric families of the engine, as the registry exposes them.
const (
	metricRunsTotal     = metricsPrefix + "check_runs_total"
	metricRunDuration   = metricsPrefix + "check_run_duration_seconds"
	metricRunQueue      = metricsPrefix + "check_run_queue_seconds"
	metricRunsActive    = metricsPrefix + "check_runs_active"
	metricNodeVerdict   = metricsPrefix + "node_verdict"
	metricPluginMetric  = metricsPrefix + "plugin_metric"
	metricNodeHealth    = metricsPrefix + "node_health"
	metricDispatchLimit = metricsPrefix + "dispatch_capacity"
	metricDispatchPass  = metricsPrefix + "dispatch_passes_total"
	metricDispatchTook  = metricsPrefix + "dispatch_duration_seconds"
)

// The registry is shared by every test of the package, so each one reads
// only the series it created itself.
var (
	testLabels = map[string]string{"namespace": "metrics", "test": "states"}
	otherTest  = map[string]string{"namespace": "metrics", "test": "other"}
)

// gather reads the whole registry and fails the test when it does not gather
// cleanly, e.g. because a metric was registered or exported twice.
func gather(t *testing.T) []*dto.MetricFamily {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering the registry: %v", err)
	}
	return families
}

// family returns the family with name, or nil when it has no series at all.
func family(t *testing.T, name string) *dto.MetricFamily {
	t.Helper()
	for _, f := range gather(t) {
		if f.GetName() == name {
			return f
		}
	}
	return nil
}

// labelsOf returns the labels of a series.
func labelsOf(m *dto.Metric) map[string]string {
	labels := make(map[string]string, len(m.GetLabel()))
	for _, pair := range m.GetLabel() {
		labels[pair.GetName()] = pair.GetValue()
	}
	return labels
}

// matches reports whether labels carries every label of want.
func matches(labels, want map[string]string) bool {
	for name, value := range want {
		if labels[name] != value {
			return false
		}
	}
	return true
}

// series returns the series of f that carries exactly the labels want, or nil
// when there is none.
func series(f *dto.MetricFamily, want map[string]string) *dto.Metric {
	var found *dto.Metric
	for _, m := range f.GetMetric() {
		labels := labelsOf(m)
		if len(labels) == len(want) && matches(labels, want) {
			found = m
		}
	}
	return found
}

// requireSeries returns the one series of the metric that carries exactly the
// labels want and fails the test when it is gone.
func requireSeries(t *testing.T, name string, want map[string]string) *dto.Metric {
	t.Helper()
	f := family(t, name)
	m := series(f, want)
	if m == nil {
		have := make([]string, 0, len(f.GetMetric()))
		for _, other := range f.GetMetric() {
			have = append(have, fmt.Sprint(labelsOf(other)))
		}
		t.Fatalf("%s has no series %v, it has %s", name, want, have)
	}
	return m
}

// countSeries returns how many series of the metric carry the labels want.
func countSeries(t *testing.T, name string, want map[string]string) int {
	t.Helper()
	var count int
	for _, m := range family(t, name).GetMetric() {
		if matches(labelsOf(m), want) {
			count++
		}
	}
	return count
}

// gaugeValue returns the value of a counter or gauge series.
func gaugeValue(m *dto.Metric) float64 {
	return m.GetGauge().GetValue() + m.GetCounter().GetValue()
}

// value returns the value of the counter or gauge series of the metric with
// the labels want, or 0 when there is none.
func value(t *testing.T, name string, want map[string]string) float64 {
	t.Helper()
	if m := series(family(t, name), want); m != nil {
		return gaugeValue(m)
	}
	return 0
}

// histogramState is what the tests read off a histogram series.
type histogramState struct {
	count   uint64
	sum     float64
	buckets map[float64]uint64
}

// histogram returns the state of the histogram series of the metric with the
// labels want, or the zero state when there is none.
//
// Counters and histograms accumulate for the whole process, and the registry
// is shared by every run of every test of the package: the tests therefore
// compare what a call added to a series, never the series itself.
func histogram(t *testing.T, name string, want map[string]string) histogramState {
	t.Helper()
	state := histogramState{buckets: map[float64]uint64{}}
	if m := series(family(t, name), want); m != nil {
		h := m.GetHistogram()
		state.count, state.sum = h.GetSampleCount(), h.GetSampleSum()
		for _, bucket := range h.GetBucket() {
			state.buckets[bucket.GetUpperBound()] = bucket.GetCumulativeCount()
		}
	}
	return state
}

// since returns what was observed after the state before.
func (h histogramState) since(before histogramState) histogramState {
	added := histogramState{count: h.count - before.count, sum: h.sum - before.sum, buckets: map[float64]uint64{}}
	for le, count := range h.buckets {
		added.buckets[le] = count - before.buckets[le]
	}
	return added
}

// exerciseEverySetter leaves at least one series behind in every family.
func exerciseEverySetter() {
	run := &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: "warm", Name: "r1"},
		Spec:       v1alpha1.CheckRunSpec{Test: "warm", Node: "n1"},
		Status:     v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunSucceeded},
	}
	test := &v1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Namespace: "warm", Name: "warm"},
		Status: v1alpha1.NodeTestStatus{Nodes: []v1alpha1.NodeState{{
			Name: "n1", Verdict: v1alpha1.VerdictPass, Metrics: map[string]float64{"taints": 1},
		}}},
	}
	SetDispatchCapacity(20, 2)
	ObserveDispatch(run, 1)
	ObserveDispatchPass(0.001)
	ObserveRun(run, string(v1alpha1.TriggerSchedule), 1)
	SetActive(1, 1)
	SetTestStates(test, "echo")
	SetNodeHealth("n1", v1alpha1.HealthHealthy)
}

func TestEngineMetricsAreRegisteredOnce(t *testing.T) {
	exerciseEverySetter()

	want := []struct {
		name   string
		kind   dto.MetricType
		labels []string
	}{
		{metricRunsTotal, dto.MetricType_COUNTER, []string{"namespace", "test", "node", "trigger", "phase", "reason"}},
		{metricRunDuration, dto.MetricType_HISTOGRAM, []string{"namespace", "test", "node"}},
		{metricRunQueue, dto.MetricType_HISTOGRAM, []string{"namespace", "test"}},
		{metricRunsActive, dto.MetricType_GAUGE, []string{"phase"}},
		{metricNodeVerdict, dto.MetricType_GAUGE, []string{"namespace", "test", "node", "verdict", "failing"}},
		{metricPluginMetric, dto.MetricType_GAUGE, []string{"namespace", "test", "node", "plugin", "metric"}},
		{metricNodeHealth, dto.MetricType_GAUGE, []string{"node", "health"}},
		{metricDispatchLimit, dto.MetricType_GAUGE, []string{"limit"}},
		{metricDispatchPass, dto.MetricType_COUNTER, []string{}},
		{metricDispatchTook, dto.MetricType_HISTOGRAM, []string{}},
	}
	known := map[string]bool{}
	for _, w := range want {
		known[w.name] = true
		f := family(t, w.name)
		if f == nil {
			t.Errorf("the registry has no %s family", w.name)
			continue
		}
		if f.GetType() != w.kind {
			t.Errorf("%s is a %s, want %s", w.name, f.GetType(), w.kind)
		}
		if f.GetHelp() == "" {
			t.Errorf("%s has no help text", w.name)
		}
		// Gathering returns the label pairs sorted by name, so the label
		// names are compared as a set.
		var labels []string
		for _, pair := range f.GetMetric()[0].GetLabel() {
			labels = append(labels, pair.GetName())
		}
		slices.Sort(labels)
		if !slices.Equal(labels, slices.Sorted(slices.Values(w.labels))) {
			t.Errorf("%s has the labels %v, want %v", w.name, labels, w.labels)
		}
	}
	for _, f := range gather(t) {
		if strings.HasPrefix(f.GetName(), metricsPrefix) && !known[f.GetName()] {
			t.Errorf("%s is registered under the engine prefix but not part of the contract", f.GetName())
		}
	}

	// Registering the collectors again is refused instead of panicking, which
	// is what a second init would run into.
	for _, collector := range []prometheus.Collector{checkRunsTotal, checkRunDuration, checkRunQueue, checkRunsActive,
		nodeVerdict, pluginMetric, nodeHealth, dispatchCapacity, dispatchPasses, dispatchDuration} {
		if err := metrics.Registry.Register(collector); err == nil {
			t.Errorf("registering %T twice was accepted", collector)
		}
	}
	gather(t)
}

func TestSetDispatchCapacity(t *testing.T) {
	labels := func(limit string) map[string]string { return map[string]string{"limit": limit} }

	SetDispatchCapacity(20, 2)
	if got := gaugeValue(requireSeries(t, metricDispatchLimit, labels("global"))); got != 20 {
		t.Errorf("global capacity = %v, want 20", got)
	}
	if got := gaugeValue(requireSeries(t, metricDispatchLimit, labels("per_node"))); got != 2 {
		t.Errorf("per node capacity = %v, want 2", got)
	}
	if got := len(family(t, metricDispatchLimit).GetMetric()); got != 2 {
		t.Errorf("%d dispatch_capacity series, want one per limit", got)
	}

	// Zero means unlimited and is published as such; a reconfiguration
	// replaces the old series instead of adding to them.
	SetDispatchCapacity(0, 0)
	if got := gaugeValue(requireSeries(t, metricDispatchLimit, labels("global"))); got != 0 {
		t.Errorf("unlimited global capacity = %v, want 0", got)
	}
	if got := len(family(t, metricDispatchLimit).GetMetric()); got != 2 {
		t.Errorf("%d dispatch_capacity series after a reconfiguration, want 2", got)
	}
	SetDispatchCapacity(50, 5)
	if got := gaugeValue(requireSeries(t, metricDispatchLimit, labels("per_node"))); got != 5 {
		t.Errorf("per node capacity = %v, want 5", got)
	}
}

func TestObserveDispatchRecordsTheQueueTime(t *testing.T) {
	run := &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: "metrics", Name: "r1"},
		Spec:       v1alpha1.CheckRunSpec{Test: "dispatch", Node: "n1"},
	}
	labels := map[string]string{"namespace": "metrics", "test": "dispatch"}

	before := histogram(t, metricRunQueue, labels)
	ObserveDispatch(run, 0.5)
	ObserveDispatch(run, 1.5)
	added := histogram(t, metricRunQueue, labels).since(before)
	if added.count != 2 || added.sum != 2 {
		t.Errorf("queue time: %d observations adding up to %v, want 2 adding up to 2", added.count, added.sum)
	}
	for _, tc := range []struct {
		le    float64
		count uint64
	}{
		{0.25, 0}, {0.5, 1}, {1, 1}, {2.5, 2}, {300, 2},
	} {
		if got := added.buckets[tc.le]; got != tc.count {
			t.Errorf("%d runs waited at most %vs, want %d", got, tc.le, tc.count)
		}
	}

	// The queue time is a property of the test, not of the node or the run.
	before = histogram(t, metricRunQueue, labels)
	run.Spec.Node = "n2"
	ObserveDispatch(run, 1)
	if added = histogram(t, metricRunQueue, labels).since(before); added.count != 1 || added.sum != 1 {
		t.Errorf("queue time: %d observations adding up to %v, want 1 adding up to 1", added.count, added.sum)
	}

	// Another test has its own series.
	run.Spec.Test = "other"
	other := map[string]string{"namespace": "metrics", "test": "other"}
	before = histogram(t, metricRunQueue, other)
	ObserveDispatch(run, 9)
	if added = histogram(t, metricRunQueue, other).since(before); added.count != 1 || added.sum != 9 {
		t.Errorf("queue time of the other test: %d observations adding up to %v, want 1 adding up to 9", added.count, added.sum)
	}
}

// ObserveDispatchPass counts one call as one pass and records the duration
// once. Both collectors carry no labels: the pass is a property of the
// manager process, not of a test or a node.
func TestObserveDispatchPassCountsAndTimesThePass(t *testing.T) {
	labels := map[string]string{}

	beforePasses := value(t, metricDispatchPass, labels)
	beforeTook := histogram(t, metricDispatchTook, labels)
	ObserveDispatchPass(0.25)

	if got := value(t, metricDispatchPass, labels) - beforePasses; got != 1 {
		t.Errorf("one call added %v to %s, want 1", got, metricDispatchPass)
	}
	added := histogram(t, metricDispatchTook, labels).since(beforeTook)
	if added.count != 1 {
		t.Errorf("one call added %d observations to %s, want 1", added.count, metricDispatchTook)
	}
	if got := added.buckets[0.25]; got != 1 {
		t.Errorf("%d passes took at most 250ms, want 1", got)
	}
	if got := added.buckets[0.1]; got != 0 {
		t.Errorf("%d passes took at most 100ms, want 0", got)
	}
}

func TestObserveRunRecordsTheOutcome(t *testing.T) {
	run := &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: "metrics", Name: "r1"},
		Spec:       v1alpha1.CheckRunSpec{Test: "outcome", Node: "n1"},
	}
	succeeded := map[string]string{
		"namespace": "metrics", "test": "outcome", "node": "n1", "trigger": "Schedule", "phase": "Succeeded", "reason": "",
	}
	failed := map[string]string{
		"namespace": "metrics", "test": "outcome", "node": "n1", "trigger": "Trigger", "phase": "Failed", "reason": "",
	}
	duration := map[string]string{"namespace": "metrics", "test": "outcome", "node": "n1"}

	beforeSucceeded, beforeFailed := value(t, metricRunsTotal, succeeded), value(t, metricRunsTotal, failed)
	beforeDuration := histogram(t, metricRunDuration, duration)

	run.Status.Phase = v1alpha1.CheckRunSucceeded
	ObserveRun(run, string(v1alpha1.TriggerSchedule), 1.25)
	run.Status.Phase = v1alpha1.CheckRunFailed
	ObserveRun(run, string(v1alpha1.TriggerByEvent), 3.75)
	// The counter has no memory of runs: recording the same run again counts
	// it again, which is why the controllers finalise a run exactly once.
	ObserveRun(run, string(v1alpha1.TriggerByEvent), 0)

	if got := value(t, metricRunsTotal, succeeded) - beforeSucceeded; got != 1 {
		t.Errorf("%v succeeded runs were counted, want 1", got)
	}
	if got := value(t, metricRunsTotal, failed) - beforeFailed; got != 2 {
		t.Errorf("%v failed runs were counted, want 2", got)
	}
	// Every outcome of a run has its own series; the duration does not.
	if got := countSeries(t, metricRunsTotal, map[string]string{"namespace": "metrics", "test": "outcome"}); got != 2 {
		t.Errorf("%d check_runs_total series for the test, want one per trigger and phase", got)
	}
	added := histogram(t, metricRunDuration, duration).since(beforeDuration)
	if added.count != 3 || added.sum != 5 {
		t.Errorf("run duration: %d observations adding up to %v, want 3 adding up to 5", added.count, added.sum)
	}
	if got := added.buckets[2.5]; got != 2 {
		t.Errorf("%d runs took at most 2.5s, want 2", got)
	}
}

// CountRun is the counting half of ObserveRun, callable on its own for the
// runs that never started: a run refused at dispatch carries a phase and a
// reason but no duration, and it counts like every other final run.
func TestCountRunCountsEveryFinalRun(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  *v1alpha1.CheckRun
		want map[string]string
	}{
		{
			name: "a run refused at dispatch",
			run: &v1alpha1.CheckRun{
				ObjectMeta: metav1.ObjectMeta{Namespace: "metrics", Name: "r1"},
				Spec:       v1alpha1.CheckRunSpec{Test: "count", Node: "n1", Trigger: v1alpha1.TriggerManual},
				Status:     v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunError, Reason: "TestNotFound"},
			},
			want: map[string]string{
				"namespace": "metrics", "test": "count", "node": "n1", "trigger": "Manual", "phase": "Error", "reason": "TestNotFound",
			},
		},
		{
			name: "a zero run counts under empty labels",
			run:  &v1alpha1.CheckRun{},
			want: map[string]string{
				"namespace": "", "test": "", "node": "", "trigger": "", "phase": "", "reason": "",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := value(t, metricRunsTotal, tc.want)
			CountRun(tc.run, string(tc.run.Spec.Trigger))
			if got := value(t, metricRunsTotal, tc.want) - before; got != 1 {
				t.Errorf("CountRun added %v to the series %v, want 1", got, tc.want)
			}
		})
	}
}

func TestSetActiveReplacesTheQueueOccupancy(t *testing.T) {
	pending := map[string]string{"phase": "Pending"}
	running := map[string]string{"phase": "Running"}

	SetActive(3, 2)
	if got := gaugeValue(requireSeries(t, metricRunsActive, pending)); got != 3 {
		t.Errorf("pending runs = %v, want 3", got)
	}
	if got := gaugeValue(requireSeries(t, metricRunsActive, running)); got != 2 {
		t.Errorf("running runs = %v, want 2", got)
	}
	if got := len(family(t, metricRunsActive).GetMetric()); got != 2 {
		t.Errorf("%d check_runs_active series, want one per phase", got)
	}

	// The counts are a snapshot: an idle queue reports zeros rather than
	// keeping the last value or dropping the series.
	SetActive(0, 0)
	for _, labels := range []map[string]string{pending, running} {
		if got := gaugeValue(requireSeries(t, metricRunsActive, labels)); got != 0 {
			t.Errorf("runs with the labels %v = %v, want 0", labels, got)
		}
	}
	SetActive(1, 0)
	if got := gaugeValue(requireSeries(t, metricRunsActive, running)); got != 0 {
		t.Errorf("running runs = %v, want 0", got)
	}
	if got := len(family(t, metricRunsActive).GetMetric()); got != 2 {
		t.Errorf("%d check_runs_active series, want 2", got)
	}
}

func TestSetTestStatesReplacesTheSeriesOfTheTest(t *testing.T) {
	verdict := func(node, value, failing string) map[string]string {
		return map[string]string{"namespace": "metrics", "test": "states", "node": node, "verdict": value, "failing": failing}
	}
	plugin := func(node, metric string) map[string]string {
		return map[string]string{"namespace": "metrics", "test": "states", "node": node, "plugin": "echo", "metric": metric}
	}

	test := &v1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{Namespace: "metrics", Name: "states"}}
	test.Status.Nodes = []v1alpha1.NodeState{
		{Name: "w1", Verdict: v1alpha1.VerdictPass, Metrics: map[string]float64{"taints": 0, "pressure": 1.5}},
		{Name: "w2", Verdict: v1alpha1.VerdictFail, Failing: true},
		{Name: "w3"}, // never ran: it has no verdict yet
	}
	SetTestStates(test, "echo")

	requireSeries(t, metricNodeVerdict, verdict("w1", "Pass", "false"))
	requireSeries(t, metricNodeVerdict, verdict("w2", "Fail", "true"))
	// A node without a verdict is exported as None instead of an empty label value.
	requireSeries(t, metricNodeVerdict, verdict("w3", "None", "false"))
	if got := countSeries(t, metricNodeVerdict, testLabels); got != 3 {
		t.Errorf("%d node_verdict series for the test, want one per node", got)
	}
	if got := gaugeValue(requireSeries(t, metricNodeVerdict, verdict("w2", "Fail", "true"))); got != 1 {
		t.Errorf("node_verdict = %v, want 1: every exported node counts", got)
	}
	if got := gaugeValue(requireSeries(t, metricPluginMetric, plugin("w1", "pressure"))); got != 1.5 {
		t.Errorf("plugin_metric pressure = %v, want 1.5", got)
	}
	requireSeries(t, metricPluginMetric, plugin("w1", "taints"))
	if got := countSeries(t, metricPluginMetric, testLabels); got != 2 {
		t.Errorf("%d plugin_metric series for the test, want only what the plugins reported", got)
	}

	// w2 recovers, w3 leaves the selection and w1 reports another metric:
	// the series that no longer apply are gone.
	test.Status.Nodes = []v1alpha1.NodeState{
		{Name: "w1", Verdict: v1alpha1.VerdictPass, Metrics: map[string]float64{"taints": 1}},
		{Name: "w2", Verdict: v1alpha1.VerdictPass},
	}
	SetTestStates(test, "echo")
	requireSeries(t, metricNodeVerdict, verdict("w2", "Pass", "false"))
	if got := countSeries(t, metricNodeVerdict, testLabels); got != 2 {
		t.Errorf("%d node_verdict series for the test, want 2: w3 is no longer a target", got)
	}
	if got := countSeries(t, metricPluginMetric, testLabels); got != 1 {
		t.Errorf("%d plugin_metric series for the test, want 1: pressure was not reported again", got)
	}
	if got := gaugeValue(requireSeries(t, metricPluginMetric, plugin("w1", "taints"))); got != 1 {
		t.Errorf("plugin_metric taints = %v, want 1", got)
	}

	// A plugin name change renames the series: the old ones are dropped
	// together with the verdicts of the test.
	SetTestStates(test, "echo-v2")
	requireSeries(t, metricPluginMetric, map[string]string{
		"namespace": "metrics", "test": "states", "node": "w1", "plugin": "echo-v2", "metric": "taints",
	})
	if got := countSeries(t, metricPluginMetric, map[string]string{"namespace": "metrics", "test": "states", "plugin": "echo"}); got != 0 {
		t.Errorf("%d plugin_metric series of the test still name the old plugin, want 0", got)
	}

	// Deleting the test removes its series and only its series.
	SetTestStates(&v1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Namespace: "metrics", Name: "other"},
		Status:     v1alpha1.NodeTestStatus{Nodes: []v1alpha1.NodeState{{Name: "w9", Verdict: v1alpha1.VerdictPass}}},
	}, "echo")
	DeleteTest("metrics", "states")
	if got := countSeries(t, metricNodeVerdict, testLabels); got != 0 {
		t.Errorf("%d node_verdict series survived the deletion of the test", got)
	}
	if got := countSeries(t, metricPluginMetric, testLabels); got != 0 {
		t.Errorf("%d plugin_metric series survived the deletion of the test", got)
	}
	if got := countSeries(t, metricNodeVerdict, otherTest); got != 1 {
		t.Errorf("%d node_verdict series left for the other test, want 1", got)
	}
}

func TestSetNodeHealthReplacesTheSeriesOfTheNode(t *testing.T) {
	health := func(node, value string) map[string]string {
		return map[string]string{"node": node, "health": value}
	}

	node := func(name string) map[string]string { return map[string]string{"node": name} }

	SetNodeHealth("h1", v1alpha1.HealthUnhealthy)
	if got := gaugeValue(requireSeries(t, metricNodeHealth, health("h1", "Unhealthy"))); got != 1 {
		t.Errorf("node_health = %v, want 1", got)
	}

	// The node has one series whatever it went through.
	SetNodeHealth("h1", v1alpha1.HealthDegraded)
	requireSeries(t, metricNodeHealth, health("h1", "Degraded"))
	if got := countSeries(t, metricNodeHealth, node("h1")); got != 1 {
		t.Errorf("%d node_health series for one node, want 1: the old health is not kept", got)
	}

	// An empty health is a deletion, not a series with an empty label.
	SetNodeHealth("h1", "")
	if got := countSeries(t, metricNodeHealth, node("h1")); got != 0 {
		t.Errorf("%d node_health series left after clearing the health, want 0", got)
	}

	// Deleting a node leaves the others alone.
	SetNodeHealth("h2", v1alpha1.HealthDegraded)
	SetNodeHealth("h3", v1alpha1.HealthUnknown)
	DeleteNodeHealth("h2")
	requireSeries(t, metricNodeHealth, health("h3", "Unknown"))
	if got := countSeries(t, metricNodeHealth, node("h2")); got != 0 {
		t.Errorf("%d node_health series survived the deletion of h2", got)
	}
	if got := countSeries(t, metricNodeHealth, node("h3")); got != 1 {
		t.Errorf("%d node_health series left for h3, want 1", got)
	}

	// Nothing is left to remove; the registry still gathers cleanly.
	DeleteNodeHealth("never-existed")
	DeleteTest("never", "existed")
	requireSeries(t, metricNodeHealth, health("h3", "Unknown"))
	gather(t)
}

func TestEngineMetricsAreSafeToUseConcurrently(t *testing.T) {
	const workers = 8
	const rounds = 200

	var writers, readers sync.WaitGroup
	errs := make(chan error, workers+1)
	stop := make(chan struct{})

	// A scrape runs alongside the writers: it must always see a consistent
	// registry.
	readers.Add(1)
	go func() {
		defer readers.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := metrics.Registry.Gather(); err != nil {
				errs <- fmt.Errorf("gathering during the churn: %w", err)
				return
			}
		}
	}()

	for i := range workers {
		writers.Add(1)
		go func(i int) {
			defer writers.Done()
			name := fmt.Sprintf("churn-%d", i)
			run := &v1alpha1.CheckRun{
				ObjectMeta: metav1.ObjectMeta{Namespace: "churn", Name: name},
				Spec:       v1alpha1.CheckRunSpec{Test: name, Node: name},
				Status:     v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunFailed},
			}
			for n := range rounds {
				test := &v1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{Namespace: "churn", Name: name}}
				for node := range n%4 + 1 {
					test.Status.Nodes = append(test.Status.Nodes, v1alpha1.NodeState{
						Name: fmt.Sprintf("node-%d", node), Verdict: v1alpha1.VerdictFail, Failing: true,
						Metrics: map[string]float64{"taints": float64(node)},
					})
				}
				SetTestStates(test, "echo")
				// Every worker also touches the shared series, so that
				// deletions and insertions race on the same label sets.
				SetTestStates(&v1alpha1.NodeTest{
					ObjectMeta: metav1.ObjectMeta{Namespace: "churn", Name: "shared"},
					Status:     v1alpha1.NodeTestStatus{Nodes: []v1alpha1.NodeState{{Name: name, Verdict: v1alpha1.VerdictPass}}},
				}, "echo")
				SetActive(n, n/2)
				SetDispatchCapacity(i, n)
				SetNodeHealth(name, v1alpha1.HealthDegraded)
				SetNodeHealth("churn-shared", v1alpha1.HealthUnhealthy)
				ObserveDispatch(run, float64(n))
				ObserveRun(run, "Trigger", float64(n))
				if n%3 == 0 {
					DeleteTest("churn", name)
					DeleteNodeHealth(name)
				}
			}
		}(i)
	}

	writers.Wait()
	close(stop)
	readers.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	// The registry is consistent after the churn too.
	gather(t)
}

// DeleteTest drops every series of the deleted test, also the ones the run
// bookkeeping and the dispatcher wrote: a counter of a test that is deleted
// and created again under the same name starts at zero. The series of another
// test keep their values.
func TestDeleteTestDropsEverySeriesOfTheTest(t *testing.T) {
	const (
		ns   = "del"
		gone = "del-gone"
		kept = "del-kept"
		node = "del-n1"
	)
	run := func(test string) *v1alpha1.CheckRun {
		return &v1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "r-" + test},
			Spec:       v1alpha1.CheckRunSpec{Test: test, Node: node},
			Status:     v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunSucceeded},
		}
	}
	states := func(test string) *v1alpha1.NodeTest {
		return &v1alpha1.NodeTest{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: test},
			Status: v1alpha1.NodeTestStatus{Nodes: []v1alpha1.NodeState{{
				Name: node, Verdict: v1alpha1.VerdictPass, Metrics: map[string]float64{"taints": 2},
			}}},
		}
	}

	ObserveRun(run(gone), string(v1alpha1.TriggerSchedule), 1)
	ObserveDispatch(run(gone), 0.5)
	SetTestStates(states(gone), "del-plugin")
	ObserveRun(run(kept), string(v1alpha1.TriggerSchedule), 2)
	ObserveDispatch(run(kept), 1)
	SetTestStates(states(kept), "del-plugin")

	ofGone := map[string]string{"namespace": ns, "test": gone}
	keptTotal := map[string]string{
		"namespace": ns, "test": kept, "node": node, "trigger": "Schedule", "phase": "Succeeded", "reason": "",
	}
	keptDuration := map[string]string{"namespace": ns, "test": kept, "node": node}
	keptQueue := map[string]string{"namespace": ns, "test": kept}
	keptVerdict := map[string]string{"namespace": ns, "test": kept, "node": node, "verdict": "Pass", "failing": "false"}
	keptMetric := map[string]string{"namespace": ns, "test": kept, "node": node, "plugin": "del-plugin", "metric": "taints"}

	// Every family carries series of the test before the deletion.
	for _, name := range []string{metricNodeVerdict, metricPluginMetric, metricRunsTotal, metricRunDuration, metricRunQueue} {
		if got := countSeries(t, name, ofGone); got == 0 {
			t.Fatalf("%s has no series of %s/%s before the deletion", name, ns, gone)
		}
	}
	beforeTotal := value(t, metricRunsTotal, keptTotal)
	beforeDuration := histogram(t, metricRunDuration, keptDuration)
	beforeQueue := histogram(t, metricRunQueue, keptQueue)
	beforeVerdict := value(t, metricNodeVerdict, keptVerdict)
	beforeMetric := value(t, metricPluginMetric, keptMetric)

	DeleteTest(ns, gone)

	for _, name := range []string{metricNodeVerdict, metricPluginMetric, metricRunsTotal, metricRunDuration, metricRunQueue} {
		if got := countSeries(t, name, ofGone); got != 0 {
			t.Errorf("%s kept %d series of the deleted test %s/%s", name, got, ns, gone)
		}
	}
	if got := value(t, metricRunsTotal, keptTotal); got != beforeTotal {
		t.Errorf("check_runs_total of the kept test went from %v to %v", beforeTotal, got)
	}
	if after := histogram(t, metricRunDuration, keptDuration); after.count != beforeDuration.count || after.sum != beforeDuration.sum {
		t.Errorf("check_run_duration_seconds of the kept test went from %d/%v to %d/%v",
			beforeDuration.count, beforeDuration.sum, after.count, after.sum)
	}
	if after := histogram(t, metricRunQueue, keptQueue); after.count != beforeQueue.count || after.sum != beforeQueue.sum {
		t.Errorf("check_run_queue_seconds of the kept test went from %d/%v to %d/%v",
			beforeQueue.count, beforeQueue.sum, after.count, after.sum)
	}
	if got := value(t, metricNodeVerdict, keptVerdict); got != beforeVerdict {
		t.Errorf("node_verdict of the kept test went from %v to %v", beforeVerdict, got)
	}
	if got := value(t, metricPluginMetric, keptMetric); got != beforeMetric {
		t.Errorf("plugin_metric of the kept test went from %v to %v", beforeMetric, got)
	}
}

// DeleteNodeHealth drops every series of the deleted node, whatever family
// and whatever test they belong to. The queue histogram has no node label and
// stays with its test; the series of another node are untouched.
func TestDeleteNodeHealthDropsEverySeriesOfTheNode(t *testing.T) {
	const (
		ns     = "del"
		test   = "del-nodes"
		gone   = "del-w1"
		kept   = "del-w2"
		plugin = "del-plugin"
	)
	run := func(node string) *v1alpha1.CheckRun {
		return &v1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "r-" + node},
			Spec:       v1alpha1.CheckRunSpec{Test: test, Node: node},
			Status:     v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunSucceeded},
		}
	}
	states := func(nodes ...string) *v1alpha1.NodeTest {
		out := make([]v1alpha1.NodeState, 0, len(nodes))
		for _, node := range nodes {
			out = append(out, v1alpha1.NodeState{
				Name: node, Verdict: v1alpha1.VerdictPass, Metrics: map[string]float64{"taints": 3},
			})
		}
		return &v1alpha1.NodeTest{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: test},
			Status:     v1alpha1.NodeTestStatus{Nodes: out},
		}
	}

	ObserveRun(run(gone), string(v1alpha1.TriggerSchedule), 1)
	ObserveRun(run(kept), string(v1alpha1.TriggerSchedule), 1)
	SetNodeHealth(gone, v1alpha1.HealthDegraded)
	SetNodeHealth(kept, v1alpha1.HealthHealthy)
	SetTestStates(states(gone, kept), plugin)

	ofGone := map[string]string{"node": gone}
	keptTotal := map[string]string{
		"namespace": ns, "test": test, "node": kept, "trigger": "Schedule", "phase": "Succeeded", "reason": "",
	}
	keptDuration := map[string]string{"namespace": ns, "test": test, "node": kept}
	keptQueue := map[string]string{"namespace": ns, "test": test}
	keptHealth := map[string]string{"node": kept, "health": "Healthy"}
	keptVerdict := map[string]string{"namespace": ns, "test": test, "node": kept, "verdict": "Pass", "failing": "false"}
	keptMetric := map[string]string{"namespace": ns, "test": test, "node": kept, "plugin": plugin, "metric": "taints"}

	// Every family carries series of the node before the deletion.
	for _, name := range []string{metricNodeHealth, metricNodeVerdict, metricPluginMetric, metricRunsTotal, metricRunDuration} {
		if got := countSeries(t, name, ofGone); got == 0 {
			t.Fatalf("%s has no series of the node %s before the deletion", name, gone)
		}
	}
	beforeTotal := value(t, metricRunsTotal, keptTotal)
	beforeDuration := histogram(t, metricRunDuration, keptDuration)
	beforeQueue := histogram(t, metricRunQueue, keptQueue)
	beforeHealth := value(t, metricNodeHealth, keptHealth)
	beforeVerdict := value(t, metricNodeVerdict, keptVerdict)
	beforeMetric := value(t, metricPluginMetric, keptMetric)

	DeleteNodeHealth(gone)

	for _, name := range []string{metricNodeHealth, metricNodeVerdict, metricPluginMetric, metricRunsTotal, metricRunDuration} {
		if got := countSeries(t, name, ofGone); got != 0 {
			t.Errorf("%s kept %d series of the deleted node %s", name, got, gone)
		}
	}
	if got := countSeries(t, metricNodeHealth, map[string]string{"node": kept}); got != 1 {
		t.Errorf("%d node_health series left for %s, want 1", got, kept)
	}
	if got := value(t, metricRunsTotal, keptTotal); got != beforeTotal {
		t.Errorf("check_runs_total of the kept node went from %v to %v", beforeTotal, got)
	}
	if after := histogram(t, metricRunDuration, keptDuration); after.count != beforeDuration.count || after.sum != beforeDuration.sum {
		t.Errorf("check_run_duration_seconds of the kept node went from %d/%v to %d/%v",
			beforeDuration.count, beforeDuration.sum, after.count, after.sum)
	}
	if after := histogram(t, metricRunQueue, keptQueue); after.count != beforeQueue.count || after.sum != beforeQueue.sum {
		t.Errorf("check_run_queue_seconds of the test went from %d/%v to %d/%v",
			beforeQueue.count, beforeQueue.sum, after.count, after.sum)
	}
	if got := value(t, metricNodeHealth, keptHealth); got != beforeHealth {
		t.Errorf("node_health of the kept node went from %v to %v", beforeHealth, got)
	}
	if got := value(t, metricNodeVerdict, keptVerdict); got != beforeVerdict {
		t.Errorf("node_verdict of the kept node went from %v to %v", beforeVerdict, got)
	}
	if got := value(t, metricPluginMetric, keptMetric); got != beforeMetric {
		t.Errorf("plugin_metric of the kept node went from %v to %v", beforeMetric, got)
	}
}
