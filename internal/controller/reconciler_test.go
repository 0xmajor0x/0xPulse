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
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

const passLine = `{"status":"Pass","summary":"ok","metrics":{"answers":42}}`

func testScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	return scheme
}

// newClient builds a fake cluster with the indexes and status subresources
// the controllers rely on.
func newClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	return fake.NewClientBuilder().
		WithScheme(testScheme()).
		WithStatusSubresource(&v1alpha1.NodeTest{}, &v1alpha1.CheckRun{}, &v1alpha1.Plugin{}, &v1alpha1.NodeHealth{}).
		WithIndex(&v1alpha1.CheckRun{}, CheckRunTestIndex, IndexCheckRunTest).
		WithIndex(&v1alpha1.CheckRun{}, CheckRunPhaseIndex, IndexCheckRunPhase).
		WithIndex(&v1alpha1.CheckRun{}, CheckRunNodeIndex, IndexCheckRunNode).
		WithIndex(&v1alpha1.NodeTest{}, NodeTestPluginIndex, IndexNodeTestPlugin).
		WithObjects(objects...).
		Build()
}

func node(name string, labels map[string]string) *corev1.Node {
	if labels == nil {
		labels = map[string]string{}
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse},
		}},
	}
}

func controlPlane() *corev1.Node {
	n := node("cp", map[string]string{engine.ControlPlaneLabel: ""})
	n.Spec.Taints = []corev1.Taint{{Key: engine.ControlPlaneTaint, Effect: corev1.TaintEffectNoSchedule}}
	return n
}

func echoPlugin(namespace string) *v1alpha1.Plugin {
	return &v1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "echo", Namespace: namespace},
		Spec: v1alpha1.PluginSpec{Pod: v1alpha1.PluginPod{
			Image:   "busybox:1.36",
			Command: []string{"sh", "-c"},
			Args:    []string{"echo '" + passLine + "'"},
		}},
	}
}

func newTest(namespace, name string, mutate func(*v1alpha1.NodeTest)) *v1alpha1.NodeTest {
	test := &v1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, CreationTimestamp: metav1.Now()},
		Spec:       v1alpha1.NodeTestSpec{Plugin: "echo", Schedule: "@every 1h"},
	}
	if mutate != nil {
		mutate(test)
	}
	return test
}

func finishedRun(namespace, name, nodeName string, at time.Time, phase v1alpha1.CheckRunPhase) *v1alpha1.CheckRun {
	return &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec:       v1alpha1.CheckRunSpec{Test: "t", Node: nodeName},
		Status: v1alpha1.CheckRunStatus{
			Phase:        phase,
			FinishedTime: &metav1.Time{Time: at},
			StartedTime:  &metav1.Time{Time: at.Add(-time.Second)},
			Duration:     &metav1.Duration{Duration: time.Second},
			Reason:       string(phase),
			Result:       &v1alpha1.PluginResult{Status: "Pass", Summary: name},
		},
	}
}

func listRuns(t *testing.T, c client.Client, namespace string) []v1alpha1.CheckRun {
	t.Helper()
	var runs v1alpha1.CheckRunList
	if err := c.List(context.Background(), &runs, client.InNamespace(namespace)); err != nil {
		t.Fatalf("listing CheckRuns: %v", err)
	}
	return runs.Items
}

func runsByPhase(runs []v1alpha1.CheckRun) map[v1alpha1.CheckRunPhase]int {
	counts := map[v1alpha1.CheckRunPhase]int{}
	for _, run := range runs {
		phase := run.Status.Phase
		if phase == "" {
			phase = v1alpha1.CheckRunPending
		}
		counts[phase]++
	}
	return counts
}

func TestNodeTestSchedulesTargetsOnceAndDerivesStatus(t *testing.T) {
	ctx := context.Background()
	c := newClient(t, node("w1", map[string]string{"role": "worker"}), node("w2", map[string]string{"role": "worker"}), controlPlane(),
		echoPlugin("ns"), newTest("ns", "t", func(test *v1alpha1.NodeTest) {
			test.Spec.NodeSelector = map[string]string{"role": "worker"}
		}))
	r := &NodeTestReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(64)}
	key := types.NamespacedName{Namespace: "ns", Name: "t"}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	runs := listRuns(t, c, "ns")
	if len(runs) != 2 {
		t.Fatalf("got %d CheckRuns, want one per matching node (2): %+v", len(runs), runs)
	}
	for _, run := range runs {
		if run.Spec.Node == "cp" || run.Spec.Test != "t" || run.Spec.Trigger != v1alpha1.TriggerSchedule {
			t.Errorf("unexpected CheckRun %+v", run.Spec)
		}
		if len(run.OwnerReferences) != 1 || run.OwnerReferences[0].Kind != "NodeTest" {
			t.Errorf("CheckRun %s is not owned by its NodeTest: %+v", run.Name, run.OwnerReferences)
		}
	}

	var test v1alpha1.NodeTest
	if err := c.Get(ctx, key, &test); err != nil {
		t.Fatal(err)
	}
	if test.Status.Summary.Total != 2 || test.Status.Summary.Unknown != 2 || test.Status.NextScheduleTime == nil || test.Status.LastScheduleTime == nil {
		t.Errorf("status = %+v", test.Status)
	}
	if len(test.Status.Nodes) != 2 || test.Status.Nodes[0].Name != "w1" || test.Status.Nodes[0].Verdict != "" {
		t.Errorf("nodes = %+v, want w1 and w2 without a verdict", test.Status.Nodes)
	}
	if ready := findCondition(t, test.Status.Conditions, ConditionReady); ready.Status != metav1.ConditionTrue {
		t.Errorf("Ready condition = %+v", ready)
	}

	// Reconciling again is a no-op: the slot is scheduled and nothing changed.
	before := test.Status
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("second Reconcile() error = %v", err)
	}
	after := listRuns(t, c, "ns")
	if len(after) != 2 {
		t.Errorf("second reconcile created more runs: %d", len(after))
	}
	_ = c.Get(ctx, key, &test)
	if before.Summary != test.Status.Summary || len(before.Nodes) != len(test.Status.Nodes) {
		t.Errorf("second reconcile changed the status: %+v -> %+v", before, test.Status)
	}
}

func TestNodeTestTriggerAnnotationIsIdempotent(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.DeferFirstRun = true })
	test.Annotations = map[string]string{v1alpha1.AnnotationTrigger: "nonce-1"}
	c := newClient(t, node("w1", nil), echoPlugin("ns"), test)
	r := &NodeTestReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(64)}
	key := types.NamespacedName{Namespace: "ns", Name: "t"}

	for range 2 {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
	}
	runs := listRuns(t, c, "ns")
	if len(runs) != 1 || runs[0].Spec.Trigger != v1alpha1.TriggerByEvent {
		t.Fatalf("the same trigger must create exactly one Trigger run: %+v", runs)
	}
	// The nonce the run was fired with is stamped on it: the dispatcher holds
	// the name of a hand-made run against it when --manual-runs-targets-only
	// is on, also after the annotation on the NodeTest has moved on.
	if got := runs[0].Annotations[v1alpha1.AnnotationTrigger]; got != "nonce-1" {
		t.Errorf("the trigger run carries the annotation %q, want the nonce it was fired with", got)
	}
	var updated v1alpha1.NodeTest
	_ = c.Get(ctx, key, &updated)
	if updated.Status.LastTrigger != "nonce-1" {
		t.Errorf("LastTrigger = %q", updated.Status.LastTrigger)
	}
}

func TestNodeTestDerivesStatesFromHistoryAndPrunes(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	old := finishedRun("ns", "r1", "w1", now.Add(-3*time.Minute), v1alpha1.CheckRunSucceeded)
	mid := finishedRun("ns", "r2", "w1", now.Add(-2*time.Minute), v1alpha1.CheckRunFailed)
	latest := finishedRun("ns", "r3", "w1", now.Add(-time.Minute), v1alpha1.CheckRunFailed)
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.HistoryLimit = enginePtr(int32(2))
		test.Spec.FailureThreshold = enginePtr(int32(2))
		test.Spec.DeferFirstRun = true
	})
	c := newClient(t, node("w1", nil), echoPlugin("ns"), test, old, mid, latest)
	r := &NodeTestReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(64)}
	key := types.NamespacedName{Namespace: "ns", Name: "t"}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	var updated v1alpha1.NodeTest
	if err := c.Get(ctx, key, &updated); err != nil {
		t.Fatal(err)
	}
	if len(updated.Status.Nodes) != 1 {
		t.Fatalf("nodes = %+v", updated.Status.Nodes)
	}
	state := updated.Status.Nodes[0]
	if state.Verdict != v1alpha1.VerdictFail || !state.Failing || state.ConsecutiveFailures != 2 || state.LastRun != "r3" {
		t.Errorf("node state = %+v, want two failures in a row and failing", state)
	}
	if updated.Status.Summary.Failing != 1 || updated.Status.Summary.Fail != 1 {
		t.Errorf("summary = %+v", updated.Status.Summary)
	}
	// historyLimit is 2: the oldest run is gone, the others stay.
	remaining := listRuns(t, c, "ns")
	if len(remaining) != 2 {
		t.Errorf("%d runs left, want 2: %+v", len(remaining), remaining)
	}
	for _, run := range remaining {
		if run.Name == "r1" {
			t.Error("the oldest run was not pruned")
		}
	}
	select {
	case event := <-r.Recorder.(*record.FakeRecorder).Events:
		if !strings.Contains(event, "NodeCheckFailed") {
			t.Errorf("unexpected event %q", event)
		}
	default:
		t.Error("no event for the node that started failing")
	}
}

// A NodeTest with more targets than fit into the status keeps the failing
// nodes and the first 1000 nodes by name and counts the ones it left out
// (#80). The nodes it leaves out record no transition events, in either
// direction: only the listed ones are reported (#97).
func TestNodeTestKeepsStatusNodesUnderTheLimit(t *testing.T) {
	ctx := context.Background()
	const targets = 1002
	name := func(i int) string { return fmt.Sprintf("n%04d", i) }
	objects := make([]client.Object, 0, targets+2)
	for i := range targets {
		objects = append(objects, node(name(i), map[string]string{"pool": "big"}))
	}
	test := newTest("ns", "big", func(test *v1alpha1.NodeTest) {
		test.Spec.NodeSelector = map[string]string{"pool": "big"}
		test.Spec.DeferFirstRun = true
	})
	objects = append(objects, echoPlugin("ns"), test)
	c := newClient(t, objects...)
	// Every target is failing in the stored status, so the next reconcile
	// reports a recovery for the nodes the new status lists; the two it
	// omits record nothing (#97).
	test.Status.Nodes = make([]v1alpha1.NodeState, 0, targets)
	for i := range targets {
		test.Status.Nodes = append(test.Status.Nodes, v1alpha1.NodeState{Name: name(i), Verdict: v1alpha1.VerdictFail, Failing: true})
	}
	if err := c.Status().Update(ctx, test); err != nil {
		t.Fatal(err)
	}
	r := &NodeTestReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(targets + 16)}
	key := types.NamespacedName{Namespace: "ns", Name: "big"}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	got := fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
	if len(got.Status.Nodes) != engine.MaxStatusNodes || got.Status.NodesListed != engine.MaxStatusNodes ||
		got.Status.NodesOmitted != targets-engine.MaxStatusNodes {
		t.Fatalf("listed %d of %d entries, omitted %d; want %d entries and %d omitted",
			got.Status.NodesListed, len(got.Status.Nodes), got.Status.NodesOmitted, engine.MaxStatusNodes, targets-engine.MaxStatusNodes)
	}
	// The summary is derived from every target, the omitted ones included;
	// no run finished, so all of them are unknown.
	if got.Status.Summary.Total != targets || got.Status.Summary.Unknown != targets {
		t.Errorf("summary = %+v, want total %d and unknown %d", got.Status.Summary, targets, targets)
	}
	// No node is failing any more, so the list is the first 1000 by name.
	for i, state := range got.Status.Nodes {
		if state.Name != name(i) {
			t.Fatalf("nodes[%d] = %s, want %s", i, state.Name, name(i))
		}
	}

	events := recorded(t, r.Recorder)
	if len(events) != engine.MaxStatusNodes {
		t.Fatalf("%d events, want one per listed node (%d)", len(events), engine.MaxStatusNodes)
	}
	for i := range engine.MaxStatusNodes {
		if !strings.Contains(events[i], "NodeRecovered Node "+name(i)) {
			t.Errorf("event %d = %q, want the recovery of %s", i, events[i], name(i))
		}
	}
	for _, event := range events {
		if strings.Contains(event, "Node n1000") || strings.Contains(event, "Node n1001") {
			t.Errorf("event %q reports a node the status omits", event)
		}
	}

	// Reconciling again changes nothing: the trim of the same history gives
	// the same bytes (invariant 2).
	version := got.ResourceVersion
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("second Reconcile() error = %v", err)
	}
	if got = fetch(t, ctx, c, key, &v1alpha1.NodeTest{}); got.ResourceVersion != version {
		t.Error("the second reconcile rewrote the status: the trim is not deterministic")
	}
	requireEvents(t, r.Recorder)
}

func TestCheckRunDispatchRespectsTheLimits(t *testing.T) {
	ctx := context.Background()
	pending := func(name, nodeName string) *v1alpha1.CheckRun {
		return &v1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
			Spec:       v1alpha1.CheckRunSpec{Test: "t", Node: nodeName},
		}
	}
	c := newClient(t, node("w1", nil), node("w2", nil), node("w3", nil), echoPlugin("ns"), newTest("ns", "t", nil),
		pending("a", "w1"), pending("b", "w2"), pending("c", "w3"))
	r := &CheckRunReconciler{
		Client:               c,
		Scheme:               testScheme(),
		Recorder:             record.NewFakeRecorder(64),
		MaxConcurrentRuns:    2,
		MaxConcurrentPerNode: 1,
		PodStartTimeout:      time.Minute,
		LogReader: func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader("")), nil
		},
	}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "c"}}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	// The runs that were admitted are reconciled on their own events and
	// get their Pods then.
	for _, name := range []string{"a", "b", "c"} {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: name}}); err != nil {
			t.Fatalf("Reconcile(%s) error = %v", name, err)
		}
	}
	counts := runsByPhase(listRuns(t, c, "ns"))
	if counts[v1alpha1.CheckRunRunning] != 2 || counts[v1alpha1.CheckRunPending] != 1 {
		t.Fatalf("phases = %v, want 2 Running and 1 Pending", counts)
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.InNamespace("ns")); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 2 {
		t.Fatalf("%d plugin Pods, want one per Running run", len(pods.Items))
	}
	for _, pod := range pods.Items {
		if pod.Spec.NodeName == "" || len(pod.OwnerReferences) != 1 || pod.OwnerReferences[0].Kind != "CheckRun" {
			t.Errorf("plugin Pod %s is not pinned and owned: node=%q owners=%+v", pod.Name, pod.Spec.NodeName, pod.OwnerReferences)
		}
	}
}

func TestCheckRunCollectsThePluginResult(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		exitCode   int32
		podPhase   corev1.PodPhase
		output     string
		wantPhase  v1alpha1.CheckRunPhase
		wantReason string
	}{
		{"pass with expectations", 0, corev1.PodSucceeded, passLine, v1alpha1.CheckRunSucceeded, ""},
		{"crashed plugin", 3, corev1.PodFailed, "boom\n", v1alpha1.CheckRunError, engine.ReasonPluginExited},
		{"garbage output", 0, corev1.PodSucceeded, "hello\n", v1alpha1.CheckRunError, engine.ReasonInvalidOutput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := time.Now().Add(-time.Second)
			run := &v1alpha1.CheckRun{
				ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: "ns", UID: "uid-1"},
				Spec:       v1alpha1.CheckRunSpec{Test: "t", Node: "w1"},
				Status: v1alpha1.CheckRunStatus{
					Phase: v1alpha1.CheckRunRunning, Attempts: 1, StartedTime: &metav1.Time{Time: started},
				},
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: engine.PodName("uid-1", "ns", "r1"), Namespace: "ns"},
				Status: corev1.PodStatus{Phase: tc.podPhase, ContainerStatuses: []corev1.ContainerStatus{
					{Name: engine.ContainerName, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: tc.exitCode}}},
				}},
			}
			test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
				test.Spec.Expect = []v1alpha1.Expectation{{Metric: "answers", Op: v1alpha1.CompareEq, Value: enginePtr(42.0)}}
			})
			c := newClient(t, node("w1", nil), echoPlugin("ns"), test, run, pod)
			r := &CheckRunReconciler{
				Client:            c,
				Scheme:            testScheme(),
				Recorder:          record.NewFakeRecorder(64),
				MaxConcurrentRuns: 4,
				PodStartTimeout:   time.Minute,
				LogReader: func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
					return io.NopCloser(strings.NewReader(tc.output)), nil
				},
			}

			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)}); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			var got v1alpha1.CheckRun
			if err := c.Get(ctx, client.ObjectKeyFromObject(run), &got); err != nil {
				t.Fatal(err)
			}
			if got.Status.Phase != tc.wantPhase || got.Status.Reason != tc.wantReason || got.Status.FinishedTime == nil {
				t.Errorf("phase/reason = %s/%s, want %s/%s; message %q", got.Status.Phase, got.Status.Reason, tc.wantPhase, tc.wantReason, got.Status.Message)
			}
			switch tc.wantPhase {
			case v1alpha1.CheckRunSucceeded:
				if got.Status.Result == nil || got.Status.Result.Metrics["answers"] != 42 || len(got.Status.Expectations) != 1 || !got.Status.Expectations[0].Satisfied {
					t.Errorf("result = %+v expectations = %+v", got.Status.Result, got.Status.Expectations)
				}
			case v1alpha1.CheckRunError:
				if got.Status.Log == "" {
					t.Error("the log tail was not kept on an unsuccessful run")
				}
			}
			// The Pod is removed once its output was collected.
			var pods corev1.PodList
			_ = c.List(ctx, &pods, client.InNamespace("ns"))
			if len(pods.Items) != 0 {
				t.Errorf("%d plugin Pods left behind", len(pods.Items))
			}
			// A final run is left alone by later reconciles.
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)}); err != nil {
				t.Fatalf("Reconcile() of a final run error = %v", err)
			}
		})
	}
}

func TestCheckRunFailsWhenTheNodeTestIsGone(t *testing.T) {
	ctx := context.Background()
	run := &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: "orphan", Namespace: "ns"},
		Spec:       v1alpha1.CheckRunSpec{Test: "missing", Node: "w1"},
	}
	c := newClient(t, run)
	r := &CheckRunReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(64), MaxConcurrentRuns: 4, PodStartTimeout: time.Minute}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	var got v1alpha1.CheckRun
	_ = c.Get(ctx, client.ObjectKeyFromObject(run), &got)
	if got.Status.Phase != v1alpha1.CheckRunError || got.Status.Reason != engine.ReasonTestNotFound {
		t.Errorf("phase/reason = %s/%s, want Error/%s", got.Status.Phase, got.Status.Reason, engine.ReasonTestNotFound)
	}
}

func TestNodeHealthAggregatesAndActsOnTheNode(t *testing.T) {
	ctx := context.Background()
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.Actions.Label = &v1alpha1.LabelAction{Key: "nodehealth.io/unhealthy"}
	})
	c := newClient(t, node("n1", map[string]string{"team": "infra"}), test, failedRun("ns", "t", "n1", "t.n1.r1", at))
	r := &NodeHealthReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(64)}
	key := types.NamespacedName{Name: "n1"}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	var health v1alpha1.NodeHealth
	if err := c.Get(ctx, key, &health); err != nil {
		t.Fatalf("NodeHealth was not created: %v", err)
	}
	if health.Status.Health != v1alpha1.HealthUnhealthy || health.Status.Failing != 1 || health.Status.Tests != 1 ||
		len(health.Status.Checks) != 1 || health.Status.Checks[0].Name != "t" || !health.Status.Kubelet.Ready {
		t.Errorf("status = %+v", health.Status)
	}
	var n corev1.Node
	_ = c.Get(ctx, key, &n)
	if n.Labels["nodehealth.io/unhealthy"] != engine.DefaultLabelValue || n.Labels["team"] != "infra" {
		t.Errorf("node labels = %v, want the action applied and the rest kept", n.Labels)
	}

	// The node recovers: the passing run ends the failure, the label goes
	// away and the node is Healthy again.
	if err := c.Create(ctx, passedRun("ns", "t", "n1", "t.n1.r2", at.Add(time.Second))); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	_ = c.Get(ctx, key, &health)
	_ = c.Get(ctx, key, &n)
	if health.Status.Health != v1alpha1.HealthHealthy || health.Status.Passing != 1 {
		t.Errorf("status after recovery = %+v", health.Status)
	}
	if _, still := n.Labels["nodehealth.io/unhealthy"]; still {
		t.Errorf("the label survived the recovery: %v", n.Labels)
	}

	// The node disappears: so does its NodeHealth.
	_ = c.Delete(ctx, &n)
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if err := c.Get(ctx, key, &v1alpha1.NodeHealth{}); err == nil {
		t.Error("NodeHealth of a deleted node was not removed")
	}
}

func findCondition(t *testing.T, conditions []metav1.Condition, conditionType string) metav1.Condition {
	t.Helper()
	for _, condition := range conditions {
		if condition.Type == conditionType {
			return condition
		}
	}
	t.Fatalf("condition %q not found in %+v", conditionType, conditions)
	return metav1.Condition{}
}

func enginePtr[T any](v T) *T { return &v }

// A run created by hand reaches the queue without a controller owner. From
// the dispatch pass that sees its NodeTest on, the NodeTest owns it, so the
// run is deleted with the test instead of becoming history of a test created
// later under the same name. A run that another controller owns is dispatched
// all the same and left to it.
func TestCheckRunAdoptsRunsWithoutController(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", nil)
	test.UID = "test-uid"
	isController := true
	configMap := metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: "m", UID: "cm-uid"}
	job := metav1.OwnerReference{APIVersion: "batch/v1", Kind: "Job", Name: "probe", UID: "job-uid", Controller: &isController}

	for _, tc := range []struct {
		name       string
		owners     []metav1.OwnerReference
		plugin     bool
		adopted    bool
		wantPhase  v1alpha1.CheckRunPhase
		wantReason string
		wantPods   int
	}{
		{name: "no owner", plugin: true, adopted: true, wantPhase: v1alpha1.CheckRunRunning, wantPods: 1},
		{name: "a plain owner reference is kept", owners: []metav1.OwnerReference{configMap}, plugin: true, adopted: true,
			wantPhase: v1alpha1.CheckRunRunning, wantPods: 1},
		{name: "another controller", owners: []metav1.OwnerReference{job}, plugin: true, wantPhase: v1alpha1.CheckRunRunning, wantPods: 1},
		// A run that fails for another reason is a record of the test all
		// the same: the refusal is recorded first, the adoption follows it.
		{name: "the Plugin is missing", adopted: true, wantPhase: v1alpha1.CheckRunError, wantReason: engine.ReasonPluginNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects := []client.Object{node("w1", nil), test.DeepCopy()}
			if tc.plugin {
				objects = append(objects, echoPlugin("ns"))
			}
			c := newClient(t, objects...)
			r := newRunReconciler(c, passLine, nil)
			run := &v1alpha1.CheckRun{
				ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: "ns", UID: "run-uid", OwnerReferences: tc.owners},
				Spec:       v1alpha1.CheckRunSpec{Test: "t", Node: "w1", Trigger: v1alpha1.TriggerManual},
			}
			if err := c.Create(ctx, run); err != nil {
				t.Fatalf("creating CheckRun: %v", err)
			}
			key := client.ObjectKeyFromObject(run)
			// One pass adopts the run and dispatches it; a refused run is
			// adopted right after its refusal was recorded.
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			requirePods(t, ctx, c, "ns", tc.wantPods)

			got := fetch(t, ctx, c, key, &v1alpha1.CheckRun{})
			if got.Status.Phase != tc.wantPhase || got.Status.Reason != tc.wantReason {
				t.Fatalf("phase = %s/%s, want %s/%s", got.Status.Phase, got.Status.Reason, tc.wantPhase, tc.wantReason)
			}
			if metav1.IsControlledBy(got, test) != tc.adopted {
				t.Errorf("owner references = %+v, want controlled by the NodeTest: %t", got.OwnerReferences, tc.adopted)
			}
			for _, owner := range tc.owners {
				found := false
				for _, got := range got.OwnerReferences {
					found = found || got.APIVersion == owner.APIVersion && got.Kind == owner.Kind && got.Name == owner.Name && got.UID == owner.UID
				}
				if !found {
					t.Errorf("owner reference %+v was dropped: %+v", owner, got.OwnerReferences)
				}
			}
			want := len(tc.owners)
			if tc.adopted {
				want++
			}
			if len(got.OwnerReferences) != want {
				t.Errorf("%d owner references %+v, want %d", len(got.OwnerReferences), got.OwnerReferences, want)
			}
			owners := got.OwnerReferences

			// A second pass changes nothing about the ownership.
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatalf("second Reconcile() error = %v", err)
			}
			if got := fetch(t, ctx, c, key, &v1alpha1.CheckRun{}); !reflect.DeepEqual(got.OwnerReferences, owners) {
				t.Errorf("owner references = %+v after the second pass, want %+v", got.OwnerReferences, owners)
			}
		})
	}
}

// An expression without any occurrence is reported on the NodeTest and never
// looked at again, instead of being retried every second.
func TestNodeTestRejectsScheduleWithoutOccurrence(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "never", func(test *v1alpha1.NodeTest) { test.Spec.Schedule = "0 0 31 2 *" })
	c := newClient(t, node("w1", nil), echoPlugin("ns"), test)
	r := newNodeTestReconciler(c)

	result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "never"}})
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if result != (ctrl.Result{}) {
		t.Errorf("Reconcile() = %+v, want no requeue", result)
	}
	requireRuns(t, c, "ns", 0)
	got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "never"}, &v1alpha1.NodeTest{})
	ready := findCondition(t, got.Status.Conditions, ConditionReady)
	if ready.Status != metav1.ConditionFalse || ready.Reason != ReasonInvalidSchedule || !strings.Contains(ready.Message, "no occurrence") {
		t.Errorf("Ready = %s/%s %q, want False/InvalidSchedule about the missing occurrence", ready.Status, ready.Reason, ready.Message)
	}
	if got.Status.NextScheduleTime != nil {
		t.Errorf("NextScheduleTime = %v, want none", got.Status.NextScheduleTime)
	}
}

// The owner patch of a manual run can fail, for example on a busy API server.
// The run starts all the same, and the patch is repeated right away and then
// on every pass while the run is active: the run must not stay ownerless for
// good.
func TestCheckRunRetriesAdoptionWhileActive(t *testing.T) {
	for _, tc := range []struct {
		name       string
		refusals   int
		afterStart bool
	}{
		{name: "one refusal is caught up in the same pass", refusals: 1, afterStart: true},
		{name: "two refusals are caught up in the next pass", refusals: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			test := newTest("ns", "t", nil)
			test.UID = "test-uid"
			refused := 0
			c := fake.NewClientBuilder().
				WithScheme(testScheme()).
				WithStatusSubresource(&v1alpha1.NodeTest{}, &v1alpha1.CheckRun{}, &v1alpha1.Plugin{}, &v1alpha1.NodeHealth{}).
				WithIndex(&v1alpha1.CheckRun{}, CheckRunTestIndex, IndexCheckRunTest).
				WithIndex(&v1alpha1.CheckRun{}, CheckRunPhaseIndex, IndexCheckRunPhase).
				WithIndex(&v1alpha1.NodeTest{}, NodeTestPluginIndex, IndexNodeTestPlugin).
				WithObjects(node("w1", nil), echoPlugin("ns"), test).
				WithInterceptorFuncs(interceptor.Funcs{
					Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
						if _, isRun := obj.(*v1alpha1.CheckRun); isRun && refused < tc.refusals {
							refused++
							return apierrors.NewServiceUnavailable("the server is currently unable to handle the request")
						}
						return c.Patch(ctx, obj, patch, opts...)
					},
				}).
				Build()
			r := newRunReconciler(c, passLine, nil)
			run := &v1alpha1.CheckRun{
				ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: "ns", UID: "run-uid"},
				Spec:       v1alpha1.CheckRunSpec{Test: "t", Node: "w1", Trigger: v1alpha1.TriggerManual},
			}
			if err := c.Create(ctx, run); err != nil {
				t.Fatalf("creating CheckRun: %v", err)
			}
			key := client.ObjectKeyFromObject(run)
			reconcile := func(step string) {
				t.Helper()
				if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
					t.Fatalf("%s: Reconcile() error = %v", step, err)
				}
			}

			// Dispatch: the owner patch is refused and the run starts all the
			// same. The executor repeats the patch in the same pass.
			reconcile("dispatch")
			got := fetch(t, ctx, c, key, &v1alpha1.CheckRun{})
			if got.Status.Phase != v1alpha1.CheckRunRunning || refused != tc.refusals {
				t.Fatalf("after the dispatch: phase = %s, refused patches = %d; want Running and %d", got.Status.Phase, refused, tc.refusals)
			}
			if owned := metav1.IsControlledBy(got, test); owned != tc.afterStart {
				t.Fatalf("after the dispatch: owner references = %+v, want controlled by the NodeTest: %t", got.OwnerReferences, tc.afterStart)
			}

			// The next pass repeats the patch, and this time it goes through.
			reconcile("next pass")
			if got := fetch(t, ctx, c, key, &v1alpha1.CheckRun{}); !metav1.IsControlledBy(got, test) {
				t.Fatalf("after the next pass: owner references = %+v, want the NodeTest as controller", got.OwnerReferences)
			}

			// The run finishes with its owner in place.
			pod := requirePods(t, ctx, c, "ns", 1)[0]
			done(&pod, corev1.PodSucceeded, 0)
			if err := c.Status().Update(ctx, &pod); err != nil {
				t.Fatalf("finishing the plugin Pod: %v", err)
			}
			reconcile("collect")
			if got := fetch(t, ctx, c, key, &v1alpha1.CheckRun{}); got.Status.Phase != v1alpha1.CheckRunSucceeded || !metav1.IsControlledBy(got, test) {
				t.Errorf("phase = %s, owner references = %+v; want Succeeded and the NodeTest as controller", got.Status.Phase, got.OwnerReferences)
			}
		})
	}
}
