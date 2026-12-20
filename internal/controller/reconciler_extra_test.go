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
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/event"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)

// errAPIDown stands in for a call to the API server that did not succeed.
var errAPIDown = errors.New("the API server is not answering")

// ---- helpers shared by these tests ----

// reconcileLoop is the part of a reconciler the tests drive.
type reconcileLoop interface {
	Reconcile(context.Context, ctrl.Request) (ctrl.Result, error)
}

// expectReconcile calls Reconcile and fails the test unless it returned
// exactly want and an error that matches wantErr.
func expectReconcile(t *testing.T, ctx context.Context, r reconcileLoop, request ctrl.Request, want ctrl.Result, wantErr error) {
	t.Helper()
	got, err := r.Reconcile(ctx, request)
	if !errors.Is(err, wantErr) {
		t.Fatalf("Reconcile(%s) error = %v, want %v", request.Name, err, wantErr)
	}
	if got != want {
		t.Fatalf("Reconcile(%s) = %+v, want %+v", request.Name, got, want)
	}
}

// reconcileOK calls Reconcile, fails the test on an error and returns the
// result for the test to look at.
func reconcileOK(t *testing.T, ctx context.Context, r reconcileLoop, request ctrl.Request) ctrl.Result {
	t.Helper()
	got, err := r.Reconcile(ctx, request)
	if err != nil {
		t.Fatalf("Reconcile(%s) error = %v", request.Name, err)
	}
	return got
}

// requireRequeueWithin fails unless result asks to be looked at again after
// more than min and at most max.
func requireRequeueWithin(t *testing.T, result ctrl.Result, min, max time.Duration) {
	t.Helper()
	if result.RequeueAfter <= min || result.RequeueAfter > max {
		t.Fatalf("result = %+v, want a requeue after more than %s and at most %s", result, min, max)
	}
}

// req is the request of an object; namespace is empty for cluster scoped ones.
func req(namespace, name string) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: name}}
}

// fetch copies the object at key out of the cluster and fails the test when
// it is gone.
func fetch[T client.Object](t *testing.T, ctx context.Context, c client.Client, key client.ObjectKey, obj T) T {
	t.Helper()
	if err := c.Get(ctx, key, obj); err != nil {
		t.Fatalf("getting %T %s: %v", obj, key, err)
	}
	return obj
}

// requirePods returns the Pods of a namespace and fails unless there are
// exactly want of them.
func requirePods(t *testing.T, ctx context.Context, c client.Client, namespace string, want int) []corev1.Pod {
	t.Helper()
	var list corev1.PodList
	if err := c.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		t.Fatalf("listing the Pods: %v", err)
	}
	if len(list.Items) != want {
		names := make([]string, 0, len(list.Items))
		for _, pod := range list.Items {
			names = append(names, pod.Name)
		}
		t.Fatalf("%d Pods in %s (%v), want %d", len(list.Items), namespace, names, want)
	}
	return list.Items
}

// requireRuns fails unless the namespace holds exactly want CheckRuns and
// returns their sorted names.
func requireRuns(t *testing.T, c client.Client, namespace string, want int) []string {
	t.Helper()
	runs := listRuns(t, c, namespace)
	names := make([]string, 0, len(runs))
	for _, run := range runs {
		names = append(names, run.Name)
	}
	slices.Sort(names)
	if len(names) != want {
		t.Fatalf("CheckRuns = %v, want %d", names, want)
	}
	return names
}

// requirePhase fails unless the CheckRun is in the phase with the reason, and
// returns it. A run without a status counts as Pending, the way the engine
// treats it.
func requirePhase(t *testing.T, ctx context.Context, c client.Client, key client.ObjectKey, phase v1alpha1.CheckRunPhase, reason string) *v1alpha1.CheckRun {
	t.Helper()
	run := fetch(t, ctx, c, key, &v1alpha1.CheckRun{})
	got := run.Status.Phase
	if got == "" {
		got = v1alpha1.CheckRunPending
	}
	if got != phase || run.Status.Reason != reason {
		t.Fatalf("CheckRun %s is %s/%s (message %q), want %s/%s", key.Name, run.Status.Phase, run.Status.Reason, run.Status.Message, phase, reason)
	}
	return run
}

// recorded drains the events that are waiting on the recorder.
func recorded(t *testing.T, recorder record.EventRecorder) []string {
	t.Helper()
	fake, ok := recorder.(*record.FakeRecorder)
	if !ok {
		t.Fatalf("the recorder is a %T, want a *record.FakeRecorder", recorder)
	}
	var events []string
	for {
		select {
		case message := <-fake.Events:
			events = append(events, message)
		default:
			return events
		}
	}
}

// requireEvents fails unless the recorder holds exactly one event per entry
// of want, in this order, each containing its entry. No entry means that
// nothing was recorded.
func requireEvents(t *testing.T, recorder record.EventRecorder, want ...string) {
	t.Helper()
	got := recorded(t, recorder)
	if len(got) != len(want) {
		t.Fatalf("events = %q, want %d event(s) containing %q", got, len(want), want)
	}
	for i := range want {
		if !strings.Contains(got[i], want[i]) {
			t.Errorf("event %d = %q, want it to contain %q", i, got[i], want[i])
		}
	}
}

// writes counts what a reconciler wrote through a wrapped client.
type writes struct {
	patch  int
	status int
}

// trackWrites wraps c so that Patch and status Update calls are counted.
func trackWrites(c client.Client) (client.WithWatch, *writes) {
	count := &writes{}
	return intercepting(c, interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			count.patch++
			return cl.Patch(ctx, obj, patch, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, cl client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			count.status++
			return cl.SubResource(subResource).Update(ctx, obj, opts...)
		},
	}), count
}

// intercepting wraps c so that its calls go through funcs first.
func intercepting(c client.Client, funcs interceptor.Funcs) client.WithWatch {
	return interceptor.NewClient(c.(client.WithWatch), funcs)
}

// conflictOn wraps c so that every status update of an object of the type
// kind loses an optimistic concurrency race: another writer gets to the
// object first and moves its resourceVersion on.
func conflictOn(c client.Client, kind string) client.WithWatch {
	return intercepting(c, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, cl client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if fmt.Sprintf("%T", obj) == kind {
				latest := obj.DeepCopyObject().(client.Object)
				if err := cl.Get(ctx, client.ObjectKeyFromObject(obj), latest); err != nil {
					return err
				}
				latest.SetAnnotations(map[string]string{"example.com/concurrent-writer": time.Now().Format(time.RFC3339Nano)})
				if err := cl.Update(ctx, latest); err != nil {
					return err
				}
			}
			return cl.SubResource(subResource).Update(ctx, obj, opts...)
		},
	})
}

// laggingClient wraps c so that, for as long as *lagging is true, the list
// of Pending CheckRuns keeps answering with stale, the copy of a refused run
// the informer cache had before its refusal was written (T8).
func laggingClient(c client.Client, stale *v1alpha1.CheckRun, lagging *bool) client.WithWatch {
	return intercepting(c, interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := cl.List(ctx, list, opts...); err != nil {
				return err
			}
			runs, ok := list.(*v1alpha1.CheckRunList)
			if !ok || !*lagging {
				return nil
			}
			var options client.ListOptions
			options.ApplyOptions(opts)
			if options.FieldSelector != nil && options.FieldSelector.Matches(fields.Set{CheckRunPhaseIndex: string(v1alpha1.CheckRunPending)}) {
				runs.Items = append(runs.Items, *stale.DeepCopy())
			}
			return nil
		},
	})
}

// countWritesOf wraps c so that the owner patches and the status updates of
// the CheckRun name are counted, once they went through: a write the API
// server refused with a conflict produced nothing and is not counted.
func countWritesOf(c client.Client, name string) (client.WithWatch, *writes) {
	count := &writes{}
	return intercepting(c, interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			err := cl.Patch(ctx, obj, patch, opts...)
			if err == nil {
				if run, ok := obj.(*v1alpha1.CheckRun); ok && run.Name == name {
					count.patch++
				}
			}
			return err
		},
		SubResourceUpdate: func(ctx context.Context, cl client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			err := cl.SubResource(subResource).Update(ctx, obj, opts...)
			if err == nil {
				if run, ok := obj.(*v1alpha1.CheckRun); ok && run.Name == name && subResource == "status" {
					count.status++
				}
			}
			return err
		},
	}), count
}

// runsCounted returns how many runs the check_runs_total counter has counted
// under exactly the labels want. The counter vec is internal to the engine
// and the registry accumulates over the whole test binary, so a test reads
// the series of its own run out of the gathered registry and compares what
// a reconcile added.
func runsCounted(t *testing.T, want map[string]string) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering the registry: %v", err)
	}
	var total float64
	for _, f := range families {
		if f.GetName() != metricNameRunsTotal {
			continue
		}
		for _, m := range f.GetMetric() {
			labels := make(map[string]string, len(m.GetLabel()))
			for _, pair := range m.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			if len(labels) == len(want) && matchesLabels(labels, want) {
				total += m.GetCounter().GetValue()
			}
		}
	}
	return total
}

// metricNameRunsTotal is node_health_engine_check_runs_total, the counter
// the refusals at dispatch are counted in.
const metricNameRunsTotal = "node_health_engine_check_runs_total"

// matchesLabels reports whether labels carries every entry of want.
func matchesLabels(labels, want map[string]string) bool {
	for name, value := range want {
		if labels[name] != value {
			return false
		}
	}
	return true
}

// queued is a CheckRun that waits for capacity.
func queued(namespace, name, test, nodeName string, created time.Time) *v1alpha1.CheckRun {
	return &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, CreationTimestamp: metav1.Time{Time: created}},
		Spec:       v1alpha1.CheckRunSpec{Test: test, Node: nodeName},
	}
}

// started is a Running CheckRun whose Pod was created attempts times and
// whose plugin startedAgo.
func started(namespace, name, test, nodeName string, startedAgo time.Duration, attempts int32) *v1alpha1.CheckRun {
	return &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, UID: types.UID("uid-" + name)},
		Spec:       v1alpha1.CheckRunSpec{Test: test, Node: nodeName},
		Status: v1alpha1.CheckRunStatus{
			Phase:       v1alpha1.CheckRunRunning,
			Attempts:    attempts,
			StartedTime: &metav1.Time{Time: time.Now().Add(-startedAgo)},
		},
	}
}

// pluginPod is the plugin Pod of run.
func pluginPod(run *v1alpha1.CheckRun, mutate func(*corev1.Pod)) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: engine.PodName(run.UID, run.Namespace, run.Name), Namespace: run.Namespace},
		Spec:       corev1.PodSpec{NodeName: run.Spec.Node},
	}
	if mutate != nil {
		mutate(pod)
	}
	return pod
}

// waiting makes the plugin container of a Pod wait with the reason.
func waiting(reason, message string) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		pod.Status.Phase = corev1.PodPending
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: engine.ContainerName, State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message},
		}}}
	}
}

// done finishes a plugin Pod: its phase and the exit code of its container.
func done(pod *corev1.Pod, phase corev1.PodPhase, exitCode int32) {
	pod.Status.Phase = phase
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: engine.ContainerName, State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{ExitCode: exitCode},
	}}}
}

// logsThat returns a LogReader whose stream holds content and then fails
// with err, if err is not nil.
func logsThat(content string, err error) func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
	return func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
		var stream io.Reader = strings.NewReader(content)
		if err != nil {
			stream = io.MultiReader(stream, failingReader{err})
		}
		return io.NopCloser(stream), nil
	}
}

// failingReader always fails.
type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

// steppedClock returns a clock that starts at start and advances by step on
// every call. Tests drive dispatch passes in rapid succession, which the
// cooldown of the dispatcher would otherwise spread out; a reconciler with
// this clock runs every pass a test asks for, one after the other.
func steppedClock(start time.Time, step time.Duration) func() time.Time {
	current := start
	return func() time.Time {
		t := current
		current = current.Add(step)
		return t
	}
}

// newRunReconciler is a CheckRunReconciler whose plugin Pods print output.
func newRunReconciler(c client.Client, output string, mutate func(*CheckRunReconciler)) *CheckRunReconciler {
	r := &CheckRunReconciler{
		Client:            c,
		Scheme:            testScheme(),
		Recorder:          record.NewFakeRecorder(256),
		APIReader:         c,
		MaxConcurrentRuns: 4,
		PodStartTimeout:   time.Minute,
		// The stepped clock keeps every pass of the test outside the cooldown
		// of the previous one. A test of the cooldown itself replaces it
		// through mutate.
		now: steppedClock(time.Now(), dispatchCooldown),
	}
	r.LogReader = logsThat(output, nil)
	if mutate != nil {
		mutate(r)
	}
	return r
}

// newNodeTestReconciler is a NodeTestReconciler on c.
func newNodeTestReconciler(c client.Client) *NodeTestReconciler {
	return &NodeTestReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(256)}
}

// newNodeHealthReconciler is a NodeHealthReconciler on c.
func newNodeHealthReconciler(c client.Client) *NodeHealthReconciler {
	return &NodeHealthReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(256)}
}

// setSuspend changes spec.suspend of a NodeTest.
func setSuspend(t *testing.T, ctx context.Context, c client.Client, key client.ObjectKey, suspend bool) {
	t.Helper()
	test := fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
	test.Spec.Suspend = suspend
	if err := c.Update(ctx, test); err != nil {
		t.Fatalf("updating spec.suspend of NodeTest %s: %v", key.Name, err)
	}
}

// requestKeys renders requests as "namespace/name" so that they compare.
func requestKeys(requests []reconcile.Request) []string {
	keys := make([]string, 0, len(requests))
	for _, request := range requests {
		keys = append(keys, request.Namespace+"/"+request.Name)
	}
	return keys
}

// taintKeys renders the taints of a node as sorted "key=value:effect".
func taintKeys(n *corev1.Node) []string {
	keys := make([]string, 0, len(n.Spec.Taints))
	for _, taint := range n.Spec.Taints {
		keys = append(keys, fmt.Sprintf("%s=%s:%s", taint.Key, taint.Value, taint.Effect))
	}
	slices.Sort(keys)
	return keys
}

// hasLabels reports whether labels carries every label of want.
func hasLabels(labels, want map[string]string) bool {
	for name, value := range want {
		if labels[name] != value {
			return false
		}
	}
	return true
}

// exportedGauge reads the value of the engine gauge series that carries the
// labels want, and reports whether it exists.
func exportedGauge(t *testing.T, name string, want map[string]string) (float64, bool) {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering the metrics: %v", err)
	}
	for _, f := range families {
		if f.GetName() != "node_health_engine_"+name {
			continue
		}
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, pair := range m.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			if hasLabels(labels, want) {
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

// requireGauge fails unless the engine gauge series with the labels want
// exists and has the value want.
func requireGauge(t *testing.T, name string, labels map[string]string, want float64) {
	t.Helper()
	got, ok := exportedGauge(t, name, labels)
	if !ok || got != want {
		t.Fatalf("%s%v = %v (exported %t), want %v", name, labels, got, ok, want)
	}
}

// ---- PluginReconciler ----

func TestPluginReconcilerReportsUsageAndImage(t *testing.T) {
	ctx := context.Background()
	plugin := echoPlugin("ns")
	plugin.Generation = 7
	// Two NodeTests of the namespace use the plugin, one uses another plugin
	// and one in another namespace merely uses a plugin with the same name.
	unused := echoPlugin("ns")
	unused.Name = "lonely"
	c, w := trackWrites(newClient(t, plugin,
		newTest("ns", "a", nil),
		newTest("ns", "b", nil),
		newTest("ns", "c", func(test *v1alpha1.NodeTest) { test.Spec.Plugin = "other" }),
		newTest("other", "d", nil),
		unused,
	))
	r := &PluginReconciler{Client: c, Recorder: record.NewFakeRecorder(256)}

	expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)

	got := fetch(t, ctx, c, client.ObjectKeyFromObject(plugin), &v1alpha1.Plugin{})
	if got.Status.Tests != 2 {
		t.Errorf("status.tests = %d, want the 2 NodeTests of the namespace that use the plugin", got.Status.Tests)
	}
	if got.Status.Image != plugin.Spec.Pod.Image {
		t.Errorf("status.image = %q, want %q", got.Status.Image, plugin.Spec.Pod.Image)
	}
	if got.Status.ObservedGeneration != 7 {
		t.Errorf("status.observedGeneration = %d, want 7", got.Status.ObservedGeneration)
	}
	if len(got.Status.Conditions) != 1 {
		t.Fatalf("%d conditions, want only Ready: %+v", len(got.Status.Conditions), got.Status.Conditions)
	}
	ready := findCondition(t, got.Status.Conditions, ConditionReady)
	if ready.Status != metav1.ConditionTrue || ready.Reason != "Accepted" || ready.ObservedGeneration != 7 || ready.Message == "" {
		t.Errorf("Ready condition = %+v, want True/Accepted with a message, observed at generation 7", ready)
	}
	// The first observation only records the image: there is no earlier one to announce.
	requireEvents(t, r.Recorder)

	// Nothing changed, so nothing is written.
	expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
	if w.status != 1 {
		t.Errorf("%d status writes for two reconciles of an unchanged plugin, want 1", w.status)
	}

	// A plugin that no NodeTest uses reports zero.
	expectReconcile(t, ctx, r, req("ns", "lonely"), ctrl.Result{}, nil)
	lonely := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "lonely"}, &v1alpha1.Plugin{})
	if lonely.Status.Tests != 0 {
		t.Errorf("status.tests of an unused plugin = %d, want 0", lonely.Status.Tests)
	}
}

func TestPluginReconcilerAnnouncesImageChanges(t *testing.T) {
	ctx := context.Background()

	t.Run("a changed image is announced once", func(t *testing.T) {
		plugin := echoPlugin("ns")
		c := newClient(t, plugin)
		r := &PluginReconciler{Client: c, Recorder: record.NewFakeRecorder(256)}
		key := client.ObjectKeyFromObject(plugin)

		expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
		requireEvents(t, r.Recorder)

		got := fetch(t, ctx, c, key, &v1alpha1.Plugin{})
		got.Spec.Pod.Image = "busybox:1.37"
		if err := c.Update(ctx, got); err != nil {
			t.Fatalf("changing the image: %v", err)
		}
		expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
		requireEvents(t, r.Recorder, `Normal PluginUpdated Image changed from "busybox:1.36" to "busybox:1.37"; the next CheckRun uses the new one`)
		if got := fetch(t, ctx, c, key, &v1alpha1.Plugin{}); got.Status.Image != "busybox:1.37" {
			t.Errorf("status.image = %q, want busybox:1.37", got.Status.Image)
		}

		// The change was announced: repeating it would be noise.
		expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
		requireEvents(t, r.Recorder)

		// A change elsewhere in the spec is observed but not announced.
		got = fetch(t, ctx, c, key, &v1alpha1.Plugin{})
		got.Spec.Pod.Args = []string{"echo hi"}
		got.Generation++
		if err := c.Update(ctx, got); err != nil {
			t.Fatalf("changing the arguments: %v", err)
		}
		expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
		requireEvents(t, r.Recorder)
		if got := fetch(t, ctx, c, key, &v1alpha1.Plugin{}); got.Status.ObservedGeneration != 1 {
			t.Errorf("status.observedGeneration = %d, want 1", got.Status.ObservedGeneration)
		}
	})

	t.Run("an image recorded earlier is announced by the first reconcile", func(t *testing.T) {
		plugin := echoPlugin("ns")
		plugin.Status.Image = "busybox:1.35"
		c := newClient(t, plugin)
		r := &PluginReconciler{Client: c, Recorder: record.NewFakeRecorder(256)}

		expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
		requireEvents(t, r.Recorder, `Normal PluginUpdated Image changed from "busybox:1.35" to "busybox:1.36"`)
	})

	t.Run("without a recorder nothing is announced", func(t *testing.T) {
		plugin := echoPlugin("ns")
		plugin.Status.Image = "busybox:1.35"
		c := newClient(t, plugin)
		r := &PluginReconciler{Client: c}

		expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, nil)
		if got := fetch(t, ctx, c, client.ObjectKeyFromObject(plugin), &v1alpha1.Plugin{}); got.Status.Image != "busybox:1.36" {
			t.Errorf("status.image = %q, want busybox:1.36", got.Status.Image)
		}
	})
}

func TestPluginReconcilerErrors(t *testing.T) {
	ctx := context.Background()

	t.Run("a Plugin that is gone is ignored", func(t *testing.T) {
		r := &PluginReconciler{Client: newClient(t), Recorder: record.NewFakeRecorder(16)}
		expectReconcile(t, ctx, r, req("ns", "gone"), ctrl.Result{}, nil)
	})

	t.Run("listing the NodeTests fails", func(t *testing.T) {
		c := intercepting(newClient(t, echoPlugin("ns")), interceptor.Funcs{
			List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
				return errAPIDown
			},
		})
		r := &PluginReconciler{Client: c, Recorder: record.NewFakeRecorder(16)}
		expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{}, errAPIDown)
	})

	t.Run("a status conflict is requeued", func(t *testing.T) {
		plugin := echoPlugin("ns")
		c := conflictOn(newClient(t, plugin, newTest("ns", "t", nil)), "*v1alpha1.Plugin")
		r := &PluginReconciler{Client: c, Recorder: record.NewFakeRecorder(16)}

		expectReconcile(t, ctx, r, req("ns", "echo"), ctrl.Result{RequeueAfter: time.Millisecond}, nil)
		// The lost write left no trace: the retry starts from scratch.
		if got := fetch(t, ctx, c, client.ObjectKeyFromObject(plugin), &v1alpha1.Plugin{}); got.Status.Tests != 0 || got.Status.Image != "" {
			t.Errorf("status = %+v after a conflicted write, want it untouched", got.Status)
		}
	})
}

// ---- NodeTestReconciler: scheduling ----

func TestNodeTestConcurrencyPolicy(t *testing.T) {
	ctx := context.Background()
	fresh := engine.TriggerRunName("t", "w1", "nonce-1")
	for _, tc := range []struct {
		name    string
		policy  v1alpha1.ConcurrencyPolicy
		phase   v1alpha1.CheckRunPhase // the phase of the run that is already on the node
		keepOld bool
		wantNew bool
	}{
		{"Forbid waits for the pending run on the node", v1alpha1.ConcurrencyForbid, v1alpha1.CheckRunPending, true, false},
		{"Forbid waits for the running run on the node", v1alpha1.ConcurrencyForbid, v1alpha1.CheckRunRunning, true, false},
		{"Forbid waits for a queued run that has no status yet", v1alpha1.ConcurrencyForbid, "", true, false},
		{"Replace discards the pending run on the node", v1alpha1.ConcurrencyReplace, v1alpha1.CheckRunPending, false, true},
		{"Replace discards the running run on the node", v1alpha1.ConcurrencyReplace, v1alpha1.CheckRunRunning, false, true},
		{"Allow runs next to the active run", v1alpha1.ConcurrencyAllow, v1alpha1.CheckRunRunning, true, true},
		{"an unset policy forbids like the default of the CRD", "", v1alpha1.CheckRunRunning, true, false},
		{"a succeeded run does not keep the node busy", v1alpha1.ConcurrencyForbid, v1alpha1.CheckRunSucceeded, true, true},
		{"a failed run does not keep the node busy", v1alpha1.ConcurrencyForbid, v1alpha1.CheckRunFailed, true, true},
		{"an errored run does not keep the node busy", v1alpha1.ConcurrencyForbid, v1alpha1.CheckRunError, true, true},
		{"a timed out run does not keep the node busy", v1alpha1.ConcurrencyForbid, v1alpha1.CheckRunTimedOut, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			old := queued("ns", "old", "t", "w1", now)
			old.Status.Phase = tc.phase
			if tc.phase.Final() {
				old.Status.FinishedTime = &metav1.Time{Time: now}
			}
			test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
				test.Spec.DeferFirstRun = true
				test.Spec.ConcurrencyPolicy = tc.policy
				test.Annotations = map[string]string{v1alpha1.AnnotationTrigger: "nonce-1"}
			})
			c := newClient(t, node("w1", nil), echoPlugin("ns"), test, old)
			r := newNodeTestReconciler(c)

			// The hourly schedule is still ahead: come back for its next slot.
			requireRequeueWithin(t, reconcileOK(t, ctx, r, req("ns", "t")), 55*time.Minute, time.Hour)

			want := 0
			if tc.keepOld {
				want++
			}
			if tc.wantNew {
				want++
			}
			names := requireRuns(t, c, "ns", want)
			if slices.Contains(names, "old") != tc.keepOld || slices.Contains(names, fresh) != tc.wantNew {
				t.Fatalf("CheckRuns = %v, want old=%t and new=%t", names, tc.keepOld, tc.wantNew)
			}
			var active int32
			if tc.keepOld && !tc.phase.Final() {
				active++
			}
			if tc.wantNew {
				active++
				for _, run := range listRuns(t, c, "ns") {
					if run.Name == fresh && (run.Spec.Trigger != v1alpha1.TriggerByEvent || run.Spec.Node != "w1" || len(run.OwnerReferences) != 1) {
						t.Errorf("the new run = %+v, want a Trigger run on w1 owned by the NodeTest", run)
					}
				}
			}
			// The trigger is consumed whether or not anything could be
			// scheduled, and its event reports what it created. A run that
			// finished Failed also makes the node fail, which is reported after.
			got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
			if got.Status.LastTrigger != "nonce-1" {
				t.Errorf("status.lastTrigger = %q, want nonce-1", got.Status.LastTrigger)
			}
			created := 0
			if tc.wantNew {
				created = 1
			}
			events := []string{fmt.Sprintf("Normal Triggered Created %d run(s) across 1 target node(s) through the %s annotation", created, v1alpha1.AnnotationTrigger)}
			if tc.phase == v1alpha1.CheckRunFailed {
				events = append(events, "Warning NodeCheckFailed Node w1 fails: no verdict")
			}
			requireEvents(t, r.Recorder, events...)

			// status.active counts the runs this reconcile created too: the
			// runs createRuns returned are appended to the list of the same
			// pass (issue #106), so the first pass already wrote the count
			// and a second pass changes nothing.
			reconcileOK(t, ctx, r, req("ns", "t"))
			requireEvents(t, r.Recorder)
			got = fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
			if got.Status.Active != active {
				t.Errorf("status.active = %d, want %d", got.Status.Active, active)
			}
			requireRuns(t, c, "ns", want)
		})
	}
}

func TestNodeTestRetryOfAHandledTriggerCreatesNothing(t *testing.T) {
	ctx := context.Background()
	name := engine.TriggerRunName("t", "w1", "nonce-1")
	// The run of the trigger exists, but the status write that recorded the
	// nonce was lost, so the trigger looks new again.
	existing := queued("ns", name, "t", "w1", time.Now())
	existing.Status.Phase = v1alpha1.CheckRunRunning
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.DeferFirstRun = true
		test.Spec.ConcurrencyPolicy = v1alpha1.ConcurrencyForbid
		test.Annotations = map[string]string{v1alpha1.AnnotationTrigger: "nonce-1"}
	})
	c := newClient(t, node("w1", nil), echoPlugin("ns"), test, existing)
	r := newNodeTestReconciler(c)

	requireRequeueWithin(t, reconcileOK(t, ctx, r, req("ns", "t")), 55*time.Minute, time.Hour)

	// Not even Forbid makes the retry touch or duplicate its own run: a
	// replaced one would be back in the queue without a status.
	if names := requireRuns(t, c, "ns", 1); names[0] != name {
		t.Errorf("CheckRuns = %v, want only %q", names, name)
	}
	key := client.ObjectKey{Namespace: "ns", Name: name}
	requirePhase(t, ctx, c, key, v1alpha1.CheckRunRunning, "")
	if got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{}); got.Status.LastTrigger != "nonce-1" {
		t.Errorf("status.lastTrigger = %q, want nonce-1", got.Status.LastTrigger)
	}
	requireEvents(t, r.Recorder, "Normal Triggered")
}

func TestNodeTestSuspendStopsTheCron(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.Suspend = true })
	// What an earlier reconcile published must not survive the suspension.
	test.Status.NextScheduleTime = &metav1.Time{Time: time.Now().Add(-time.Minute)}
	c := newClient(t, node("w1", nil), echoPlugin("ns"), test)
	r := newNodeTestReconciler(c)
	key := client.ObjectKey{Namespace: "ns", Name: "t"}

	// Suspended: nothing is scheduled, the next slot is cleared and the
	// controller does not ask to be woken for a slot.
	expectReconcile(t, ctx, r, req("ns", "t"), ctrl.Result{}, nil)
	requireRuns(t, c, "ns", 0)
	got := fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
	if got.Status.NextScheduleTime != nil || got.Status.LastScheduleTime != nil {
		t.Errorf("next/last schedule time = %v/%v while suspended, want none", got.Status.NextScheduleTime, got.Status.LastScheduleTime)
	}
	// The targets are still tracked, so the status does not go blank.
	if got.Status.Summary.Total != 1 {
		t.Errorf("summary.total = %d while suspended, want 1", got.Status.Summary.Total)
	}

	// Resumed: a test that never ran goes out right away.
	setSuspend(t, ctx, c, key, false)
	expectReconcile(t, ctx, r, req("ns", "t"), ctrl.Result{RequeueAfter: time.Hour}, nil)
	requireRuns(t, c, "ns", 1)
	got = fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
	if got.Status.LastScheduleTime == nil || got.Status.NextScheduleTime == nil {
		t.Fatalf("last/next schedule time = %v/%v after the resume, want both", got.Status.LastScheduleTime, got.Status.NextScheduleTime)
	}
	first := *got.Status.LastScheduleTime

	// Suspended again: the next slot goes, the run that went out stays.
	setSuspend(t, ctx, c, key, true)
	expectReconcile(t, ctx, r, req("ns", "t"), ctrl.Result{}, nil)
	requireRuns(t, c, "ns", 1)
	got = fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
	if got.Status.NextScheduleTime != nil || got.Status.LastScheduleTime == nil || !got.Status.LastScheduleTime.Equal(&first) {
		t.Errorf("next/last schedule time = %v/%v while suspended, want none and %v", got.Status.NextScheduleTime, got.Status.LastScheduleTime, first)
	}

	// Reconciling a suspended test again changes nothing.
	expectReconcile(t, ctx, r, req("ns", "t"), ctrl.Result{}, nil)
	requireRuns(t, c, "ns", 1)

	// Resumed again: the next slot is published once more and nothing is
	// caught up, the slot an hour after the first run is still ahead.
	setSuspend(t, ctx, c, key, false)
	requireRequeueWithin(t, reconcileOK(t, ctx, r, req("ns", "t")), 55*time.Minute, time.Hour)
	requireRuns(t, c, "ns", 1)
	got = fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
	if next := got.Status.NextScheduleTime; next == nil || !next.Time.Equal(first.Add(time.Hour)) {
		t.Errorf("next schedule time = %v, want %v", next, first.Add(time.Hour))
	}
}

func TestNodeTestSuspendLeavesTheTriggerAlone(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		mute      bool
		wantEvent string
	}{
		{"the trigger is announced", false,
			"Normal Triggered Created 1 run(s) across 1 target node(s) through the " + v1alpha1.AnnotationTrigger + " annotation"},
		{"events are disabled", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
				test.Spec.Suspend = true
				test.Spec.Actions.DisableEvents = tc.mute
				test.Annotations = map[string]string{v1alpha1.AnnotationTrigger: "nonce-1"}
			})
			c := newClient(t, node("w1", nil), echoPlugin("ns"), test)
			r := newNodeTestReconciler(c)

			// Suspension only stops the cron: an explicit trigger still runs.
			expectReconcile(t, ctx, r, req("ns", "t"), ctrl.Result{}, nil)
			runs := listRuns(t, c, "ns")
			if len(runs) != 1 || runs[0].Spec.Trigger != v1alpha1.TriggerByEvent {
				t.Fatalf("%d CheckRuns, want exactly one Trigger run", len(runs))
			}
			if tc.wantEvent == "" {
				requireEvents(t, r.Recorder)
			} else {
				requireEvents(t, r.Recorder, tc.wantEvent)
			}
		})
	}
}

func TestNodeTestStartingDeadline(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	// The test last ran thirteen hours ago. Its schedule fires once a day,
	// twelve hours ago and twelve hours from now.
	stale := now.Add(-13 * time.Hour)
	at := now.Add(-12 * time.Hour)
	spec := fmt.Sprintf("%d %d * * *", at.Minute(), at.Hour())
	sched, err := engine.ParseSchedule(spec, now)
	if err != nil {
		t.Fatalf("parsing %q: %v", spec, err)
	}
	missed := sched.Next(stale.Truncate(time.Second))

	for _, tc := range []struct {
		name     string
		deadline *int64
		anchored bool // the last slot is recorded; otherwise the test never ran and defers its first run
		wantRuns int
	}{
		{"a slot older than the deadline is skipped", enginePtr(int64(3600)), true, 0},
		{"a slot within the deadline is scheduled", enginePtr(int64(86400)), true, 1},
		{"without a deadline every missed slot is scheduled", nil, true, 1},
		{"a zero deadline disables the limit", enginePtr(int64(0)), true, 1},
		{"the deadline applies to the first run too", enginePtr(int64(3600)), false, 0},
		{"the first run takes a missed slot when nothing limits it", nil, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
				test.Spec.Schedule = spec
				test.Spec.StartingDeadlineSeconds = tc.deadline
			})
			if tc.anchored {
				test.Status.LastScheduleTime = &metav1.Time{Time: stale}
			} else {
				test.Spec.DeferFirstRun = true
				test.CreationTimestamp = metav1.Time{Time: stale}
			}
			c := newClient(t, node("w1", nil), echoPlugin("ns"), test)
			r := newNodeTestReconciler(c)

			result := reconcileOK(t, ctx, r, req("ns", "t"))

			names := requireRuns(t, c, "ns", tc.wantRuns)
			if tc.wantRuns == 1 && names[0] != engine.RunName("t", "w1", missed) {
				t.Errorf("the run is %q, want %q, the name of the missed slot", names[0], engine.RunName("t", "w1", missed))
			}
			got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
			switch {
			case tc.wantRuns == 1:
				if got.Status.LastScheduleTime == nil || !got.Status.LastScheduleTime.Time.Equal(missed) {
					t.Errorf("last schedule time = %v, want the missed slot %v", got.Status.LastScheduleTime, missed)
				}
				if next := got.Status.NextScheduleTime; next == nil || !next.Time.Equal(engine.NextSlot(sched, missed)) {
					t.Errorf("next schedule time = %v, want the slot a day after the one that ran", next)
				}
			case tc.anchored:
				if got.Status.LastScheduleTime == nil || !got.Status.LastScheduleTime.Time.Equal(stale.Truncate(time.Second)) {
					t.Errorf("last schedule time = %v, want it untouched at %v", got.Status.LastScheduleTime, stale)
				}
			default:
				if got.Status.LastScheduleTime != nil {
					t.Errorf("last schedule time = %v, want none: the missed slot was too old to run", got.Status.LastScheduleTime)
				}
			}
			// Ran or skipped, the next slot is half a day away. It is
			// published as lying ahead, and the controller comes back an hour
			// later at the latest: a skipped slot must not leave a next slot
			// in the past that is looked at again every second.
			if result != (ctrl.Result{RequeueAfter: time.Hour}) {
				t.Errorf("result = %+v, want a requeue capped at an hour", result)
			}
			if next := got.Status.NextScheduleTime; next == nil || !next.After(now) {
				t.Errorf("next schedule time = %v, want the slot in half a day", next)
			}
		})
	}
}

func TestNodeTestCatchUpSchedulesOneRunPerNode(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.Schedule = "@every 1m"
		test.Spec.StartingDeadlineSeconds = enginePtr(int64(120))
	})
	// Ten slots went by unnoticed; only the last two minutes are within the deadline.
	test.Status.LastScheduleTime = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	c := newClient(t, node("w1", nil), node("w2", nil), echoPlugin("ns"), test)
	r := newNodeTestReconciler(c)
	key := client.ObjectKey{Namespace: "ns", Name: "t"}

	// The next slot is a minute away.
	requireRequeueWithin(t, reconcileOK(t, ctx, r, req("ns", "t")), time.Minute, time.Minute+time.Second)

	// Downtime costs one catch up run per node, not one per missed slot.
	names := requireRuns(t, c, "ns", 2)
	got := fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
	slot := got.Status.LastScheduleTime
	if slot == nil || slot.Time.Before(now.Add(-2*time.Second)) || slot.After(time.Now()) {
		t.Fatalf("last schedule time = %v, want the slot that just passed", slot)
	}
	want := []string{engine.RunName("t", "w1", slot.Time), engine.RunName("t", "w2", slot.Time)}
	slices.Sort(want)
	if !slices.Equal(names, want) {
		t.Errorf("CheckRuns = %v, want %v: one run per node for the latest slot", names, want)
	}
	for _, run := range listRuns(t, c, "ns") {
		if run.Spec.ScheduledTime == nil || !run.Spec.ScheduledTime.Equal(slot) || run.Spec.Trigger != v1alpha1.TriggerSchedule {
			t.Errorf("CheckRun %s belongs to %+v, want the Schedule slot %v", run.Name, run.Spec.ScheduledTime, slot)
		}
	}
	if next := got.Status.NextScheduleTime; next == nil || !next.Time.Equal(slot.Add(time.Minute)) {
		t.Errorf("next schedule time = %v, want a minute after the slot %v", next, slot)
	}

	// The catch up is done: looking again before the next slot adds nothing.
	reconcileOK(t, ctx, r, req("ns", "t"))
	requireRuns(t, c, "ns", 2)
}

func TestNodeTestFirstRunTakesAMissedSlot(t *testing.T) {
	ctx := context.Background()
	now := time.Now()

	t.Run("a wall-clock schedule keeps its slots", func(t *testing.T) {
		// Created thirteen hours ago with a schedule that fires once a day,
		// twelve hours ago and twelve hours from now: the slot that went by
		// unnoticed serves as the first run.
		at := now.Add(-12 * time.Hour)
		spec := fmt.Sprintf("%d %d * * *", at.Minute(), at.Hour())
		sched, err := engine.ParseSchedule(spec, now)
		if err != nil {
			t.Fatalf("parsing %q: %v", spec, err)
		}
		created := now.Add(-13 * time.Hour).Truncate(time.Second)
		missed := sched.Next(created)
		test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
			test.Spec.Schedule = spec
			test.CreationTimestamp = metav1.Time{Time: created}
		})
		c := newClient(t, node("w1", nil), echoPlugin("ns"), test)
		r := newNodeTestReconciler(c)

		expectReconcile(t, ctx, r, req("ns", "t"), ctrl.Result{RequeueAfter: time.Hour}, nil)
		if names := requireRuns(t, c, "ns", 1); names[0] != engine.RunName("t", "w1", missed) {
			t.Errorf("CheckRuns = %v, want the run of the missed slot %q", names, engine.RunName("t", "w1", missed))
		}
		got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
		if got.Status.LastScheduleTime == nil || !got.Status.LastScheduleTime.Time.Equal(missed) {
			t.Errorf("last schedule time = %v, want the missed slot %v", got.Status.LastScheduleTime, missed)
		}
		if next := got.Status.NextScheduleTime; next == nil || !next.Time.Equal(engine.NextSlot(sched, missed)) {
			t.Errorf("next schedule time = %v, want the slot a day later: the schedule stays aligned", next)
		}
	})

	t.Run("an interval schedule has no phase", func(t *testing.T) {
		// @every 1h means an hour after the last run. A test created 65
		// minutes ago therefore does not catch up on some fixed slot: it runs
		// now, and the run is named after that moment.
		created := now.Add(-65 * time.Minute).Truncate(time.Second)
		test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
			test.CreationTimestamp = metav1.Time{Time: created}
		})
		c := newClient(t, node("w1", nil), echoPlugin("ns"), test)
		r := newNodeTestReconciler(c)

		expectReconcile(t, ctx, r, req("ns", "t"), ctrl.Result{RequeueAfter: time.Hour}, nil)
		got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
		slot := got.Status.LastScheduleTime
		if slot == nil || slot.Time.Before(now.Add(-2*time.Second)) || slot.After(time.Now()) {
			t.Fatalf("last schedule time = %v, want the moment of the reconcile", slot)
		}
		if names := requireRuns(t, c, "ns", 1); names[0] != engine.RunName("t", "w1", slot.Time) {
			t.Errorf("CheckRuns = %v, want the run named after %q", names, engine.RunName("t", "w1", slot.Time))
		}
		if next := got.Status.NextScheduleTime; next == nil || !next.Time.Equal(slot.Add(time.Hour)) {
			t.Errorf("next schedule time = %v, want an hour after the run", next)
		}
	})
}

func TestNodeTestConditions(t *testing.T) {
	ctx := context.Background()
	present := func(*v1alpha1.Plugin) {}
	declares := func(names ...string) func(*v1alpha1.Plugin) {
		return func(plugin *v1alpha1.Plugin) {
			for _, name := range names {
				plugin.Spec.Outputs = append(plugin.Spec.Outputs, v1alpha1.PluginOutput{Name: name})
			}
		}
	}
	expects := func(names ...string) func(*v1alpha1.NodeTest) {
		return func(test *v1alpha1.NodeTest) {
			for _, name := range names {
				test.Spec.Expect = append(test.Spec.Expect, v1alpha1.Expectation{Metric: name, Op: v1alpha1.CompareEq, Value: enginePtr(1.0)})
			}
		}
	}
	invalidSchedule := func(test *v1alpha1.NodeTest) { test.Spec.Schedule = "every five minutes" }
	noNode := func(test *v1alpha1.NodeTest) { test.Spec.NodeSelector = map[string]string{"role": "gpu"} }

	// An invalid schedule has no next slot to be woken for; a valid hourly
	// one that just ran requeues an hour ahead.
	none, hourly := ctrl.Result{}, ctrl.Result{RequeueAfter: time.Hour}
	for _, tc := range []struct {
		name          string
		plugin        func(*v1alpha1.Plugin) // nil: the Plugin does not exist
		test          func(*v1alpha1.NodeTest)
		result        ctrl.Result
		ready         metav1.ConditionStatus
		readyReason   string
		expectations  metav1.ConditionStatus
		expectReason  string
		expectMessage string // contained in the message of the Expectations condition
	}{
		{"everything is in place", present, nil, hourly,
			metav1.ConditionTrue, ReasonReady, metav1.ConditionTrue, ReasonMetricsDeclared, ""},
		{"an invalid schedule", present, invalidSchedule, none,
			metav1.ConditionFalse, ReasonInvalidSchedule, metav1.ConditionTrue, ReasonMetricsDeclared, ""},
		{"a missing Plugin", nil, nil, hourly,
			metav1.ConditionFalse, ReasonPluginNotFound, metav1.ConditionTrue, ReasonMetricsDeclared, ""},
		{"no node matches", present, noNode, hourly,
			metav1.ConditionFalse, ReasonNoTargetNodes, metav1.ConditionTrue, ReasonMetricsDeclared, ""},
		{"an expectation on an undeclared metric", declares("scores"), expects("scores", "answers"), hourly,
			metav1.ConditionTrue, ReasonReady, metav1.ConditionFalse, ReasonUndeclaredMetric, "metrics not declared by Plugin echo: answers"},
		{"an expectation on a declared metric", declares("answers"), expects("answers"), hourly,
			metav1.ConditionTrue, ReasonReady, metav1.ConditionTrue, ReasonMetricsDeclared, ""},
		{"a Plugin that declares nothing contradicts no expectation", present, expects("answers"), hourly,
			metav1.ConditionTrue, ReasonReady, metav1.ConditionTrue, ReasonMetricsDeclared, ""},
		{"a missing Plugin cannot vet expectations", nil, expects("answers"), hourly,
			metav1.ConditionFalse, ReasonPluginNotFound, metav1.ConditionTrue, ReasonMetricsDeclared, ""},
		{"an invalid schedule outranks a missing Plugin", nil, func(test *v1alpha1.NodeTest) { invalidSchedule(test); noNode(test) }, none,
			metav1.ConditionFalse, ReasonInvalidSchedule, metav1.ConditionTrue, ReasonMetricsDeclared, ""},
		{"a missing Plugin outranks missing nodes", nil, func(test *v1alpha1.NodeTest) { noNode(test); expects("answers")(test) }, hourly,
			metav1.ConditionFalse, ReasonPluginNotFound, metav1.ConditionTrue, ReasonMetricsDeclared, ""},
		{"every undeclared metric is named", declares("b"), expects("c", "a", "b"), hourly,
			metav1.ConditionTrue, ReasonReady, metav1.ConditionFalse, ReasonUndeclaredMetric, "metrics not declared by Plugin echo: c, a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects := []client.Object{node("w1", nil)}
			if tc.plugin != nil {
				plugin := echoPlugin("ns")
				tc.plugin(plugin)
				objects = append(objects, plugin)
			}
			test := newTest("ns", "t", tc.test)
			test.Generation = 4
			objects = append(objects, test)
			c := newClient(t, objects...)
			r := newNodeTestReconciler(c)

			expectReconcile(t, ctx, r, req("ns", "t"), tc.result, nil)

			got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
			if got.Status.ObservedGeneration != 4 {
				t.Errorf("status.observedGeneration = %d, want 4", got.Status.ObservedGeneration)
			}
			if len(got.Status.Conditions) != 2 {
				t.Fatalf("%d conditions, want Ready and Expectations: %+v", len(got.Status.Conditions), got.Status.Conditions)
			}
			ready := findCondition(t, got.Status.Conditions, ConditionReady)
			if ready.Status != tc.ready || ready.Reason != tc.readyReason || ready.ObservedGeneration != 4 || ready.Message == "" {
				t.Errorf("Ready = %+v, want %s/%s observed at generation 4 with a message", ready, tc.ready, tc.readyReason)
			}
			expect := findCondition(t, got.Status.Conditions, ConditionExpectations)
			if expect.Status != tc.expectations || expect.Reason != tc.expectReason || expect.ObservedGeneration != 4 || expect.Message == "" {
				t.Errorf("Expectations = %+v, want %s/%s observed at generation 4 with a message", expect, tc.expectations, tc.expectReason)
			}
			if tc.expectMessage != "" && !strings.Contains(expect.Message, tc.expectMessage) {
				t.Errorf("the Expectations message %q does not name the metrics: want it to contain %q", expect.Message, tc.expectMessage)
			}
			if tc.result.RequeueAfter == 0 && (got.Status.NextScheduleTime != nil || len(requireRuns(t, c, "ns", 0)) != 0) {
				t.Errorf("next schedule time = %v with an invalid schedule, want none and no run", got.Status.NextScheduleTime)
			}
		})
	}
}

func TestNodeTestConditionsFollowThePlugin(t *testing.T) {
	ctx := context.Background()
	hourly := ctrl.Result{RequeueAfter: time.Hour}
	test := newTest("ns", "t", nil)
	test.Generation = 2
	c := newClient(t, node("w1", nil), test) // the Plugin does not exist yet
	r := newNodeTestReconciler(c)
	key := client.ObjectKey{Namespace: "ns", Name: "t"}

	expectReconcile(t, ctx, r, req("ns", "t"), hourly, nil)
	before := findCondition(t, fetch(t, ctx, c, key, &v1alpha1.NodeTest{}).Status.Conditions, ConditionReady)
	if before.Status != metav1.ConditionFalse || before.Reason != ReasonPluginNotFound {
		t.Fatalf("Ready = %+v while the Plugin is missing, want False/%s", before, ReasonPluginNotFound)
	}

	// The Plugin shows up: the same condition turns True instead of a second
	// one appearing next to it.
	if err := c.Create(ctx, echoPlugin("ns")); err != nil {
		t.Fatalf("creating the Plugin: %v", err)
	}
	got := fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
	got.Generation = 3
	if err := c.Update(ctx, got); err != nil {
		t.Fatalf("bumping the generation: %v", err)
	}
	// The next slot is an hour after the first run, which was recorded to
	// the second: the requeue lands at or just under the cap.
	requireRequeueWithin(t, reconcileOK(t, ctx, r, req("ns", "t")), 55*time.Minute, time.Hour)

	got = fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
	ready := findCondition(t, got.Status.Conditions, ConditionReady)
	if ready.Status != metav1.ConditionTrue || ready.Reason != ReasonReady || ready.ObservedGeneration != 3 {
		t.Errorf("Ready = %+v, want True/%s observed at generation 3", ready, ReasonReady)
	}
	if ready.LastTransitionTime.IsZero() {
		t.Errorf("Ready = %+v, want the moment it turned True", ready)
	}
	requireRuns(t, c, "ns", 1)
}

func TestNodeTestEmitsTransitionEvents(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	failing := v1alpha1.NodeState{Name: "w1", Verdict: v1alpha1.VerdictFail, Failing: true, LastRun: "r1"}
	for _, tc := range []struct {
		name        string
		mute        bool
		before      v1alpha1.NodeState
		older       v1alpha1.CheckRunPhase
		last        v1alpha1.CheckRunPhase
		wantFailing bool
		wantEvent   string
	}{
		{"a node that starts failing", false,
			v1alpha1.NodeState{Name: "w1", Verdict: v1alpha1.VerdictPass}, v1alpha1.CheckRunSucceeded, v1alpha1.CheckRunFailed, true,
			"Warning NodeCheckFailed Node w1 fails: r2 (Failed)"},
		{"a node that passes again recovered", false,
			failing, v1alpha1.CheckRunFailed, v1alpha1.CheckRunSucceeded, false,
			"Normal NodeRecovered Node w1 passes again: r2 (Succeeded)"},
		{"a node that fails again is not reported twice", false,
			failing, v1alpha1.CheckRunFailed, v1alpha1.CheckRunFailed, true, ""},
		{"a run that errors keeps a node failing and is not reported", false,
			failing, v1alpha1.CheckRunFailed, v1alpha1.CheckRunError, true, ""},
		{"events are disabled", true,
			failing, v1alpha1.CheckRunFailed, v1alpha1.CheckRunSucceeded, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
				test.Spec.DeferFirstRun = true
				test.Spec.Actions.DisableEvents = tc.mute
			})
			test.Status.Nodes = []v1alpha1.NodeState{tc.before}
			c := newClient(t, node("w1", nil), echoPlugin("ns"), test,
				finishedRun("ns", "r1", "w1", now.Add(-2*time.Minute), tc.older),
				finishedRun("ns", "r2", "w1", now.Add(-time.Minute), tc.last))
			r := newNodeTestReconciler(c)
			key := req("ns", "t")

			requireRequeueWithin(t, reconcileOK(t, ctx, r, key), 55*time.Minute, time.Hour)
			if tc.wantEvent == "" {
				requireEvents(t, r.Recorder)
			} else {
				requireEvents(t, r.Recorder, tc.wantEvent)
			}

			got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
			if state := got.Status.Nodes[0]; state.Failing != tc.wantFailing || state.LastRun != "r2" {
				t.Errorf("node state = %+v, want failing=%t once r2 is the last run", state, tc.wantFailing)
			}

			// The transition is reported once: looking again finds nothing new.
			reconcileOK(t, ctx, r, key)
			requireEvents(t, r.Recorder)
		})
	}
}

// engineFailed is a CheckRun the engine finished itself: a phase, a reason
// and a message, and no plugin Result, because finish() never writes one.
func engineFailed(name, nodeName string, at time.Time, phase v1alpha1.CheckRunPhase, reason, message string) *v1alpha1.CheckRun {
	return &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
		Spec:       v1alpha1.CheckRunSpec{Test: "t", Node: nodeName},
		Status: v1alpha1.CheckRunStatus{
			Phase:        phase,
			Reason:       reason,
			Message:      message,
			StartedTime:  &metav1.Time{Time: at.Add(-time.Minute)},
			FinishedTime: &metav1.Time{Time: at},
		},
	}
}

func TestNodeStatesHandlesRunsWithoutAResult(t *testing.T) {
	now := time.Now()
	settings := engine.SettingsOf(newTest("ns", "t", nil))

	for _, phase := range []v1alpha1.CheckRunPhase{v1alpha1.CheckRunError, v1alpha1.CheckRunTimedOut} {
		t.Run(string(phase), func(t *testing.T) {
			run := engineFailed("r1", "w1", now, phase, "SomethingBroke", "it broke")

			// Without the guard on Status.Result this dereferenced the nil
			// Result and took the NodeTest controller down for every run the
			// engine finished itself.
			defer func() {
				if p := recover(); p != nil {
					t.Fatalf("nodeStates panicked on a %s run without a Result: %v", phase, p)
				}
			}()
			states := nodeStates([]string{"w1"}, []v1alpha1.CheckRun{*run}, settings)

			if len(states) != 1 {
				t.Fatalf("%d node states, want 1", len(states))
			}
			state := states[0]
			if state.Name != "w1" || state.Verdict != v1alpha1.VerdictError || state.LastRun != "r1" {
				t.Errorf("state = %+v, want w1 with the verdict Error from r1", state)
			}
			// Without a plugin summary, the message of the run says what happened.
			if state.Reason != "SomethingBroke" || state.Summary != "it broke" {
				t.Errorf("reason/summary = %q/%q, want the reason and the message of the run", state.Reason, state.Summary)
			}
			if state.Metrics != nil {
				t.Errorf("metrics = %v, want none: the plugin reported nothing", state.Metrics)
			}
		})
	}

	t.Run("the metrics of the last plugin result survive an error", func(t *testing.T) {
		passed := finishedRun("ns", "r1", "w1", now.Add(-time.Minute), v1alpha1.CheckRunSucceeded)
		passed.Status.Result.Metrics = map[string]float64{"answers": 42}
		errored := engineFailed("r2", "w1", now, v1alpha1.CheckRunError, engine.ReasonPodLost, "the plugin Pod disappeared 3 times")

		// The runs are replayed oldest first, whatever order they come in.
		state := nodeStates([]string{"w1"}, []v1alpha1.CheckRun{*errored, *passed}, settings)[0]
		if state.LastRun != "r2" || state.Verdict != v1alpha1.VerdictError || state.Failing {
			t.Errorf("state = %+v, want the error of r2, which says nothing about the node", state)
		}
		if state.Summary != "the plugin Pod disappeared 3 times" || state.Metrics["answers"] != 42 {
			t.Errorf("summary/metrics = %q/%v, want the message of r2 and the metrics r1 reported", state.Summary, state.Metrics)
		}
	})
}

func TestNodeTestDerivesStatesFromRunsTheEngineFailedItself(t *testing.T) {
	ctx := context.Background()
	now := time.Now().Truncate(time.Second)
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.DeferFirstRun = true })
	c := newClient(t, node("w1", nil), echoPlugin("ns"), test,
		finishedRun("ns", "r1", "w1", now.Add(-3*time.Minute), v1alpha1.CheckRunFailed),
		engineFailed("r2", "w1", now.Add(-2*time.Minute), v1alpha1.CheckRunTimedOut, engine.ReasonDeadlineExceeded, "the plugin Pod did not finish within 1m0s"),
		engineFailed("r3", "w1", now.Add(-time.Minute), v1alpha1.CheckRunError, engine.ReasonPodLost, "the plugin Pod disappeared 3 times"),
	)
	r := newNodeTestReconciler(c)
	key := client.ObjectKey{Namespace: "ns", Name: "t"}

	reconcileOK(t, ctx, r, req("ns", "t"))

	got := fetch(t, ctx, c, key, &v1alpha1.NodeTest{})
	if len(got.Status.Nodes) != 1 {
		t.Fatalf("nodes = %+v, want w1", got.Status.Nodes)
	}
	state := got.Status.Nodes[0]
	// The failed run made the node fail. The timeout and the error that
	// followed say nothing about it: the streak and the verdict are theirs,
	// the failing flag stays.
	if state.Verdict != v1alpha1.VerdictError || !state.Failing || state.ConsecutiveFailures != 1 || state.ConsecutiveSuccesses != 0 {
		t.Errorf("node state = %+v, want failing with the verdict Error", state)
	}
	if state.LastRun != "r3" || state.Reason != engine.ReasonPodLost || state.Summary != "the plugin Pod disappeared 3 times" {
		t.Errorf("last run = %+v, want r3 with its reason and its message", state)
	}
	if summary := got.Status.Summary; summary.Error != 1 || summary.Failing != 1 || summary.Fail != 0 {
		t.Errorf("summary = %+v, want one erroring node that is failing", summary)
	}
	// The failure was announced with the message of the run, and it is exported.
	requireEvents(t, r.Recorder, "Warning NodeCheckFailed Node w1 fails: the plugin Pod disappeared 3 times (PodLost)")
	requireGauge(t, "node_verdict", map[string]string{
		"namespace": "ns", "test": "t", "node": "w1", "verdict": "Error", "failing": "true",
	}, 1)
}

func TestNodeTestThatIsGoneDropsItsMetricSeries(t *testing.T) {
	ctx := context.Background()
	gone := &v1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "gone", Namespace: "gone-ns"},
		Status:     v1alpha1.NodeTestStatus{Nodes: []v1alpha1.NodeState{{Name: "w1", Verdict: v1alpha1.VerdictPass}}},
	}
	engine.SetTestStates(gone, "echo")
	series := map[string]string{"namespace": "gone-ns", "test": "gone"}
	requireGauge(t, "node_verdict", series, 1)

	// The object is gone, so there is nothing left to export.
	r := newNodeTestReconciler(newClient(t))
	expectReconcile(t, ctx, r, req("gone-ns", "gone"), ctrl.Result{}, nil)
	if _, ok := exportedGauge(t, "node_verdict", series); ok {
		t.Error("the node_verdict series of a deleted NodeTest is still exported")
	}

	// A NodeTest that is being deleted is left to its finalizers: nothing is
	// scheduled for it.
	dying := newTest("ns", "dying", nil)
	dying.Finalizers = []string{"example.com/hold"}
	dying.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	c := newClient(t, node("w1", nil), echoPlugin("ns"), dying)
	r = newNodeTestReconciler(c)
	expectReconcile(t, ctx, r, req("ns", "dying"), ctrl.Result{}, nil)
	requireRuns(t, c, "ns", 0)
}

func TestNodeTestReconcilerReturnsApiErrors(t *testing.T) {
	ctx := context.Background()
	// A call that failed concludes nothing: no run was created and no
	// condition was written, in particular not PluginNotFound.
	unchanged := func(t *testing.T, c client.Client) {
		t.Helper()
		requireRuns(t, c, "ns", 0)
		got := fetch(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{})
		if len(got.Status.Conditions) != 0 {
			t.Errorf("conditions = %+v after a failed reconcile, want none", got.Status.Conditions)
		}
	}

	for _, tc := range []struct {
		name string
		kind client.ObjectList
	}{
		{"listing the nodes fails", &corev1.NodeList{}},
		{"listing the runs fails", &v1alpha1.CheckRunList{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The checks read the cluster around the broken call.
			base := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil))
			c := intercepting(base, interceptor.Funcs{
				List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if fmt.Sprintf("%T", list) == fmt.Sprintf("%T", tc.kind) {
						return errAPIDown
					}
					return cl.List(ctx, list, opts...)
				},
			})
			r := newNodeTestReconciler(c)

			expectReconcile(t, ctx, r, req("ns", "t"), ctrl.Result{}, errAPIDown)
			unchanged(t, base)
		})
	}

	t.Run("reading the Plugin fails", func(t *testing.T) {
		base := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil))
		c := intercepting(base, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*v1alpha1.Plugin); ok {
					return errAPIDown
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})
		r := newNodeTestReconciler(c)

		expectReconcile(t, ctx, r, req("ns", "t"), ctrl.Result{}, errAPIDown)
		unchanged(t, base)
	})

	t.Run("a scheme without the NodeTest kind cannot make the runs owned", func(t *testing.T) {
		// Every run carries an owner reference to its NodeTest, which is
		// what removes it with the test. Without the kind in the scheme the
		// reference cannot be built, and then no run is created at all
		// rather than one that would outlive its test.
		unknown := runtime.NewScheme()
		if err := clientgoscheme.AddToScheme(unknown); err != nil {
			t.Fatalf("building a scheme: %v", err)
		}
		c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil))
		r := &NodeTestReconciler{Client: c, Scheme: unknown, Recorder: record.NewFakeRecorder(16)}

		if _, err := r.Reconcile(ctx, req("ns", "t")); err == nil {
			t.Fatal("Reconcile() error = nil, want the owner reference to be refused")
		}
		requireRuns(t, c, "ns", 0)
	})
}

func TestNodeTestTurnsAStatusConflictIntoARequeue(t *testing.T) {
	ctx := context.Background()
	// The daily slot of a test that last ran thirteen hours ago went by
	// twelve hours ago and is due. A wall-clock slot fixes the name of its
	// runs, which is what keeps the retry below harmless.
	now := time.Now()
	at := now.Add(-12 * time.Hour)
	spec := fmt.Sprintf("%d %d * * *", at.Minute(), at.Hour())
	sched, err := engine.ParseSchedule(spec, now)
	if err != nil {
		t.Fatalf("parsing %q: %v", spec, err)
	}
	last := now.Add(-13 * time.Hour).Truncate(time.Second)
	slot := sched.Next(last)
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.Schedule = spec })
	test.Status.LastScheduleTime = &metav1.Time{Time: last}
	base := newClient(t, node("w1", nil), echoPlugin("ns"), test)
	key := client.ObjectKey{Namespace: "ns", Name: "t"}
	r := newNodeTestReconciler(conflictOn(base, "*v1alpha1.NodeTest"))

	// The runs are created and the status write loses the race: the
	// controller asks to be looked at again right away instead of backing
	// off on an error.
	expectReconcile(t, ctx, r, req("ns", "t"), ctrl.Result{RequeueAfter: time.Millisecond}, nil)
	if names := requireRuns(t, base, "ns", 1); names[0] != engine.RunName("t", "w1", slot) {
		t.Errorf("CheckRuns = %v, want the run of the due slot", names)
	}
	got := fetch(t, ctx, base, key, &v1alpha1.NodeTest{})
	if got.Status.LastScheduleTime == nil || !got.Status.LastScheduleTime.Time.Equal(last) {
		t.Errorf("last schedule time = %v after the lost write, want it untouched at %v", got.Status.LastScheduleTime, last)
	}

	// The retry finds the run of the slot in place, adds nothing and records the slot.
	r.Client = base
	expectReconcile(t, ctx, r, req("ns", "t"), ctrl.Result{RequeueAfter: time.Hour}, nil)
	requireRuns(t, base, "ns", 1)
	got = fetch(t, ctx, base, key, &v1alpha1.NodeTest{})
	if got.Status.LastScheduleTime == nil || !got.Status.LastScheduleTime.Time.Equal(slot) {
		t.Errorf("last schedule time = %v after the retry, want the slot %v", got.Status.LastScheduleTime, slot)
	}
}

// ---- NodeTestReconciler: watches and helpers ----

func TestRunToTestMapsARunToItsNodeTest(t *testing.T) {
	run := &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: "ns"},
		Spec:       v1alpha1.CheckRunSpec{Test: "t", Node: "w1"},
	}
	if got := requestKeys(runToTest(context.Background(), run)); !slices.Equal(got, []string{"ns/t"}) {
		t.Errorf("runToTest(%s) = %v, want ns/t", run.Name, got)
	}
	// Anything that is not a CheckRun enqueues nothing.
	for _, other := range []client.Object{&v1alpha1.NodeTest{}, &corev1.Pod{}} {
		if got := runToTest(context.Background(), other); got != nil {
			t.Errorf("runToTest(%T) = %v, want nil", other, got)
		}
	}
}

func TestTestsUsingPluginMapsAPluginToItsNodeTests(t *testing.T) {
	ctx := context.Background()
	c := newClient(t,
		newTest("ns", "a", nil),
		newTest("ns", "b", nil),
		newTest("ns", "c", func(test *v1alpha1.NodeTest) { test.Spec.Plugin = "other" }),
		newTest("other", "d", nil),
	)
	r := &NodeTestReconciler{Client: c}
	plugin := func(namespace, name string) *v1alpha1.Plugin {
		return &v1alpha1.Plugin{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}}
	}

	// Only the tests of the namespace of the plugin that name it are woken:
	// the plugin of another namespace merely shares the name.
	if got := requestKeys(r.testsUsingPlugin(ctx, plugin("ns", "echo"))); !slices.Equal(got, []string{"ns/a", "ns/b"}) {
		t.Errorf("testsUsingPlugin(echo) = %v, want ns/a and ns/b", got)
	}
	if got := requestKeys(r.testsUsingPlugin(ctx, plugin("ns", "other"))); !slices.Equal(got, []string{"ns/c"}) {
		t.Errorf("testsUsingPlugin(other) = %v, want ns/c", got)
	}
	// A plugin that nobody uses wakes nobody.
	if got := requestKeys(r.testsUsingPlugin(ctx, plugin("ns", "lonely"))); len(got) != 0 {
		t.Errorf("testsUsingPlugin(lonely) = %v, want nothing", got)
	}

	// When the list cannot be read nothing is enqueued, rather than some of it.
	failing := &NodeTestReconciler{Client: intercepting(c, interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errAPIDown
		},
	})}
	if got := failing.testsUsingPlugin(ctx, plugin("ns", "echo")); got != nil {
		t.Errorf("testsUsingPlugin() = %v after a failed list, want nil", got)
	}
}

func TestAllTestsMapsEveryNodeToEveryNodeTest(t *testing.T) {
	ctx := context.Background()
	c := newClient(t, newTest("ns", "a", nil), newTest("other", "d", nil))
	r := &NodeTestReconciler{Client: c}

	// Every NodeTest selects nodes, so every node change wakes every test.
	if got := requestKeys(r.allTests(ctx, &corev1.Node{})); !slices.Equal(got, []string{"ns/a", "other/d"}) {
		t.Errorf("allTests() = %v, want ns/a and other/d", got)
	}
	failing := &NodeTestReconciler{Client: intercepting(c, interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errAPIDown
		},
	})}
	if got := failing.allTests(ctx, &corev1.Node{}); got != nil {
		t.Errorf("allTests() = %v after a failed list, want nil", got)
	}
}

func TestNodeUpdatesOnly(t *testing.T) {
	pred := nodeUpdatesOnly()
	old := node("n1", map[string]string{"role": "worker"})
	old.ResourceVersion = "1"
	old.Spec.Taints = []corev1.Taint{{Key: "dedicated", Value: "gpu", Effect: corev1.TaintEffectNoSchedule}}
	updated := func(mutate func(*corev1.Node)) *corev1.Node {
		next := old.DeepCopy()
		next.ResourceVersion = "2"
		mutate(next)
		return next
	}

	for _, tc := range []struct {
		name string
		next *corev1.Node
		want bool
	}{
		{"only the heartbeat moved", updated(func(n *corev1.Node) {
			n.Status.Conditions[0].LastHeartbeatTime = metav1.Now()
		}), false},
		{"only an annotation moved", updated(func(n *corev1.Node) {
			n.Annotations = map[string]string{"kubelet.kubernetes.io/last-apiserver-pong": metav1.Now().Format(time.RFC3339)}
		}), false},
		{"a label was added", updated(func(n *corev1.Node) { n.Labels["team"] = "infra" }), true},
		{"a label was removed", updated(func(n *corev1.Node) { delete(n.Labels, "role") }), true},
		{"a label value changed", updated(func(n *corev1.Node) { n.Labels["role"] = "control-plane" }), true},
		{"a taint was added", updated(func(n *corev1.Node) {
			n.Spec.Taints = append(n.Spec.Taints, corev1.Taint{Key: "node.kubernetes.io/unreachable", Effect: corev1.TaintEffectNoExecute})
		}), true},
		{"a taint was removed", updated(func(n *corev1.Node) { n.Spec.Taints = nil }), true},
		{"a taint value changed", updated(func(n *corev1.Node) { n.Spec.Taints[0].Value = "training" }), true},
		{"a condition changed", updated(func(n *corev1.Node) { n.Status.Conditions[0].Status = corev1.ConditionFalse }), true},
		{"the node was cordoned", updated(func(n *corev1.Node) { n.Spec.Unschedulable = true }), true},
		{"nothing changed", updated(func(*corev1.Node) {}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			update := event.TypedUpdateEvent[client.Object]{ObjectOld: old, ObjectNew: tc.next}
			if got := pred.Update(update); got != tc.want {
				t.Errorf("Update() = %t, want %t", got, tc.want)
			}
		})
	}

	// No labels and empty labels describe the same node.
	empty := node("n1", nil)
	bare := empty.DeepCopy()
	bare.Labels = nil
	if pred.Update(event.TypedUpdateEvent[client.Object]{ObjectOld: empty, ObjectNew: bare}) {
		t.Error("Update() = true for a node that lost its empty label map, want false")
	}

	// Only updates are filtered: creations, deletions and the rest pass.
	if !pred.Create(event.TypedCreateEvent[client.Object]{Object: old}) ||
		!pred.Delete(event.TypedDeleteEvent[client.Object]{Object: old}) ||
		!pred.Generic(event.TypedGenericEvent[client.Object]{Object: old}) {
		t.Error("create, delete and generic events must not be filtered")
	}
	// So do updates of anything that is not a pair of Nodes.
	for _, pair := range [][2]client.Object{
		{&corev1.ConfigMap{}, &corev1.ConfigMap{}},
		{&corev1.ConfigMap{}, old},
		{old, &corev1.ConfigMap{}},
	} {
		update := event.TypedUpdateEvent[client.Object]{ObjectOld: pair[0], ObjectNew: pair[1]}
		if !pred.Update(update) {
			t.Errorf("Update() = false for %T -> %T, want true", pair[0], pair[1])
		}
	}
}

func TestNodeStatesIgnoresRunsThatAreNotFinished(t *testing.T) {
	now := time.Now()
	runs := []v1alpha1.CheckRun{
		*finishedRun("ns", "running", "w1", now, v1alpha1.CheckRunRunning),
		{Status: v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunSucceeded}}, // final, but no finish time
		*finishedRun("ns", "elsewhere", "w9", now, v1alpha1.CheckRunFailed),
		*finishedRun("ns", "done", "w1", now, v1alpha1.CheckRunSucceeded),
	}

	states := nodeStates([]string{"w1", "w2"}, runs, engine.SettingsOf(newTest("ns", "t", nil)))
	if len(states) != 2 || states[0].Name != "w1" || states[1].Name != "w2" {
		t.Fatalf("states = %+v, want w1 and w2 in the order of the targets", states)
	}
	// Only the finished run of the target counts, and a target without one
	// has no verdict at all.
	if states[0].Verdict != v1alpha1.VerdictPass || states[0].LastRun != "done" {
		t.Errorf("w1 = %+v, want the verdict Pass from the run done", states[0])
	}
	if states[1].Verdict != "" || states[1].LastRun != "" {
		t.Errorf("w2 = %+v, want a node that never ran anything", states[1])
	}
}

func TestNodeTestHelpers(t *testing.T) {
	t.Run("clamp keeps a duration within its bounds", func(t *testing.T) {
		for _, tc := range []struct {
			in   time.Duration
			want time.Duration
		}{
			{-time.Second, time.Second}, {time.Second, time.Second}, {5 * time.Second, 5 * time.Second},
			{2 * time.Hour, time.Hour}, {time.Hour, time.Hour},
		} {
			if got := clamp(tc.in, time.Second, time.Hour); got != tc.want {
				t.Errorf("clamp(%s, 1s, 1h) = %s, want %s", tc.in, got, tc.want)
			}
		}
	})

	t.Run("labelValue keeps only what fits a label", func(t *testing.T) {
		for _, tc := range []struct {
			in   string
			want string
		}{
			{"w1.example.com_1", "w1.example.com_1"},
			{strings.Repeat("a", 63), strings.Repeat("a", 63)},
			{strings.Repeat("a", 64), ""},
			{"node/with/slashes", ""},
			{"node:port", ""},
			{"nöd", ""},
			{"", ""},
		} {
			if got := labelValue(tc.in); got != tc.want {
				t.Errorf("labelValue(%q) = %q, want %q", tc.in, got, tc.want)
			}
		}
	})

	t.Run("describe names the reason of a node state", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			state v1alpha1.NodeState
			want  string
		}{
			{"summary and reason", v1alpha1.NodeState{Summary: "2 taints", Reason: engine.ReasonCheckFailed}, "2 taints (CheckFailed)"},
			{"summary only", v1alpha1.NodeState{Summary: "2 taints"}, "2 taints"},
			{"reason only", v1alpha1.NodeState{Reason: engine.ReasonMetricMissing}, "MetricMissing"},
			{"nothing", v1alpha1.NodeState{}, "no verdict"},
		} {
			if got := describe(tc.state); got != tc.want {
				t.Errorf("describe(%+v) = %q, want %q", tc.state, got, tc.want)
			}
		}
	})

	t.Run("summaryOf falls back to the message of the run", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			run  *v1alpha1.CheckRun
			want string
		}{
			{"the plugin summary", &v1alpha1.CheckRun{Status: v1alpha1.CheckRunStatus{Result: &v1alpha1.PluginResult{Summary: "all good"}, Message: "ignored"}}, "all good"},
			{"the message when the plugin wrote no summary", &v1alpha1.CheckRun{Status: v1alpha1.CheckRunStatus{Result: &v1alpha1.PluginResult{}, Message: "the plugin exited with code 3"}}, "the plugin exited with code 3"},
			{"the message when there is no result", &v1alpha1.CheckRun{Status: v1alpha1.CheckRunStatus{Message: "the plugin Pod disappeared 3 times"}}, "the plugin Pod disappeared 3 times"},
			{"nothing", &v1alpha1.CheckRun{}, ""},
		} {
			if got := summaryOf(tc.run); got != tc.want {
				t.Errorf("%s: summaryOf() = %q, want %q", tc.name, got, tc.want)
			}
		}
	})

	t.Run("countActive counts the runs that hold capacity", func(t *testing.T) {
		runs := []v1alpha1.CheckRun{
			{},
			{Status: v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunPending}},
			{Status: v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunRunning}},
			{Status: v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunSucceeded}},
			{Status: v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunFailed}},
			{Status: v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunError}},
			{Status: v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunTimedOut}},
		}
		// A run without a status waits in the queue like a Pending one.
		if got := countActive(runs); got != 3 {
			t.Errorf("countActive() = %d, want 3", got)
		}
		// A run that is being deleted frees its slot at once.
		now := metav1.Now()
		runs[1].DeletionTimestamp = &now
		if got := countActive(runs); got != 2 {
			t.Errorf("countActive() = %d once a queued run is being deleted, want 2", got)
		}
	})

	t.Run("indexStates keeps one state per node", func(t *testing.T) {
		index := indexStates([]v1alpha1.NodeState{{Name: "w2", Failing: true}, {Name: "w1"}, {Name: "w2"}})
		if len(index) != 2 || index["w1"].Name != "w1" || index["w2"].Failing {
			t.Errorf("indexStates() = %+v, want w1 and the last state of w2", index)
		}
	})

	t.Run("scheduleBase is the last slot, or else the creation", func(t *testing.T) {
		created := time.Now().Add(-time.Hour).Truncate(time.Second)
		test := &v1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: created}}}
		if got := scheduleBase(test, &v1alpha1.NodeTestStatus{}); !got.Equal(created) {
			t.Errorf("scheduleBase() = %v for a test that never ran, want its creation %v", got, created)
		}
		last := created.Add(30 * time.Minute)
		status := &v1alpha1.NodeTestStatus{LastScheduleTime: &metav1.Time{Time: last}}
		if got := scheduleBase(test, status); !got.Equal(last) {
			t.Errorf("scheduleBase() = %v, want the last slot %v", got, last)
		}
	})
}

// ---- CheckRunReconciler: dispatch ----

func TestCheckRunDispatchesTheHighestPriorityRunFirst(t *testing.T) {
	ctx := context.Background()
	// The low priority run is the older one: without priorities it would be
	// first in the queue.
	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	low := queued("ns", "low", "low", "w1", base)
	high := queued("ns", "high", "high", "w2", base.Add(time.Minute))
	c := newClient(t, node("w1", nil), node("w2", nil), echoPlugin("ns"),
		newTest("ns", "low", func(test *v1alpha1.NodeTest) { test.Spec.Priority = enginePtr(int32(1)) }),
		newTest("ns", "high", func(test *v1alpha1.NodeTest) { test.Spec.Priority = enginePtr(int32(10)) }),
		low, high)
	// A single slot: whichever run takes it keeps the other one waiting.
	r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.MaxConcurrentRuns = 1 })
	lowKey, highKey := client.ObjectKeyFromObject(low), client.ObjectKeyFromObject(high)
	ticked := ctrl.Result{RequeueAfter: watchInterval}

	// Reconciling the low priority run dispatches the other one instead.
	expectReconcile(t, ctx, r, req("ns", "low"), ticked, nil)
	admitted := requirePhase(t, ctx, c, highKey, v1alpha1.CheckRunRunning, "")
	if admitted.Status.Priority == nil || *admitted.Status.Priority != 10 {
		t.Errorf("status.priority = %v, want 10", admitted.Status.Priority)
	}
	if admitted.Status.StartedTime == nil || admitted.Status.QueueDuration == nil || admitted.Status.Plugin != "echo" || admitted.Status.Image != "busybox:1.36" {
		t.Errorf("status = %+v, want the start, the queue time, the Plugin and its image recorded", admitted.Status)
	}
	waiting := requirePhase(t, ctx, c, lowKey, v1alpha1.CheckRunPending, "")
	if waiting.Status.StartedTime != nil || waiting.Status.Priority != nil {
		t.Errorf("status = %+v, want a run the dispatcher did not touch", waiting.Status)
	}
	// The admitted run gets its Pod on its own reconcile.
	requirePods(t, ctx, c, "ns", 0)

	// The low priority run looks again while the slot is taken.
	expectReconcile(t, ctx, r, req("ns", "low"), ticked, nil)
	requirePhase(t, ctx, c, lowKey, v1alpha1.CheckRunPending, "")

	expectReconcile(t, ctx, r, req("ns", "high"), ticked, nil)
	pod := requirePods(t, ctx, c, "ns", 1)[0]
	if pod.Spec.NodeName != "w2" {
		t.Errorf("the Pod runs on %q, want w2, the node of the high priority run", pod.Spec.NodeName)
	}

	// The high priority run finishes: the slot it frees goes to the queued
	// run at once, without waiting for the next tick of that run.
	done(&pod, corev1.PodSucceeded, 0)
	// The phase of a Pod lives in its status subresource.
	if err := c.Status().Update(ctx, &pod); err != nil {
		t.Fatalf("finishing the Pod: %v", err)
	}
	expectReconcile(t, ctx, r, req("ns", "high"), ticked, nil)
	requirePhase(t, ctx, c, highKey, v1alpha1.CheckRunSucceeded, "")
	late := requirePhase(t, ctx, c, lowKey, v1alpha1.CheckRunRunning, "")
	if late.Status.Priority == nil || *late.Status.Priority != 1 {
		t.Errorf("status.priority = %v, want 1", late.Status.Priority)
	}
	// The finished Pod is gone and the newly admitted run has no Pod yet.
	requirePods(t, ctx, c, "ns", 0)

	expectReconcile(t, ctx, r, req("ns", "low"), ticked, nil)
	if pod := requirePods(t, ctx, c, "ns", 1)[0]; pod.Spec.NodeName != "w1" {
		t.Errorf("the Pod runs on %q, want w1, the node of the low priority run", pod.Spec.NodeName)
	}
}

func TestCheckRunPerTestLimitIsIndependentOfTheGlobalBudget(t *testing.T) {
	ctx := context.Background()
	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	c := newClient(t, node("w1", nil), node("w2", nil), node("w3", nil), node("w4", nil), echoPlugin("ns"),
		newTest("ns", "capped", func(test *v1alpha1.NodeTest) { test.Spec.MaxConcurrentRuns = enginePtr(int32(1)) }),
		newTest("ns", "open", nil),
		queued("ns", "c1", "capped", "w1", base),
		queued("ns", "c2", "capped", "w2", base),
		queued("ns", "o1", "open", "w3", base),
		queued("ns", "o2", "open", "w4", base),
	)
	// Four slots in all and no limit per node: the global budget is never
	// what holds a run back here.
	r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) {
		r.MaxConcurrentRuns = 4
		r.MaxConcurrentPerNode = 0
	})
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	phase := func(name string, want v1alpha1.CheckRunPhase) {
		t.Helper()
		requirePhase(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: name}, want, "")
	}

	// The first reconcile dispatches for everyone: c1 takes the only slot of
	// its test, c2 stays queued, and the unlimited test gets both its runs in.
	expectReconcile(t, ctx, r, req("ns", "c1"), ticked, nil)
	phase("c1", v1alpha1.CheckRunRunning)
	phase("c2", v1alpha1.CheckRunPending)
	phase("o1", v1alpha1.CheckRunRunning)
	phase("o2", v1alpha1.CheckRunRunning)

	// Three of the four slots are used. c2 is held back by its own test, not
	// by the budget: looking again changes nothing.
	expectReconcile(t, ctx, r, req("ns", "c2"), ticked, nil)
	phase("c2", v1alpha1.CheckRunPending)

	for _, name := range []string{"o1", "o2"} {
		expectReconcile(t, ctx, r, req("ns", name), ticked, nil)
	}
	requirePods(t, ctx, c, "ns", 3)
}

// ---- CheckRunReconciler: runs that cannot run ----

func TestCheckRunFailsWithoutItsPlugin(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	const active = `Plugin "echo" was deleted while the run was active`

	t.Run("queued runs never start", func(t *testing.T) {
		test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.Plugin = "gone" })
		c := newClient(t, node("w1", nil), node("w2", nil), test,
			queued("ns", "r1", "t", "w1", time.Now()),
			queued("ns", "r2", "t", "w2", time.Now()))
		r := newRunReconciler(c, passLine, nil)

		// The reconciled run is not admitted, hence the plain tick, and
		// both runs fail without waiting for capacity.
		expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
		for _, name := range []string{"r1", "r2"} {
			run := requirePhase(t, ctx, c, client.ObjectKey{Namespace: "ns", Name: name}, v1alpha1.CheckRunError, engine.ReasonPluginNotFound)
			if !strings.Contains(run.Status.Message, `Plugin "gone" of NodeTest "t" does not exist`) {
				t.Errorf("message = %q, want it to name the Plugin and the NodeTest", run.Status.Message)
			}
			if run.Status.StartedTime != nil || run.Status.FinishedTime == nil {
				t.Errorf("status = %+v, want a run that never started and is finished", run.Status)
			}
		}
		requireEvents(t, r.Recorder, "Warning PluginNotFound", "Warning PluginNotFound")
		requirePods(t, ctx, c, "ns", 0)
	})

	t.Run("a running run is failed", func(t *testing.T) {
		run := started("ns", "r1", "t", "w1", 10*time.Second, 1)
		c := newClient(t, node("w1", nil), newTest("ns", "t", nil), run)
		r := newRunReconciler(c, passLine, nil)

		expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
		got := requirePhase(t, ctx, c, client.ObjectKeyFromObject(run), v1alpha1.CheckRunError, engine.ReasonPluginNotFound)
		if got.Status.Message != active {
			t.Errorf("message = %q, want %q", got.Status.Message, active)
		}
		if got.Status.Duration == nil {
			t.Errorf("status = %+v, want the time the run was active recorded", got.Status)
		}
		requireEvents(t, r.Recorder, "Warning PluginNotFound "+active)
	})
}

func TestCheckRunRejectsParamsThatAreNotAnObject(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	for _, tc := range []struct {
		name   string
		params string
		valid  bool
	}{
		{"an object", `{"disk":"/dev/sda1"}`, true},
		{"an array", `[1,2,3]`, false},
		{"a string", `"check the disk"`, false},
		{"a number", `42`, false},
		{"a boolean", `true`, false},
		{"a number no float64 can hold", `{"n":1e999}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
				test.Spec.Params = &runtime.RawExtension{Raw: []byte(tc.params)}
			})
			run := queued("ns", "r1", "t", "w1", time.Now())
			c := newClient(t, node("w1", nil), echoPlugin("ns"), test, run)
			r := newRunReconciler(c, passLine, nil)
			key := client.ObjectKeyFromObject(run)

			expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
			if !tc.valid {
				// A plugin can only ever receive an object, so the run
				// fails before it gets a Pod.
				got := requirePhase(t, ctx, c, key, v1alpha1.CheckRunError, engine.ReasonInvalidParams)
				if !strings.Contains(got.Status.Message, "params must be a JSON object") {
					t.Errorf("message = %q, want it to say that params must be a JSON object", got.Status.Message)
				}
				requireEvents(t, r.Recorder, "Warning InvalidParams")
				requirePods(t, ctx, c, "ns", 0)
				return
			}
			requirePhase(t, ctx, c, key, v1alpha1.CheckRunRunning, "")
			requireEvents(t, r.Recorder)
			// The params reach the plugin inside its input.
			pod := requirePods(t, ctx, c, "ns", 1)[0]
			for _, env := range pod.Spec.Containers[0].Env {
				if env.Name == sdk.EnvInput && strings.Contains(env.Value, `"disk":"/dev/sda1"`) {
					return
				}
			}
			t.Errorf("the plugin input has no trace of the params: %+v", pod.Spec.Containers[0].Env)
		})
	}
}

func TestCheckRunFailsOnAFatalWaitingReason(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	for _, reason := range []string{"ImagePullBackOff", "ErrImageNeverPull", "InvalidImageName", "CreateContainerConfigError", "CreateContainerError"} {
		for _, keep := range []bool{false, true} {
			name, wantPods := reason, 0
			if keep {
				name, wantPods = reason+" with KeepFailedPods", 1
			}
			t.Run(name, func(t *testing.T) {
				run := started("ns", "r1", "t", "w1", time.Second, 1)
				c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run,
					pluginPod(run, waiting(reason, "the plugin cannot start")))
				r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.KeepFailedPods = keep })

				// A reason that never resolves by itself ends the run at
				// once; the start timeout does not have to pass.
				expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
				got := requirePhase(t, ctx, c, client.ObjectKeyFromObject(run), v1alpha1.CheckRunError, reason)
				if got.Status.Message != "container plugin: "+reason+": the plugin cannot start" {
					t.Errorf("message = %q, want the waiting reason of the container", got.Status.Message)
				}
				requireEvents(t, r.Recorder, "Warning "+reason+" container plugin: "+reason+": the plugin cannot start")
				// The Pod goes, or stays for debugging when asked to.
				requirePods(t, ctx, c, "ns", wantPods)
			})
		}
	}
}

func TestCheckRunExecutorDecides(t *testing.T) {
	ctx := context.Background()
	startTimeout := 5 * time.Second
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	active, failed, timedOut := v1alpha1.CheckRunRunning, v1alpha1.CheckRunError, v1alpha1.CheckRunTimedOut
	pending := func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodPending }
	up := func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodRunning }
	sidecar := func(pod *corev1.Pod) {
		pod.Status.Phase = corev1.PodPending
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "sidecar", State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: "PodInitializing"},
		}}}
	}
	deleting := func(pod *corev1.Pod) {
		pod.Finalizers = []string{"example.com/hold"}
		pod.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	}

	for _, tc := range []struct {
		name        string
		attempts    int32
		startedAgo  time.Duration
		pod         func(*corev1.Pod) // nil: there is no Pod
		wantPhase   v1alpha1.CheckRunPhase
		wantReason  string
		wantMessage []string // each contained in the message
		wantPods    int
	}{
		{"a Pod that never starts is stuck", 1, 30 * time.Second, waiting("ContainerCreating", ""), failed, engine.ReasonPodStuck,
			[]string{"did not start within 5s", "ContainerCreating"}, 0},
		{"a stuck Pod without container statuses reports its phase", 1, 30 * time.Second, pending, failed, engine.ReasonPodStuck,
			[]string{"Pod phase Pending"}, 0},
		{"a sidecar that waits is not the plugin", 1, 30 * time.Second, sidecar, failed, engine.ReasonPodStuck,
			[]string{"Pod phase Pending"}, 0},
		{"a pending Pod within the start timeout is left alone", 1, time.Second, pending, active, "", nil, 1},
		{"a running Pod within the timeout is left alone", 1, 10 * time.Second, up, active, "", nil, 1},
		{"a Pod that outlives the timeout", 1, 2 * time.Minute, up, timedOut, engine.ReasonDeadlineExceeded,
			[]string{"did not finish within 1m0s"}, 0},
		{"a stuck Pod that also outlived the timeout is a timeout", 1, 2 * time.Minute, pending, timedOut, engine.ReasonDeadlineExceeded,
			[]string{"did not finish within 1m0s"}, 0},
		{"a fatal waiting reason outranks the timeout", 1, 2 * time.Minute, waiting("ImagePullBackOff", ""), failed, "ImagePullBackOff", nil, 0},
		{"a Pod that is being deleted is not replaced yet", 1, 10 * time.Second, deleting, active, "", nil, 1},
		{"the Pod is gone after the last attempt", 3, 10 * time.Second, nil, failed, engine.ReasonPodLost,
			[]string{"disappeared 3 times"}, 0},
		{"the Pod is gone and the deadline passed", 1, 2 * time.Minute, nil, timedOut, engine.ReasonDeadlineExceeded,
			[]string{"is gone and 1m0s passed"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := started("ns", "r1", "t", "w1", tc.startedAgo, tc.attempts)
			objects := []client.Object{node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run}
			if tc.pod != nil {
				objects = append(objects, pluginPod(run, tc.pod))
			}
			c := newClient(t, objects...)
			r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.PodStartTimeout = startTimeout })
			key := client.ObjectKeyFromObject(run)

			expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)

			got := requirePhase(t, ctx, c, key, tc.wantPhase, tc.wantReason)
			for _, want := range tc.wantMessage {
				if !strings.Contains(got.Status.Message, want) {
					t.Errorf("message %q does not say %q", got.Status.Message, want)
				}
			}
			requirePods(t, ctx, c, "ns", tc.wantPods)
			// This look did not create a Pod.
			if got.Status.Attempts != tc.attempts {
				t.Errorf("status.attempts = %d, want %d", got.Status.Attempts, tc.attempts)
			}
			if tc.wantPhase.Final() {
				if got.Status.FinishedTime == nil || got.Status.Duration == nil {
					t.Errorf("status = %+v, want the finish time and the duration recorded", got.Status)
				}
			} else if got.Status.FinishedTime != nil {
				t.Errorf("status = %+v, want a run that is still active", got.Status)
			}
		})
	}
}

func TestCheckRunRecreatesALostPodUntilTheAttemptsRunOut(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	run := started("ns", "r1", "t", "w1", 10*time.Second, 1)
	c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run)
	r := newRunReconciler(c, passLine, nil)
	runKey := client.ObjectKeyFromObject(run)
	podKey := client.ObjectKey{Namespace: "ns", Name: engine.PodName(run.UID, "ns", "r1")}

	// The Pod is gone: a new one takes its place and the attempt is counted.
	expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
	if got := requirePhase(t, ctx, c, runKey, v1alpha1.CheckRunRunning, ""); got.Status.Attempts != 2 {
		t.Errorf("status.attempts = %d, want 2", got.Status.Attempts)
	}
	pod := fetch(t, ctx, c, podKey, &corev1.Pod{})
	owners := pod.OwnerReferences
	if pod.Spec.NodeName != "w1" || len(owners) != 1 || owners[0].Kind != "CheckRun" || owners[0].Controller == nil || !*owners[0].Controller {
		t.Errorf("the new Pod runs on %q with the owners %+v, want it on w1 and controlled by the run", pod.Spec.NodeName, owners)
	}

	// It disappears a second time: the third Pod is created.
	if err := c.Delete(ctx, pod); err != nil {
		t.Fatalf("deleting the Pod: %v", err)
	}
	expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
	if got := requirePhase(t, ctx, c, runKey, v1alpha1.CheckRunRunning, ""); got.Status.Attempts != 3 {
		t.Errorf("status.attempts = %d, want 3", got.Status.Attempts)
	}
	requirePods(t, ctx, c, "ns", 1)

	// The third loss is the last one: no Pod is created and the run fails
	// with what happened.
	pod = fetch(t, ctx, c, podKey, &corev1.Pod{})
	if err := c.Delete(ctx, pod); err != nil {
		t.Fatalf("deleting the Pod: %v", err)
	}
	expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
	got := requirePhase(t, ctx, c, runKey, v1alpha1.CheckRunError, engine.ReasonPodLost)
	if got.Status.Message != "the plugin Pod disappeared 3 times" || got.Status.Attempts != 3 {
		t.Errorf("status = %+v, want three attempts and their outcome", got.Status)
	}
	requirePods(t, ctx, c, "ns", 0)
	requireEvents(t, r.Recorder, "Warning PodLost the plugin Pod disappeared 3 times")

	// A finished run is left alone, which needs no further looking.
	expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, nil)
	requirePhase(t, ctx, c, runKey, v1alpha1.CheckRunError, engine.ReasonPodLost)
	requirePods(t, ctx, c, "ns", 0)
}

func TestCheckRunRetriesTheLogsUntilTheGracePeriodEnds(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	boom := errors.New("the kubelet is not answering")
	succeeded := func(pod *corev1.Pod) { done(pod, corev1.PodSucceeded, 0) }
	// content is what the stream delivers before it fails; empty means that
	// the kubelet does not even open it.
	for _, tc := range []struct {
		name        string
		startedAgo  time.Duration
		content     string
		over        bool // the grace period is over, so the run fails
		keep        bool // failed Pods are kept for debugging
		wantMessage string
	}{
		{"the kubelet does not answer yet", 10 * time.Second, "", false, false, ""},
		{"the stream breaks midway", 10 * time.Second, "partial output", false, false, ""},
		{"after the grace period the run fails with the read error", 2 * time.Minute, "", true, false, boom.Error()},
		{"after the grace period a broken stream fails the run too", 2 * time.Minute, "partial output", true, false, "reading Pod logs: " + boom.Error()},
		{"after the grace period a kept Pod stays", 2 * time.Minute, "", true, true, boom.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := started("ns", "r1", "t", "w1", tc.startedAgo, 1)
			c, writes := countWritesOf(newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run, pluginPod(run, succeeded)), "r1")
			r := newRunReconciler(c, "", func(r *CheckRunReconciler) { r.KeepFailedPods = tc.keep })
			if tc.content == "" {
				r.LogReader = func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
					return nil, boom
				}
			} else {
				r.LogReader = logsThat(tc.content, boom)
			}
			key := client.ObjectKeyFromObject(run)

			if tc.over {
				expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
				got := requirePhase(t, ctx, c, key, v1alpha1.CheckRunError, engine.ReasonLogsUnavailable)
				if got.Status.Message != tc.wantMessage {
					t.Errorf("message = %q, want %q", got.Status.Message, tc.wantMessage)
				}
				requireEvents(t, r.Recorder, "Warning LogsUnavailable "+tc.wantMessage)
				// The Pod of the finished run goes on the next look, the net
				// under the immediate cleanup; a kept Pod stays.
				expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, nil)
				wantPods := 0
				if tc.keep {
					wantPods = 1
				}
				requirePods(t, ctx, c, "ns", wantPods)
			} else {
				// A failed read inside the grace is a poll, not a reconcile
				// error: the run is looked at again on the watch tick and
				// stays open, Pod and all, without a status write and
				// without a trip through the backoff of the queue.
				expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
				requirePhase(t, ctx, c, key, v1alpha1.CheckRunRunning, "")
				if writes.status != 0 {
					t.Errorf("%d status writes for a polled read, want 0", writes.status)
				}
				requireEvents(t, r.Recorder)
				requirePods(t, ctx, c, "ns", 1)
			}
		})
	}

	t.Run("the reader gets the plugin container and the size limit", func(t *testing.T) {
		run := started("ns", "r1", "t", "w1", 10*time.Second, 1)
		pod := pluginPod(run, succeeded)
		c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run, pod)
		r := newRunReconciler(c, "", nil)
		var got *corev1.PodLogOptions
		var gotNamespace, gotName string
		r.LogReader = func(_ context.Context, namespace, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			gotNamespace, gotName, got = namespace, name, opts
			return io.NopCloser(strings.NewReader(passLine)), nil
		}

		expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
		if gotNamespace != pod.Namespace || gotName != pod.Name {
			t.Errorf("the logs of %s/%s were read, want %s/%s", gotNamespace, gotName, pod.Namespace, pod.Name)
		}
		if got == nil || got.Container != engine.ContainerName || got.LimitBytes == nil || *got.LimitBytes != maxLogBytes {
			t.Errorf("log options = %+v, want the plugin container and at most %d bytes", got, maxLogBytes)
		}
		requirePhase(t, ctx, c, client.ObjectKeyFromObject(run), v1alpha1.CheckRunSucceeded, "")
	})
}

func TestCheckRunKeepFailedPods(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	for _, tc := range []struct {
		name       string
		exitCode   int32
		phase      corev1.PodPhase
		output     string
		keep       bool
		wantPhase  v1alpha1.CheckRunPhase
		wantReason string
		wantPods   int
	}{
		{"a crashed plugin", 3, corev1.PodFailed, "boom\n", false, v1alpha1.CheckRunError, engine.ReasonPluginExited, 0},
		{"a crashed plugin that is kept", 3, corev1.PodFailed, "boom\n", true, v1alpha1.CheckRunError, engine.ReasonPluginExited, 1},
		{"a passed plugin is never kept", 0, corev1.PodSucceeded, passLine, true, v1alpha1.CheckRunSucceeded, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := started("ns", "r1", "t", "w1", 10*time.Second, 1)
			pod := pluginPod(run, func(pod *corev1.Pod) { done(pod, tc.phase, tc.exitCode) })
			c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run, pod)
			r := newRunReconciler(c, tc.output, func(r *CheckRunReconciler) { r.KeepFailedPods = tc.keep })
			key := client.ObjectKeyFromObject(run)

			expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
			got := requirePhase(t, ctx, c, key, tc.wantPhase, tc.wantReason)
			if got.Status.ExitCode == nil || *got.Status.ExitCode != tc.exitCode {
				t.Errorf("status.exitCode = %v, want %d", got.Status.ExitCode, tc.exitCode)
			}
			if tc.wantPods == 1 {
				kept := requirePods(t, ctx, c, "ns", 1)[0]
				if kept.Status.Phase != tc.phase {
					t.Errorf("the kept Pod is in the phase %q, want it left as it was: %q", kept.Status.Phase, tc.phase)
				}
				// It stays: later looks leave a finished run alone.
				expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, nil)
				requirePods(t, ctx, c, "ns", 1)
				return
			}
			requirePods(t, ctx, c, "ns", tc.wantPods)
		})
	}
}

func TestCheckRunLeavesARunThatIsBeingDeletedAlone(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	dying := queued("ns", "dying", "t", "w1", now)
	dying.Finalizers = []string{"example.com/hold"}
	dying.DeletionTimestamp = &metav1.Time{Time: now}
	other := queued("ns", "other", "t", "w2", now)
	c := newClient(t, node("w1", nil), node("w2", nil), echoPlugin("ns"), newTest("ns", "t", nil), dying, other)
	r := newRunReconciler(c, passLine, nil)
	dyingKey := client.ObjectKey{Namespace: "ns", Name: "dying"}

	// Reconciling another run walks the whole queue and must not dispatch
	// the run that is going away.
	expectReconcile(t, ctx, r, req("ns", "other"), ctrl.Result{RequeueAfter: watchInterval}, nil)
	requirePhase(t, ctx, c, dyingKey, v1alpha1.CheckRunPending, "")
	requirePods(t, ctx, c, "ns", 1)

	expectReconcile(t, ctx, r, req("ns", "dying"), ctrl.Result{}, nil)
	requirePhase(t, ctx, c, dyingKey, v1alpha1.CheckRunPending, "")
	requirePods(t, ctx, c, "ns", 1)
}

// ---- CheckRunReconciler: failures of the API ----

func TestCheckRunDoesNotReplaceThePodOnATransientError(t *testing.T) {
	ctx := context.Background()
	run := started("ns", "r1", "t", "w1", 10*time.Second, 1)
	key := client.ObjectKeyFromObject(run)

	t.Run("reading the Pod fails", func(t *testing.T) {
		c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run,
			pluginPod(run, func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodPending }))
		r := newRunReconciler(c, passLine, nil)
		r.Client = intercepting(c, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Pod); ok {
					return errAPIDown
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})

		// A Pod that cannot be read is not a Pod that is gone: a second one
		// would double the load on the node.
		expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, errAPIDown)
		requirePods(t, ctx, c, "ns", 1)
		if got := requirePhase(t, ctx, c, key, v1alpha1.CheckRunRunning, ""); got.Status.Attempts != 1 {
			t.Errorf("status.attempts = %d, want 1", got.Status.Attempts)
		}
	})

	t.Run("another reconciler created the Pod first", func(t *testing.T) {
		c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run)
		r := newRunReconciler(c, passLine, nil)
		r.Client = intercepting(c, interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				pod, ok := obj.(*corev1.Pod)
				if !ok {
					return cl.Create(ctx, obj, opts...)
				}
				// The other replica got there first with the very same Pod.
				if err := cl.Create(ctx, pod.DeepCopy(), opts...); err != nil {
					return err
				}
				return apierrors.NewAlreadyExists(schema.GroupResource{Resource: "pods"}, pod.Name)
			},
		})

		expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{RequeueAfter: watchInterval}, nil)
		requirePods(t, ctx, c, "ns", 1)
		if got := requirePhase(t, ctx, c, key, v1alpha1.CheckRunRunning, ""); got.Status.Attempts != 2 {
			t.Errorf("status.attempts = %d, want 2: the Pod of this attempt exists", got.Status.Attempts)
		}
	})

	t.Run("creating the Pod fails", func(t *testing.T) {
		c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run)
		r := newRunReconciler(c, passLine, nil)
		r.Client = intercepting(c, interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.Pod); ok {
					return errAPIDown
				}
				return cl.Create(ctx, obj, opts...)
			},
		})

		expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, errAPIDown)
		requirePods(t, ctx, c, "ns", 0)
		if got := requirePhase(t, ctx, c, key, v1alpha1.CheckRunRunning, ""); got.Status.Attempts != 1 {
			t.Errorf("status.attempts = %d, want 1: no Pod exists for an attempt that was not made", got.Status.Attempts)
		}
	})
}

// The informer cache lags behind the status writes. A run that was just
// admitted may still be listed as Pending, and until the cache has caught up
// it has to keep counting against the limits, or parallel reconciles admit
// more runs than the limits allow.
func TestCheckRunDispatchCountsARunTheCacheHasNotCaughtUpWith(t *testing.T) {
	ctx := context.Background()
	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	a := queued("ns", "a", "t", "w1", base)
	b := queued("ns", "b", "t", "w2", base.Add(time.Minute))
	underlying := newClient(t, node("w1", nil), node("w2", nil), echoPlugin("ns"), newTest("ns", "t", nil), a, b)
	// While lagging is set, both lists answer as they did before a was
	// admitted: a is queued and nothing is running.
	lagging := false
	c := intercepting(underlying, interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := cl.List(ctx, list, opts...); err != nil {
				return err
			}
			runs, ok := list.(*v1alpha1.CheckRunList)
			if !ok || !lagging {
				return nil
			}
			var options client.ListOptions
			options.ApplyOptions(opts)
			switch {
			case options.FieldSelector != nil && options.FieldSelector.Matches(fields.Set{CheckRunPhaseIndex: string(v1alpha1.CheckRunPending)}):
				runs.Items = append(runs.Items, *a.DeepCopy())
			case options.FieldSelector != nil && options.FieldSelector.Matches(fields.Set{CheckRunPhaseIndex: string(v1alpha1.CheckRunRunning)}):
				kept := runs.Items[:0]
				for _, run := range runs.Items {
					if run.Name != "a" {
						kept = append(kept, run)
					}
				}
				runs.Items = kept
			}
			return nil
		},
	})
	r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.MaxConcurrentRuns = 1 })
	aKey, bKey := client.ObjectKeyFromObject(a), client.ObjectKeyFromObject(b)
	ticked := ctrl.Result{RequeueAfter: watchInterval}

	// a takes the only slot.
	expectReconcile(t, ctx, r, req("ns", "a"), ticked, nil)
	requirePhase(t, ctx, underlying, aKey, v1alpha1.CheckRunRunning, "")

	// b looks while the cache still shows a as queued: a keeps its slot.
	lagging = true
	expectReconcile(t, ctx, r, req("ns", "b"), ticked, nil)
	requirePhase(t, ctx, underlying, bKey, v1alpha1.CheckRunPending, "")

	// The cache caught up: nothing changes, a is merely seen as Running now.
	lagging = false
	expectReconcile(t, ctx, r, req("ns", "b"), ticked, nil)
	requirePhase(t, ctx, underlying, bKey, v1alpha1.CheckRunPending, "")
	requirePods(t, ctx, underlying, "ns", 1)
}

// A Pod the API server will never accept, because a policy forbids it or the
// request is malformed, is not worth retrying: the run fails at once with
// what the API server said.
func TestCheckRunFailsWhenTheApiServerRejectsThePod(t *testing.T) {
	ctx := context.Background()
	for _, rejected := range []error{
		apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "nhe-uid-r1", errors.New("violates the PodSecurity standard")),
		apierrors.NewInvalid(schema.GroupKind{Kind: "Pod"}, "nhe-uid-r1", field.ErrorList{field.Forbidden(field.NewPath("spec", "nodeName"), "not allowed")}),
		apierrors.NewBadRequest("the request is malformed"),
	} {
		t.Run(string(apierrors.ReasonForError(rejected)), func(t *testing.T) {
			run := started("ns", "r1", "t", "w1", 10*time.Second, 1)
			c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run)
			r := newRunReconciler(c, passLine, nil)
			r.Client = intercepting(c, interceptor.Funcs{
				Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
					return rejected
				},
			})
			key := client.ObjectKeyFromObject(run)

			expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{RequeueAfter: watchInterval}, nil)
			got := requirePhase(t, ctx, c, key, v1alpha1.CheckRunError, engine.ReasonPodRejected)
			if !strings.HasPrefix(got.Status.Message, "the API server rejected the plugin Pod: ") || !strings.Contains(got.Status.Message, rejected.Error()) {
				t.Errorf("message = %q, want the API server quoted", got.Status.Message)
			}
			requireEvents(t, r.Recorder, "Warning PodRejected the API server rejected the plugin Pod: ")
			requirePods(t, ctx, c, "ns", 0)
			if got.Status.Attempts != 1 {
				t.Errorf("status.attempts = %d, want 1: the Pod was never created", got.Status.Attempts)
			}
		})
	}
}

func TestCheckRunDispatchReturnsApiErrors(t *testing.T) {
	ctx := context.Background()
	failsOn := func(kind any) interceptor.Funcs {
		return interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if fmt.Sprintf("%T", obj) == fmt.Sprintf("%T", kind) {
					return errAPIDown
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		}
	}
	for _, tc := range []struct {
		name  string
		funcs interceptor.Funcs
	}{
		{"listing the runs fails", interceptor.Funcs{
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				return errAPIDown
			},
		}},
		{"reading the NodeTest of a queued run fails", failsOn(&v1alpha1.NodeTest{})},
		{"reading the Plugin of a queued run fails", failsOn(&v1alpha1.Plugin{})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := newClient(t, node("w1", nil), node("w2", nil), echoPlugin("ns"), newTest("ns", "t", nil),
				queued("ns", "r1", "t", "w1", time.Now()),
				queued("ns", "r2", "t", "w2", time.Now()))
			r := newRunReconciler(intercepting(base, tc.funcs), passLine, nil)

			// The dispatch is abandoned as a whole: nothing is half admitted.
			expectReconcile(t, ctx, r, req("ns", "r1"), ctrl.Result{}, errAPIDown)
			for _, name := range []string{"r1", "r2"} {
				requirePhase(t, ctx, base, client.ObjectKey{Namespace: "ns", Name: name}, v1alpha1.CheckRunPending, "")
			}
			requirePods(t, ctx, base, "ns", 0)
		})
	}
}

func TestCheckRunRetriesADispatchConflictOnTheNextTick(t *testing.T) {
	ctx := context.Background()
	run := queued("ns", "r1", "t", "w1", time.Now())
	base := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run)
	r := newRunReconciler(conflictOn(base, "*v1alpha1.CheckRun"), passLine, nil)
	key := client.ObjectKeyFromObject(run)
	ticked := ctrl.Result{RequeueAfter: watchInterval}

	// Another writer changed the run between the listing and the write that
	// starts it. That is nobody's failure: the run stays queued and is
	// looked at again on the next tick, without an error and without backing off.
	expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
	requirePhase(t, ctx, base, key, v1alpha1.CheckRunPending, "")
	requirePods(t, ctx, base, "ns", 0)
	requireEvents(t, r.Recorder)

	// The next tick gets through.
	r.Client = base
	expectReconcile(t, ctx, r, req("ns", "r1"), ticked, nil)
	requirePhase(t, ctx, base, key, v1alpha1.CheckRunRunning, "")
	requirePods(t, ctx, base, "ns", 1)
}

// manualRun is a CheckRun created by hand on nodeName, of the test "t" in
// the namespace "ns". trigger says the engine made it instead.
func manualRun(name, nodeName string, trigger v1alpha1.Trigger) *v1alpha1.CheckRun {
	return &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID("uid-" + name)},
		Spec:       v1alpha1.CheckRunSpec{Test: "t", Node: nodeName, Trigger: trigger},
	}
}

// withTargetsOnly is the reconciler change that turns --manual-runs-targets-only on.
func withTargetsOnly(r *CheckRunReconciler) { r.ManualTargetsOnly = true }

// probeOf is a scheduled run of the test on the node, the shape a dispatch
// pass refuses when the test cannot run it.
func probeOf(test, node string) *v1alpha1.CheckRun {
	run := queued("ns", "probe", test, node, time.Now())
	run.Spec.Trigger = v1alpha1.TriggerSchedule
	return run
}

// manualRunOf is a CheckRun created by hand, of the test and node given.
func manualRunOf(name, test, node string) *v1alpha1.CheckRun {
	run := manualRun(name, node, v1alpha1.TriggerManual)
	run.Spec.Test = test
	return run
}

// oversizedParams returns params whose JSON is total bytes long: one key
// whose value is a string of the length that fills the object up to total
// (the frame {"pad":""} around the value is 10 bytes).
func oversizedParams(total int) *runtime.RawExtension {
	return &runtime.RawExtension{Raw: []byte(`{"pad":"` + strings.Repeat("a", total-10) + `"}`)}
}

// engineScheduledRun is the CheckRun the engine schedules for a cron slot of
// the test t: the name of the slot, the slot itself and the trigger.
func engineScheduledRun(node string, slot time.Time) *v1alpha1.CheckRun {
	return &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{
			Name:      engine.RunName("t", node, slot),
			Namespace: "ns",
			UID:       types.UID("uid-sched-" + node),
		},
		Spec: v1alpha1.CheckRunSpec{
			Test: "t", Node: node, Trigger: v1alpha1.TriggerSchedule, ScheduledTime: &metav1.Time{Time: slot},
		},
	}
}

// engineTriggerRun is the CheckRun the engine fires through the trigger
// annotation of the test t: the name of the nonce and the nonce itself, which
// the engine stamps on every trigger run it makes.
func engineTriggerRun(node, nonce string) *v1alpha1.CheckRun {
	return &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{
			Name:        engine.TriggerRunName("t", node, nonce),
			Namespace:   "ns",
			UID:         types.UID("uid-trg-" + node),
			Annotations: map[string]string{v1alpha1.AnnotationTrigger: nonce},
		},
		Spec: v1alpha1.CheckRunSpec{Test: "t", Node: node, Trigger: v1alpha1.TriggerByEvent},
	}
}

// With --manual-runs-targets-only a run created by hand only starts on a node
// its NodeTest targets, and a run that claims the trigger of the engine is
// refused unless it is shaped like one the engine makes: the name, the slot
// and the nonce included. A manual run outside the targets ends as
// Error/NodeNotTargeted when it is dispatched, a forged one as
// Error/NotEngineMade, both before a Pod exists, with the Warning every final
// run gets. The node is judged by engine.Targets, so excludeNodes, the
// control plane and nodeSelector are all honored. Without the flag nothing
// changes.
//
// Runs the engine made itself are not checked against the targets. They were
// made from the target list, so one of them can be on an excluded node only
// because the node was excluded after the run was created, and the engine
// runs it as before - the identity check they do face, name, slot and nonce,
// they pass by construction.
func TestCheckRunRefusesManualRunsOutsideTheTargetsOfTheirNodeTest(t *testing.T) {
	ctx := context.Background()
	worker := node("w1", map[string]string{"role": "worker"})
	slot := time.Unix(1797695207, 0)
	for _, tc := range []struct {
		name        string
		targetsOnly bool
		trigger     v1alpha1.Trigger
		nodeName    string
		test        func(*v1alpha1.NodeTest)
		run         func() *v1alpha1.CheckRun
		wantRefused bool
		wantReason  string
		wantMessage string
	}{
		{
			name: "an excluded node", targetsOnly: true, trigger: v1alpha1.TriggerManual, nodeName: "w1",
			test:        func(test *v1alpha1.NodeTest) { test.Spec.ExcludeNodes = []string{"w1"} },
			wantRefused: true,
			wantMessage: `Node "w1" is not a target of NodeTest "t", so the manual run was refused`,
		},
		{
			name: "a control-plane node while includeControlPlane is false", targetsOnly: true,
			trigger: v1alpha1.TriggerManual, nodeName: "cp",
			test:        func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) },
			wantRefused: true,
			wantMessage: `Node "cp" is not a target of NodeTest "t", so the manual run was refused`,
		},
		{
			name: "a control-plane node while includeControlPlane is true", targetsOnly: true,
			trigger: v1alpha1.TriggerManual, nodeName: "cp",
			test: func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(true) },
		},
		{
			name: "a node whose labels do not match nodeSelector", targetsOnly: true, trigger: v1alpha1.TriggerManual,
			nodeName:    "w1",
			test:        func(test *v1alpha1.NodeTest) { test.Spec.NodeSelector = map[string]string{"role": "storage"} },
			wantRefused: true,
			wantMessage: `Node "w1" is not a target of NodeTest "t", so the manual run was refused`,
		},
		{
			name: "a node the engine does not know", targetsOnly: true, trigger: v1alpha1.TriggerManual,
			nodeName:    "gone",
			wantRefused: true,
			wantMessage: `Node "gone" is not a target of NodeTest "t" (the engine does not know the node), so the manual run was refused`,
		},
		{
			// The engine does not hold its own scheduled run against the
			// targets, also when the node was excluded after the run was
			// made: the run carries the name and the slot of the slot.
			name: "a scheduled run on an excluded node", targetsOnly: true,
			nodeName: "w1",
			test:     func(test *v1alpha1.NodeTest) { test.Spec.ExcludeNodes = []string{"w1"} },
			run:      func() *v1alpha1.CheckRun { return engineScheduledRun("w1", slot) },
		},
		{
			// The same for the run of a trigger: the name and the nonce of a
			// trigger the engine fired.
			name: "a run of the trigger annotation on an excluded node", targetsOnly: true,
			nodeName: "w1",
			test:     func(test *v1alpha1.NodeTest) { test.Spec.ExcludeNodes = []string{"w1"} },
			run:      func() *v1alpha1.CheckRun { return engineTriggerRun("w1", "nonce-1") },
		},
		{
			name: "a run that claims the schedule without its slot", targetsOnly: true, trigger: v1alpha1.TriggerSchedule,
			nodeName:    "w1",
			wantRefused: true,
			wantReason:  engine.ReasonNotEngineMade,
			wantMessage: fmt.Sprintf(`NodeTest %q on node %q: CheckRun claims trigger %q without a scheduledTime, and the engine names a scheduled run from the slot it belongs to`,
				"t", "w1", v1alpha1.TriggerSchedule),
		},
		{
			name: "a run that claims the schedule with a name of its own", targetsOnly: true,
			nodeName:    "w1",
			wantRefused: true,
			wantReason:  engine.ReasonNotEngineMade,
			wantMessage: fmt.Sprintf(`NodeTest %q on node %q: CheckRun claims trigger %q, but the engine would have named it %q`,
				"t", "w1", v1alpha1.TriggerSchedule, engine.RunName("t", "w1", slot)),
			run: func() *v1alpha1.CheckRun {
				probe := manualRun("probe", "w1", v1alpha1.TriggerSchedule)
				probe.Spec.ScheduledTime = &metav1.Time{Time: slot}
				return probe
			},
		},
		{
			// The nonce lives on the run the engine stamps it on; a run that
			// claims the trigger without it is not one the engine made.
			name: "a run that claims a trigger without the nonce", targetsOnly: true, trigger: v1alpha1.TriggerByEvent,
			nodeName:    "w1",
			wantRefused: true,
			wantReason:  engine.ReasonNotEngineMade,
			wantMessage: fmt.Sprintf(`NodeTest %q on node %q: CheckRun claims trigger %q without the nonce annotation, and the engine stamps the nonce of the trigger on every run it makes`,
				"t", "w1", v1alpha1.TriggerByEvent),
		},
		{
			// Today's behaviour, which stays the default.
			name: "the flag is off on an excluded node", trigger: v1alpha1.TriggerManual, nodeName: "w1",
			test: func(test *v1alpha1.NodeTest) { test.Spec.ExcludeNodes = []string{"w1"} },
		},
		{
			name: "the flag is off on a control-plane node", trigger: v1alpha1.TriggerManual, nodeName: "cp",
			test: func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newTest("ns", "t", tc.test)
			test.UID = "test-uid"
			run := manualRun("probe", tc.nodeName, tc.trigger)
			if tc.run != nil {
				run = tc.run()
			}
			c := newClient(t, controlPlane(), worker.DeepCopy(), echoPlugin("ns"), test, run)
			r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.ManualTargetsOnly = tc.targetsOnly })
			key := client.ObjectKeyFromObject(run)
			wantReason := tc.wantReason
			if wantReason == "" {
				wantReason = engine.ReasonNodeNotTargeted
			}

			// A refused run is not among the admitted ones, so its reconcile
			// asks to be looked at again; a dispatched one starts its Pod at once.
			expectReconcile(t, ctx, r, req("ns", run.Name), ctrl.Result{RequeueAfter: watchInterval}, nil)

			if !tc.wantRefused {
				requirePhase(t, ctx, c, key, v1alpha1.CheckRunRunning, "")
				pods := requirePods(t, ctx, c, "ns", 1)
				if pods[0].Spec.NodeName != tc.nodeName {
					t.Errorf("plugin Pod is on %q, want %q", pods[0].Spec.NodeName, tc.nodeName)
				}
				requireEvents(t, r.Recorder)
				return
			}
			got := requirePhase(t, ctx, c, key, v1alpha1.CheckRunError, wantReason)
			if got.Status.Message != tc.wantMessage {
				t.Errorf("message = %q, want %q", got.Status.Message, tc.wantMessage)
			}
			if got.Status.StartedTime != nil || got.Status.FinishedTime == nil || got.Status.Plugin != "" || got.Status.Priority != nil {
				t.Errorf("a refused run carries the status of a dispatched one: %+v", got.Status)
			}
			// Adoption comes after the refusal, but it comes: the run is
			// deleted together with its NodeTest.
			if !metav1.IsControlledBy(got, test) {
				t.Errorf("owner references = %+v, want the NodeTest", got.OwnerReferences)
			}
			requireEvents(t, r.Recorder, "Warning "+wantReason+" "+tc.wantMessage)
			requirePods(t, ctx, c, "ns", 0)
		})
	}
}

// A refused run is final. The next pass over it writes nothing, not even an
// attempt, and records no second event.
func TestCheckRunLeavesARefusedManualRunAlone(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) })
	run := manualRun("probe", "cp", v1alpha1.TriggerManual)
	c, counted := trackWrites(newClient(t, controlPlane(), echoPlugin("ns"), test, run))
	r := newRunReconciler(c, passLine, withTargetsOnly)
	key := client.ObjectKeyFromObject(run)

	expectReconcile(t, ctx, r, req("ns", "probe"), ctrl.Result{RequeueAfter: watchInterval}, nil)
	first := requirePhase(t, ctx, c, key, v1alpha1.CheckRunError, engine.ReasonNodeNotTargeted)
	requireEvents(t, r.Recorder, "Warning "+engine.ReasonNodeNotTargeted+" ")
	// One owner patch and one status write: the refusal.
	if want := (writes{patch: 1, status: 1}); *counted != want {
		t.Errorf("writes = %+v, want %+v", *counted, want)
	}

	// The run is final and already carries its owner: the refusal wrote the
	// status first and patched the NodeTest in right after, so adoptFinal on
	// this pass finds the owner in place and cleanupFinalPod finds no Pod
	// (since #92 a final run without an owner would be adopted here). The
	// pass proves the refusal stays one status write and one event.
	expectReconcile(t, ctx, r, req("ns", "probe"), ctrl.Result{}, nil)
	again := fetch(t, ctx, c, key, &v1alpha1.CheckRun{})
	if !reflect.DeepEqual(first.Status, again.Status) || again.ResourceVersion != first.ResourceVersion {
		t.Errorf("the second pass changed the refused run:\nfirst  %s %s\nsecond %s %s",
			first.ResourceVersion, first.Status.FinishedTime, again.ResourceVersion, again.Status.FinishedTime)
	}
	if want := (writes{patch: 1, status: 1}); *counted != want {
		t.Errorf("writes = %+v after the second pass, want %+v", *counted, want)
	}
	requireEvents(t, r.Recorder)
	requirePods(t, ctx, c, "ns", 0)
}

// The informer cache lags behind the writes, so a dispatch pass may still
// list a run that was just refused as Pending, in the version from before
// the refusal. That copy must not undo the refusal or record it a second
// time, and it must not hold up the other runs of the pass.
func TestCheckRunDoesNotRefuseTwiceWhileTheCacheLags(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) })
	refused := manualRun("probe", "cp", v1alpha1.TriggerManual)
	underlying := newClient(t, controlPlane(), node("w1", nil), echoPlugin("ns"), test, refused)
	probeKey := client.ObjectKeyFromObject(refused)
	stale := fetch(t, ctx, underlying, probeKey, &v1alpha1.CheckRun{})
	// While lagging is set, the Pending list answers as it did before the
	// refusal: the run is queued.
	lagging := false
	c := intercepting(underlying, interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := cl.List(ctx, list, opts...); err != nil {
				return err
			}
			runs, ok := list.(*v1alpha1.CheckRunList)
			if !ok || !lagging {
				return nil
			}
			var options client.ListOptions
			options.ApplyOptions(opts)
			if options.FieldSelector != nil && options.FieldSelector.Matches(fields.Set{CheckRunPhaseIndex: string(v1alpha1.CheckRunPending)}) {
				runs.Items = append(runs.Items, *stale.DeepCopy())
			}
			return nil
		},
	})
	r := newRunReconciler(c, passLine, withTargetsOnly)
	ticked := ctrl.Result{RequeueAfter: watchInterval}

	// probe is refused.
	expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)
	first := requirePhase(t, ctx, underlying, probeKey, v1alpha1.CheckRunError, engine.ReasonNodeNotTargeted)
	requireEvents(t, r.Recorder, "Warning "+engine.ReasonNodeNotTargeted+" ")

	// next is looked at while the cache still shows probe as queued.
	next := manualRun("next", "w1", v1alpha1.TriggerManual)
	if err := c.Create(ctx, next); err != nil {
		t.Fatalf("creating CheckRun: %v", err)
	}
	lagging = true
	expectReconcile(t, ctx, r, req("ns", "next"), ticked, nil)
	lagging = false

	again := fetch(t, ctx, underlying, probeKey, &v1alpha1.CheckRun{})
	if !reflect.DeepEqual(first.Status, again.Status) || again.ResourceVersion != first.ResourceVersion {
		t.Errorf("the lagging pass wrote the refused run again:\nfirst  %s %s\nsecond %s %s",
			first.ResourceVersion, first.Status.FinishedTime, again.ResourceVersion, again.Status.FinishedTime)
	}
	requireEvents(t, r.Recorder)
	requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(next), v1alpha1.CheckRunRunning, "")
	requirePods(t, ctx, underlying, "ns", 1)
}

// Every finished run is counted in node_health_engine_check_runs_total
// exactly once, with the labels the run already has. A run refused at
// dispatch is a finished run: it never started, so it carries no duration,
// and it counts with its phase, its reason and its trigger (#29). A second
// pass that still lists the refused run as Pending — the informer cache lags
// behind the refusal (T8) — counts nothing.
func TestCheckRunCountsARunRefusedAtDispatch(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	for _, tc := range []struct {
		name       string
		mutate     func(*CheckRunReconciler)
		objects    func() []client.Object
		probe      func() *v1alpha1.CheckRun
		next       func() *v1alpha1.CheckRun
		wantReason string
		series     map[string]string
	}{
		{
			name:   "a manual run outside the targets",
			mutate: withTargetsOnly,
			objects: func() []client.Object {
				return []client.Object{
					controlPlane(), node("w1", nil), echoPlugin("ns"),
					newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) }),
				}
			},
			probe:      func() *v1alpha1.CheckRun { return manualRun("probe", "cp", v1alpha1.TriggerManual) },
			next:       func() *v1alpha1.CheckRun { return manualRun("next", "w1", v1alpha1.TriggerManual) },
			wantReason: engine.ReasonNodeNotTargeted,
			series: map[string]string{
				"namespace": "ns", "test": "t", "node": "cp", "trigger": string(v1alpha1.TriggerManual),
				"phase": string(v1alpha1.CheckRunError), "reason": engine.ReasonNodeNotTargeted,
			},
		},
		{
			name: "a run whose NodeTest is gone",
			objects: func() []client.Object {
				return []client.Object{node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil)}
			},
			probe:      func() *v1alpha1.CheckRun { return probeOf("gone", "w1") },
			next:       func() *v1alpha1.CheckRun { return manualRun("next", "w1", v1alpha1.TriggerManual) },
			wantReason: engine.ReasonTestNotFound,
			series: map[string]string{
				"namespace": "ns", "test": "gone", "node": "w1", "trigger": string(v1alpha1.TriggerSchedule),
				"phase": string(v1alpha1.CheckRunError), "reason": engine.ReasonTestNotFound,
			},
		},
		{
			name: "a run whose Plugin is gone",
			objects: func() []client.Object {
				return []client.Object{
					node("w1", nil), echoPlugin("ns"),
					newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.Plugin = "gone" }),
					newTest("ns", "t2", nil),
				}
			},
			probe:      func() *v1alpha1.CheckRun { return probeOf("t", "w1") },
			next:       func() *v1alpha1.CheckRun { return manualRunOf("next", "t2", "w1") },
			wantReason: engine.ReasonPluginNotFound,
			series: map[string]string{
				"namespace": "ns", "test": "t", "node": "w1", "trigger": string(v1alpha1.TriggerSchedule),
				"phase": string(v1alpha1.CheckRunError), "reason": engine.ReasonPluginNotFound,
			},
		},
		{
			name: "a run whose params are not a JSON object",
			objects: func() []client.Object {
				return []client.Object{
					node("w1", nil), echoPlugin("ns"),
					newTest("ns", "t", func(test *v1alpha1.NodeTest) {
						test.Spec.Params = &runtime.RawExtension{Raw: []byte(`[]`)}
					}),
					newTest("ns", "t2", nil),
				}
			},
			probe:      func() *v1alpha1.CheckRun { return probeOf("t", "w1") },
			next:       func() *v1alpha1.CheckRun { return manualRunOf("next", "t2", "w1") },
			wantReason: engine.ReasonInvalidParams,
			series: map[string]string{
				"namespace": "ns", "test": "t", "node": "w1", "trigger": string(v1alpha1.TriggerSchedule),
				"phase": string(v1alpha1.CheckRunError), "reason": engine.ReasonInvalidParams,
			},
		},
		{
			name: "a run whose params are too big to reach the plugin",
			objects: func() []client.Object {
				return []client.Object{
					node("w1", nil), echoPlugin("ns"),
					newTest("ns", "t", func(test *v1alpha1.NodeTest) {
						test.Spec.Params = oversizedParams(200 << 10)
					}),
					newTest("ns", "t2", nil),
				}
			},
			probe:      func() *v1alpha1.CheckRun { return probeOf("t", "w1") },
			next:       func() *v1alpha1.CheckRun { return manualRunOf("next", "t2", "w1") },
			wantReason: engine.ReasonInvalidParams,
			series: map[string]string{
				"namespace": "ns", "test": "t", "node": "w1", "trigger": string(v1alpha1.TriggerSchedule),
				"phase": string(v1alpha1.CheckRunError), "reason": engine.ReasonInvalidParams,
			},
		},
		{
			// With --manual-runs-targets-only a run that claims the trigger of
			// the engine is refused as well, unless it is shaped like one the
			// engine makes (#31). This one carries a slot, but the name of a
			// run created by hand.
			name:   "a run the engine would not have made",
			mutate: withTargetsOnly,
			objects: func() []client.Object {
				return []client.Object{node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil)}
			},
			probe: func() *v1alpha1.CheckRun {
				run := manualRun("probe", "w1", v1alpha1.TriggerSchedule)
				run.Spec.ScheduledTime = &metav1.Time{Time: time.Now().Add(time.Hour)}
				return run
			},
			next:       func() *v1alpha1.CheckRun { return manualRun("next", "w1", v1alpha1.TriggerManual) },
			wantReason: engine.ReasonNotEngineMade,
			series: map[string]string{
				"namespace": "ns", "test": "t", "node": "w1", "trigger": string(v1alpha1.TriggerSchedule),
				"phase": string(v1alpha1.CheckRunError), "reason": engine.ReasonNotEngineMade,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := tc.probe()
			probeKey := client.ObjectKeyFromObject(probe)
			underlying := newClient(t, append(tc.objects(), probe)...)
			// The copy the informer cache serves before the refusal lands.
			stale := fetch(t, ctx, underlying, probeKey, &v1alpha1.CheckRun{})
			lagging := false
			c := laggingClient(underlying, stale, &lagging)
			r := newRunReconciler(c, passLine, tc.mutate)

			// The refusal counts exactly once, under the labels of the run.
			before := runsCounted(t, tc.series)
			expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)
			refused := requirePhase(t, ctx, underlying, probeKey, v1alpha1.CheckRunError, tc.wantReason)
			if got := runsCounted(t, tc.series) - before; got != 1 {
				t.Fatalf("check_runs_total under %v grew by %v, want 1", tc.series, got)
			}
			requireEvents(t, r.Recorder, "Warning "+tc.wantReason)

			// next is looked at while the cache still shows probe as queued:
			// the refused run is not counted a second time.
			next := tc.next()
			if err := underlying.Create(ctx, next); err != nil {
				t.Fatalf("creating CheckRun: %v", err)
			}
			lagging = true
			expectReconcile(t, ctx, r, req("ns", "next"), ticked, nil)
			lagging = false

			if got := runsCounted(t, tc.series) - before; got != 1 {
				t.Errorf("check_runs_total under %v grew by %v after the lagging pass, want 1", tc.series, got)
			}
			again := fetch(t, ctx, underlying, probeKey, &v1alpha1.CheckRun{})
			if !reflect.DeepEqual(refused.Status, again.Status) || again.ResourceVersion != refused.ResourceVersion {
				t.Errorf("the lagging pass wrote the refused run again:\nfirst  %s %s\nsecond %s %s",
					refused.ResourceVersion, refused.Status.FinishedTime, again.ResourceVersion, again.Status.FinishedTime)
			}
			requireEvents(t, r.Recorder)
			// The pass did reach the queue: next was dispatched.
			requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(next), v1alpha1.CheckRunRunning, "")
		})
	}
}

// Under --manual-runs-targets-only the identity check lets every run the
// engine makes through, by name, slot and nonce, and refuses the ones that
// claim its triggers without its shape: they get no Pod and take no capacity.
func TestCheckRunTellsEngineRunsFromForgedOnes(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	slot := time.Unix(1797695207, 0)

	t.Run("the scheduled run of a slot passes", func(t *testing.T) {
		run := engineScheduledRun("w1", slot)
		c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run)
		r := newRunReconciler(c, passLine, withTargetsOnly)

		expectReconcile(t, ctx, r, req("ns", run.Name), ticked, nil)
		requirePhase(t, ctx, c, client.ObjectKeyFromObject(run), v1alpha1.CheckRunRunning, "")
		requirePods(t, ctx, c, "ns", 1)
		requireEvents(t, r.Recorder)
	})

	t.Run("the run of a trigger nonce passes", func(t *testing.T) {
		run := engineTriggerRun("w1", "nonce-1")
		c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run)
		r := newRunReconciler(c, passLine, withTargetsOnly)

		expectReconcile(t, ctx, r, req("ns", run.Name), ticked, nil)
		requirePhase(t, ctx, c, client.ObjectKeyFromObject(run), v1alpha1.CheckRunRunning, "")
		requirePods(t, ctx, c, "ns", 1)
		requireEvents(t, r.Recorder)
	})

	t.Run("a forged scheduled run is refused and takes no capacity", func(t *testing.T) {
		// The forged run is the older one of the pass, so it would have had
		// the only slot; the run the engine made for the same slot takes it.
		forged := manualRun("forged", "w1", v1alpha1.TriggerSchedule)
		forged.Spec.ScheduledTime = &metav1.Time{Time: slot}
		forged.CreationTimestamp = metav1.Time{Time: slot.Add(-time.Hour)}
		engineRun := engineScheduledRun("w1", slot)
		engineRun.CreationTimestamp = metav1.Time{Time: slot}
		c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), forged, engineRun)
		r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) {
			withTargetsOnly(r)
			r.MaxConcurrentRuns = 1
		})

		expectReconcile(t, ctx, r, req("ns", "forged"), ticked, nil)
		refused := requirePhase(t, ctx, c, client.ObjectKeyFromObject(forged), v1alpha1.CheckRunError, engine.ReasonNotEngineMade)
		if !strings.Contains(refused.Status.Message, engine.RunName("t", "w1", slot)) {
			t.Errorf("message = %q, want it to name the run the engine would have made", refused.Status.Message)
		}
		// The engine run took the only slot while the forged one was refused;
		// its own pass gives it the Pod the forged one never gets.
		requirePhase(t, ctx, c, client.ObjectKeyFromObject(engineRun), v1alpha1.CheckRunRunning, "")
		expectReconcile(t, ctx, r, req("ns", engineRun.Name), ticked, nil)
		// The one Pod is the engine run's, not the forged one's.
		requirePods(t, ctx, c, "ns", 1)
		requireEvents(t, r.Recorder, "Warning "+engine.ReasonNotEngineMade)
		requirePhase(t, ctx, c, client.ObjectKeyFromObject(engineRun), v1alpha1.CheckRunRunning, "")
	})

	t.Run("a forged trigger run is refused", func(t *testing.T) {
		forged := manualRun("forged", "w1", v1alpha1.TriggerByEvent)
		c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), forged)
		r := newRunReconciler(c, passLine, withTargetsOnly)

		expectReconcile(t, ctx, r, req("ns", "forged"), ticked, nil)
		requirePhase(t, ctx, c, client.ObjectKeyFromObject(forged), v1alpha1.CheckRunError, engine.ReasonNotEngineMade)
		requirePods(t, ctx, c, "ns", 0)
		requireEvents(t, r.Recorder, "Warning "+engine.ReasonNotEngineMade)
	})
}

// A refusal that follows the owner patch can be written twice: the patch
// hands the still Pending copy of the informer cache the current
// resourceVersion, so its refusal lands a second time, with a second event
// (#30). Every refusal at dispatch is therefore written before the owner
// patch, and the lagging copy ends in a conflict, as refuseUntargeted has
// always arranged it.
func TestCheckRunDoesNotRefuseTwiceForAMissingPlugin(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	for _, tc := range []struct {
		name       string
		objects    func() []client.Object
		probe      func() *v1alpha1.CheckRun
		wantReason string
	}{
		{
			name: "the Plugin of the NodeTest does not exist",
			objects: func() []client.Object {
				return []client.Object{
					node("w1", nil), echoPlugin("ns"),
					newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.Plugin = "gone" }),
					newTest("ns", "t2", nil),
				}
			},
			probe:      func() *v1alpha1.CheckRun { return probeOf("t", "w1") },
			wantReason: engine.ReasonPluginNotFound,
		},
		{
			name: "the params of the NodeTest are not a JSON object",
			objects: func() []client.Object {
				return []client.Object{
					node("w1", nil), echoPlugin("ns"),
					newTest("ns", "t", func(test *v1alpha1.NodeTest) {
						test.Spec.Params = &runtime.RawExtension{Raw: []byte(`[]`)}
					}),
					newTest("ns", "t2", nil),
				}
			},
			probe:      func() *v1alpha1.CheckRun { return probeOf("t", "w1") },
			wantReason: engine.ReasonInvalidParams,
		},
		{
			name: "the params of the NodeTest are too big to reach the plugin",
			objects: func() []client.Object {
				return []client.Object{
					node("w1", nil), echoPlugin("ns"),
					newTest("ns", "t", func(test *v1alpha1.NodeTest) {
						test.Spec.Params = oversizedParams(200 << 10)
					}),
					newTest("ns", "t2", nil),
				}
			},
			probe:      func() *v1alpha1.CheckRun { return probeOf("t", "w1") },
			wantReason: engine.ReasonInvalidParams,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := tc.probe()
			probeKey := client.ObjectKeyFromObject(probe)
			underlying := newClient(t, append(tc.objects(), probe)...)
			stale := fetch(t, ctx, underlying, probeKey, &v1alpha1.CheckRun{})
			lagging := false
			c, counted := countWritesOf(laggingClient(underlying, stale, &lagging), probeKey.Name)
			r := newRunReconciler(c, passLine, nil)

			// The run is refused once and adopted right after the refusal:
			// one status write and one owner patch.
			expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)
			refused := requirePhase(t, ctx, underlying, probeKey, v1alpha1.CheckRunError, tc.wantReason)
			requireEvents(t, r.Recorder, "Warning "+tc.wantReason)
			if want := (writes{patch: 1, status: 1}); *counted != want {
				t.Fatalf("writes = %+v, want %+v", *counted, want)
			}

			// next is looked at while the cache still shows probe as queued:
			// the stale copy must end in a conflict, not in a second refusal
			// with a second event.
			next := manualRunOf("next", "t2", "w1")
			if err := underlying.Create(ctx, next); err != nil {
				t.Fatalf("creating CheckRun: %v", err)
			}
			lagging = true
			expectReconcile(t, ctx, r, req("ns", "next"), ticked, nil)
			lagging = false

			again := fetch(t, ctx, underlying, probeKey, &v1alpha1.CheckRun{})
			if !reflect.DeepEqual(refused.Status, again.Status) || again.ResourceVersion != refused.ResourceVersion {
				t.Errorf("the lagging pass wrote the refused run again:\nfirst  %s %s\nsecond %s %s",
					refused.ResourceVersion, refused.Status.FinishedTime, again.ResourceVersion, again.Status.FinishedTime)
			}
			if want := (writes{patch: 1, status: 1}); *counted != want {
				t.Errorf("writes = %+v after the lagging pass, want %+v", *counted, want)
			}
			requireEvents(t, r.Recorder)
			requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(next), v1alpha1.CheckRunRunning, "")
		})
	}
}

// Params that cannot reach a plugin are refused once, at dispatch, before the
// capacity check and before the owner patch: one pass over the queue refuses
// both manual runs of an oversized NodeTest — two Error runs with the size in
// the message, no Pod, one status write and one owner patch each, the counter
// counts both — and a second pass over the final runs writes nothing more.
func TestCheckRunRefusesOversizedParamsOnce(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.Params = oversizedParams(200 << 10)
	})
	underlying := newClient(t, node("w1", nil), echoPlugin("ns"), test,
		manualRun("first", "w1", v1alpha1.TriggerManual),
		manualRun("second", "w1", v1alpha1.TriggerManual),
	)
	c, firstWrites := countWritesOf(underlying, "first")
	c, secondWrites := countWritesOf(c, "second")
	r := newRunReconciler(c, passLine, nil)

	series := map[string]string{
		"namespace": "ns", "test": "t", "node": "w1", "trigger": string(v1alpha1.TriggerManual),
		"phase": string(v1alpha1.CheckRunError), "reason": engine.ReasonInvalidParams,
	}
	before := runsCounted(t, series)
	// One reconcile is one dispatch pass over the whole queue: both runs are
	// refused by it.
	expectReconcile(t, ctx, r, req("ns", "first"), ticked, nil)
	for _, name := range []string{"first", "second"} {
		run := requirePhase(t, ctx, underlying, client.ObjectKey{Namespace: "ns", Name: name},
			v1alpha1.CheckRunError, engine.ReasonInvalidParams)
		if !strings.Contains(run.Status.Message, fmt.Sprintf("%d", engine.MaxParamsBytes)) ||
			!strings.Contains(run.Status.Message, "bytes as JSON") {
			t.Errorf("message = %q, want it to name the size of the Input and the limit %d", run.Status.Message, engine.MaxParamsBytes)
		}
	}
	if got := runsCounted(t, series) - before; got != 2 {
		t.Errorf("check_runs_total under %v grew by %v, want 2", series, got)
	}
	requirePods(t, ctx, underlying, "ns", 0)
	want := writes{patch: 1, status: 1}
	if *firstWrites != want || *secondWrites != want {
		t.Errorf("writes = %+v/%+v, want %+v for each run", *firstWrites, *secondWrites, want)
	}
	// Each refusal announced itself once.
	requireEvents(t, r.Recorder,
		"Warning "+engine.ReasonInvalidParams, "Warning "+engine.ReasonInvalidParams)

	// The pass that woke through the second run finds both final: the refusal
	// is written once, the owner is already in, nothing is written again.
	expectReconcile(t, ctx, r, req("ns", "second"), ctrl.Result{}, nil)
	if *firstWrites != want || *secondWrites != want {
		t.Errorf("writes = %+v/%+v after the second pass, want %+v for each run", *firstWrites, *secondWrites, want)
	}
	requireEvents(t, r.Recorder)
}

// A refused run takes no capacity: being the older run of the pass, it would
// have had the only slot.
func TestCheckRunRefusedManualRunTakesNoCapacity(t *testing.T) {
	ctx := context.Background()
	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	refused := manualRun("probe", "cp", v1alpha1.TriggerManual)
	refused.CreationTimestamp = metav1.Time{Time: base}
	next := manualRun("next", "w1", v1alpha1.TriggerManual)
	next.CreationTimestamp = metav1.Time{Time: base.Add(time.Minute)}
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) })
	c := newClient(t, controlPlane(), node("w1", nil), echoPlugin("ns"), test, refused, next)
	r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) {
		withTargetsOnly(r)
		r.MaxConcurrentRuns = 1
	})

	// One pass sees both runs: the older one is refused, the younger one
	// takes the only slot.
	expectReconcile(t, ctx, r, req("ns", "probe"), ctrl.Result{RequeueAfter: watchInterval}, nil)
	requirePhase(t, ctx, c, client.ObjectKeyFromObject(refused), v1alpha1.CheckRunError, engine.ReasonNodeNotTargeted)
	requirePhase(t, ctx, c, client.ObjectKeyFromObject(next), v1alpha1.CheckRunRunning, "")
}

// The check is made when a run is dispatched. A run that is already Running,
// because the flag was set or the node was excluded after its dispatch, is
// left to finish.
func TestCheckRunLeavesARunningManualRunAlone(t *testing.T) {
	ctx := context.Background()
	run := started("ns", "probe", "t", "cp", 10*time.Second, 0)
	run.Spec.Trigger = v1alpha1.TriggerManual
	c := newClient(t, controlPlane(), echoPlugin("ns"),
		newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) }), run)
	r := newRunReconciler(c, passLine, withTargetsOnly)

	expectReconcile(t, ctx, r, req("ns", "probe"), ctrl.Result{RequeueAfter: watchInterval}, nil)
	requirePhase(t, ctx, c, client.ObjectKeyFromObject(run), v1alpha1.CheckRunRunning, "")
	requirePods(t, ctx, c, "ns", 1)
	requireEvents(t, r.Recorder)
}

// The refusal is a status write like any other in a dispatch pass. When it
// conflicts, nobody is at fault: nothing is logged, the run stays Pending
// without an event, and the next tick refuses it.
func TestCheckRunRetriesARefusalConflictOnTheNextTick(t *testing.T) {
	ctx := context.Background()
	run := manualRun("probe", "cp", v1alpha1.TriggerManual)
	base := newClient(t, controlPlane(), echoPlugin("ns"),
		newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) }), run)
	r := newRunReconciler(conflictOn(base, "*v1alpha1.CheckRun"), passLine, withTargetsOnly)
	key := client.ObjectKeyFromObject(run)
	ticked := ctrl.Result{RequeueAfter: watchInterval}

	expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)
	requirePhase(t, ctx, base, key, v1alpha1.CheckRunPending, "")
	requirePods(t, ctx, base, "ns", 0)
	requireEvents(t, r.Recorder)

	// The next tick gets through.
	r.Client = base
	expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)
	requirePhase(t, ctx, base, key, v1alpha1.CheckRunError, engine.ReasonNodeNotTargeted)
	requireEvents(t, r.Recorder, "Warning "+engine.ReasonNodeNotTargeted+" ")
	requirePods(t, ctx, base, "ns", 0)
}

// A refusal that does not reach the API server costs the run its tick, not
// the queue: the run stays Pending and is refused later, while the other
// candidate of the pass is dispatched all the same.
func TestCheckRunKeepsTheQueueMovingWhenARefusalIsNotRecorded(t *testing.T) {
	ctx := context.Background()
	refused := manualRun("probe", "cp", v1alpha1.TriggerManual)
	next := manualRun("next", "w1", v1alpha1.TriggerManual)
	base := newClient(t, controlPlane(), node("w1", nil), echoPlugin("ns"),
		newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.IncludeControlPlane = enginePtr(false) }), refused, next)
	c := intercepting(base, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, cl client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if run, ok := obj.(*v1alpha1.CheckRun); ok && run.Status.Reason == engine.ReasonNodeNotTargeted {
				return errAPIDown
			}
			return cl.SubResource(subResource).Update(ctx, obj, opts...)
		},
	})
	r := newRunReconciler(c, passLine, withTargetsOnly)
	probeKey, nextKey := client.ObjectKeyFromObject(refused), client.ObjectKeyFromObject(next)
	ticked := ctrl.Result{RequeueAfter: watchInterval}

	// The write of the refusal fails; the dispatch goes on with next.
	expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)
	requirePhase(t, ctx, base, probeKey, v1alpha1.CheckRunPending, "")
	requireEvents(t, r.Recorder)
	requirePhase(t, ctx, base, nextKey, v1alpha1.CheckRunRunning, "")

	// The API server answers again: the refusal is recorded, once.
	r.Client = base
	expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)
	requirePhase(t, ctx, base, probeKey, v1alpha1.CheckRunError, engine.ReasonNodeNotTargeted)
	requireEvents(t, r.Recorder, "Warning "+engine.ReasonNodeNotTargeted+" ")
	requirePods(t, ctx, base, "ns", 0)
}

// Reading the node is the only thing that can keep the engine from deciding
// about a run created by hand. That error abandons the dispatch like the
// other reads do: nothing is half refused, and the run stays Pending. Without
// the flag the node is not read at all.
func TestCheckRunReturnsTheErrorOfTheNodeRead(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name        string
		targetsOnly bool
		wantErr     error
	}{
		{name: "the flag is on", targetsOnly: true, wantErr: errAPIDown},
		{name: "the flag is off: the node is not read"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := manualRun("probe", "w1", v1alpha1.TriggerManual)
			base := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run)
			c := intercepting(base, interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, isNode := obj.(*corev1.Node); isNode {
						return errAPIDown
					}
					return cl.Get(ctx, key, obj, opts...)
				},
			})
			r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.ManualTargetsOnly = tc.targetsOnly })
			key := client.ObjectKeyFromObject(run)

			if tc.targetsOnly {
				// The dispatch is abandoned as a whole: the run stays queued
				// and is decided about on a later pass.
				expectReconcile(t, ctx, r, req("ns", "probe"), ctrl.Result{}, tc.wantErr)
				requirePhase(t, ctx, base, key, v1alpha1.CheckRunPending, "")
				requireEvents(t, r.Recorder)
				requirePods(t, ctx, base, "ns", 0)
				return
			}
			expectReconcile(t, ctx, r, req("ns", "probe"), ctrl.Result{RequeueAfter: watchInterval}, nil)
			requirePhase(t, ctx, base, key, v1alpha1.CheckRunRunning, "")
			requirePods(t, ctx, base, "ns", 1)
		})
	}
}

func TestRequeueOnConflict(t *testing.T) {
	runs := schema.GroupResource{Group: "nodehealth.io", Resource: "checkruns"}
	conflict := apierrors.NewConflict(runs, "r1", errors.New("the object has been modified"))
	soon := ctrl.Result{RequeueAfter: time.Second}
	for _, tc := range []struct {
		name     string
		result   ctrl.Result
		err      error
		conflict bool
	}{
		{"a conflict", soon, conflict, true},
		{"a wrapped conflict", ctrl.Result{}, fmt.Errorf("updating the status: %w", conflict), true},
		{"a not found error", soon, apierrors.NewNotFound(runs, "r1"), false},
		{"an internal error", soon, apierrors.NewInternalError(errors.New("boom")), false},
		{"a plain error", soon, errors.New("boom"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := requeueOnConflict(tc.result, tc.err)
			if tc.conflict {
				if result != (ctrl.Result{RequeueAfter: time.Millisecond}) || err != nil {
					t.Errorf("requeueOnConflict() = %+v, %v, want an immediate requeue and no error", result, err)
				}
				return
			}
			// Anything else is passed on untouched, the requeue period included.
			if result != tc.result || !errors.Is(err, tc.err) {
				t.Errorf("requeueOnConflict() = %+v, %v, want %+v, %v", result, err, tc.result, tc.err)
			}
		})
	}

	// So is a success.
	if result, err := requeueOnConflict(soon, nil); result != soon || err != nil {
		t.Errorf("requeueOnConflict() = %+v, %v for a success, want %+v, nil", result, err, soon)
	}
}

// The Event of a run that did not pass is a Warning with the reason of the
// run and its message. The text a plugin reports is bounded when its result
// is parsed, so it always fits an Event. A message the engine does not
// bound, such as the message of a failed Pod, is cut to 1000 characters for
// the Event, because the API server caps it; the run itself keeps it whole.
func TestCheckRunCutsTheEventMessageOfALongOutcome(t *testing.T) {
	ctx := context.Background()

	// The summary of the plugin: at the bound and beyond it.
	for _, tc := range []struct {
		name string
		size int
	}{{"at the bound", engine.MaxSummaryBytes}, {"beyond the bound", 2500}} {
		t.Run(tc.name, func(t *testing.T) {
			line := `{"status":"Fail","summary":"` + strings.Repeat("x", tc.size) + `"}`
			run := started("ns", "a", "t", "w1", time.Minute, 1)
			pod := pluginPod(run, func(pod *corev1.Pod) { done(pod, corev1.PodSucceeded, 0) })
			c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run, pod)
			r := newRunReconciler(c, line, nil)

			reconcileOK(t, ctx, r, req("ns", "a"))
			got := requirePhase(t, ctx, c, client.ObjectKeyFromObject(run), v1alpha1.CheckRunFailed, engine.ReasonCheckFailed)
			want := engine.Truncate(strings.Repeat("x", tc.size), engine.MaxSummaryBytes)
			if got.Status.Message != want {
				t.Fatalf("the message of the run has %d characters, want the %d of a summary cut at %d bytes",
					len(got.Status.Message), len(want), engine.MaxSummaryBytes)
			}
			events := recorded(t, r.Recorder)
			if want := "Warning " + engine.ReasonCheckFailed + " " + want; len(events) != 1 || events[0] != want {
				t.Errorf("events = %q, want the single event with the whole message", events)
			}
		})
	}

	// The message of a failed Pod is not bounded by the engine.
	podMessage := "Evicted: " + strings.Repeat("x", 2500)
	run := started("ns", "b", "t", "w1", time.Minute, 1)
	pod := pluginPod(run, func(pod *corev1.Pod) {
		pod.Status.Phase = corev1.PodFailed
		pod.Status.Reason, pod.Status.Message = "Evicted", strings.Repeat("x", 2500)
	})
	c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run, pod)
	r := newRunReconciler(c, "", nil)

	reconcileOK(t, ctx, r, req("ns", "b"))
	got := requirePhase(t, ctx, c, client.ObjectKeyFromObject(run), v1alpha1.CheckRunError, engine.ReasonPodFailed)
	if got.Status.Message != podMessage {
		t.Fatalf("the message of the run has %d characters, want the whole Pod message of %d", len(got.Status.Message), len(podMessage))
	}
	want := "Warning " + engine.ReasonPodFailed + " " + podMessage[:1000] + "..."
	events := recorded(t, r.Recorder)
	if len(events) != 1 {
		t.Fatalf("events = %q, want the single event of the failed run", events)
	}
	if events[0] != want {
		t.Errorf("the event has %d characters and ends with %q, want %d characters ending with %q",
			len(events[0]), endOf(events[0]), len(want), endOf(want))
	}
}

// endOf returns the last characters of s for a message.
func endOf(s string) string {
	if len(s) > 12 {
		return s[len(s)-12:]
	}
	return s
}

// A NodeTest or Plugin that is deleted while one of its runs is active ends
// the run as an Error instead of leaving it Running.
func TestCheckRunFailsWhenItsTestOrPluginIsDeletedWhileRunning(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		gone    client.Object
		reason  string
		message string
	}{
		{
			name:    "NodeTest",
			gone:    &v1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{Name: "t", Namespace: "ns"}},
			reason:  engine.ReasonTestNotFound,
			message: `NodeTest "t" was deleted while the run was active`,
		},
		{
			name:    "Plugin",
			gone:    &v1alpha1.Plugin{ObjectMeta: metav1.ObjectMeta{Name: "echo", Namespace: "ns"}},
			reason:  engine.ReasonPluginNotFound,
			message: `Plugin "echo" was deleted while the run was active`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := started("ns", "a", "t", "w1", time.Minute, 1)
			c := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run, pluginPod(run, nil))
			r := newRunReconciler(c, passLine, nil)

			if err := c.Delete(ctx, tc.gone); err != nil {
				t.Fatalf("deleting the %s: %v", tc.name, err)
			}
			reconcileOK(t, ctx, r, req("ns", "a"))
			got := requirePhase(t, ctx, c, client.ObjectKeyFromObject(run), v1alpha1.CheckRunError, tc.reason)
			if !strings.Contains(got.Status.Message, tc.message) {
				t.Errorf("message = %q, want it to contain %q", got.Status.Message, tc.message)
			}
		})
	}
}

// ---- NodeHealthReconciler ----

// runOf returns a CheckRun of test on node named name whose status carries
// phase; mutate adjusts the run (its result, its reason) before it is
// stored. With FinishedTime set and a final phase the run is history the
// NodeHealth derives from.
func runOf(namespace, test, node, name string, at time.Time, phase v1alpha1.CheckRunPhase, mutate func(*v1alpha1.CheckRun)) *v1alpha1.CheckRun {
	run := &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec:       v1alpha1.CheckRunSpec{Test: test, Node: node},
		Status: v1alpha1.CheckRunStatus{
			Phase:        phase,
			FinishedTime: &metav1.Time{Time: at},
		},
	}
	if mutate != nil {
		mutate(run)
	}
	return run
}

// passedRun is a finished run whose plugin reported Pass.
func passedRun(namespace, test, node, name string, at time.Time) *v1alpha1.CheckRun {
	return runOf(namespace, test, node, name, at, v1alpha1.CheckRunSucceeded, func(run *v1alpha1.CheckRun) {
		run.Status.Result = &v1alpha1.PluginResult{Status: string(v1alpha1.VerdictPass), Summary: "ok"}
	})
}

// failedRun is a finished run whose plugin reported Fail. The default
// thresholds (failureThreshold 1) put the node in failing right away.
func failedRun(namespace, test, node, name string, at time.Time) *v1alpha1.CheckRun {
	return runOf(namespace, test, node, name, at, v1alpha1.CheckRunFailed, func(run *v1alpha1.CheckRun) {
		run.Status.Result = &v1alpha1.PluginResult{Status: string(v1alpha1.VerdictFail), Summary: "disk full"}
	})
}

// addRecoveryRun adds the passing run that ends a failure: it is created
// through c as the engine would leave it behind.
func addRecoveryRun(t *testing.T, ctx context.Context, c client.Client, test *v1alpha1.NodeTest, node, name string, at time.Time) {
	t.Helper()
	if err := c.Create(ctx, passedRun(test.Namespace, test.Name, node, name, at)); err != nil {
		t.Fatalf("creating the passing run of %s/%s: %v", test.Namespace, test.Name, err)
	}
}

// requireHealth fails unless the NodeHealth of the node has the health with
// the reason, and returns it.
func requireHealth(t *testing.T, ctx context.Context, c client.Client, node string, health v1alpha1.Health, reason string) *v1alpha1.NodeHealth {
	t.Helper()
	key := client.ObjectKey{Name: node}
	got := fetch(t, ctx, c, key, &v1alpha1.NodeHealth{})
	if got.Status.Health != health || got.Status.Reason != reason {
		t.Fatalf("NodeHealth %s is %s/%s (%s), want %s/%s", node, got.Status.Health, got.Status.Reason, got.Status.Message, health, reason)
	}
	return got
}

// requireTaints fails unless the node carries exactly the given taints.
func requireTaints(t *testing.T, ctx context.Context, c client.Client, node string, want ...corev1.Taint) {
	t.Helper()
	n := fetch(t, ctx, c, client.ObjectKey{Name: node}, &corev1.Node{})
	keys := make([]string, 0, len(want))
	for _, taint := range want {
		keys = append(keys, fmt.Sprintf("%s=%s:%s", taint.Key, taint.Value, taint.Effect))
	}
	slices.Sort(keys)
	if got := taintKeys(n); !slices.Equal(got, keys) {
		t.Errorf("the taints of node %s = %v, want %v", node, got, keys)
	}
}

// checks renders the checks of a NodeHealth for comparison.
func checks(health *v1alpha1.NodeHealth) []string {
	keys := make([]string, 0, len(health.Status.Checks))
	for _, check := range health.Status.Checks {
		keys = append(keys, fmt.Sprintf("%s/%s=%s failing=%t", check.Namespace, check.Name, check.Verdict, check.Failing))
	}
	return keys
}

func TestNodeHealthTaintFollowsTheFailure(t *testing.T) {
	ctx := context.Background()
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	n := node("n1", map[string]string{"team": "infra", "nodehealth.io/stale": "old"})
	n.Spec.Taints = []corev1.Taint{
		{Key: "dedicated", Value: "gpu", Effect: corev1.TaintEffectNoSchedule},
		{Key: "nodehealth.io/stale", Value: "old", Effect: corev1.TaintEffectNoExecute},
		{Key: "nodehealth.io/stale-more", Value: "old", Effect: corev1.TaintEffectPreferNoSchedule},
	}
	// The actions set no value and no effect: the defaults are the name of
	// the test and NoSchedule.
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.Actions.Taint = &v1alpha1.TaintAction{Key: "nodehealth.io/unhealthy"}
		test.Spec.Actions.Label = &v1alpha1.LabelAction{Key: "nodehealth.io/state"}
	})
	c, w := trackWrites(newClient(t, n, test, failedRun("ns", "t", "n1", "t.n1.r1", at)))
	r := newNodeHealthReconciler(c)
	key := req("", "n1")
	nodeKey := client.ObjectKey{Name: "n1"}
	foreign := corev1.Taint{Key: "dedicated", Value: "gpu", Effect: corev1.TaintEffectNoSchedule}
	ours := corev1.Taint{Key: "nodehealth.io/unhealthy", Value: "ns.t", Effect: corev1.TaintEffectNoSchedule}

	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)

	// The taint goes on with its defaults. What belongs to others stays, and
	// what the engine itself left behind earlier goes.
	requireTaints(t, ctx, c, "n1", foreign, ours)
	if labels := fetch(t, ctx, c, nodeKey, &corev1.Node{}).Labels; !maps.Equal(labels, map[string]string{
		"team": "infra", "nodehealth.io/state": engine.DefaultLabelValue,
	}) {
		t.Errorf("the labels of node n1 = %v, want the foreign one kept, the stale one gone and the action applied", labels)
	}
	health := requireHealth(t, ctx, c, "n1", v1alpha1.HealthUnhealthy, engine.ReasonFailingTests)
	if health.Status.Failing != 1 || len(health.Status.Checks) != 1 || !health.Status.Checks[0].Failing {
		t.Errorf("status = %+v, want one check and it failing", health.Status)
	}
	if owners := health.OwnerReferences; len(owners) != 1 || owners[0].Kind != "Node" || owners[0].Name != "n1" {
		t.Errorf("owner references = %+v, want the node, so that the object goes with it", owners)
	}
	if labels := health.Labels; labels[v1alpha1.LabelManaged] != "true" || labels[v1alpha1.LabelNode] != "n1" {
		t.Errorf("labels = %v, want the object marked as managed and tied to its node", labels)
	}
	// The kubelet view was taken before the patch that added the taint.
	if health.Status.Kubelet.Taints != 3 || !health.Status.Kubelet.Ready {
		t.Errorf("kubelet = %+v, want a ready node with the three taints it had before the patch", health.Status.Kubelet)
	}
	requireEvents(t, r.Recorder)

	// Nothing moved, so the node is not patched again. The kubelet view
	// catches up with the patch.
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	requireTaints(t, ctx, c, "n1", foreign, ours)
	if w.patch != 1 {
		t.Errorf("%d node patches for two reconciles of the same failure, want 1", w.patch)
	}
	if health := requireHealth(t, ctx, c, "n1", v1alpha1.HealthUnhealthy, engine.ReasonFailingTests); health.Status.Kubelet.Taints != 2 {
		t.Errorf("kubelet = %+v, want the two taints the node carries now", health.Status.Kubelet)
	}

	// The node recovers: the passing run ends the failure, the taint and the
	// label of the engine go, the rest stays.
	addRecoveryRun(t, ctx, c, test, "n1", "t.n1.r2", at.Add(time.Second))
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	requireTaints(t, ctx, c, "n1", foreign)
	if labels := fetch(t, ctx, c, nodeKey, &corev1.Node{}).Labels; !maps.Equal(labels, map[string]string{"team": "infra"}) {
		t.Errorf("the labels of node n1 = %v, want only the foreign one left", labels)
	}
	requireHealth(t, ctx, c, "n1", v1alpha1.HealthHealthy, engine.ReasonAllPassing)
	if w.patch != 2 {
		t.Errorf("%d node patches in all, want 2: one to apply the actions and one to remove them", w.patch)
	}
	requireEvents(t, r.Recorder, "Normal NodeHealthy AllTestsPassing: all 1 evaluated tests passing")
}

func TestNodeHealthCollapsesTaintsDeclaredBySeveralTests(t *testing.T) {
	ctx := context.Background()
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	taint := func(key string, mutate func(*v1alpha1.TaintAction)) *v1alpha1.TaintAction {
		action := &v1alpha1.TaintAction{Key: key}
		if mutate != nil {
			mutate(action)
		}
		return action
	}
	withTaint := func(test *v1alpha1.NodeTest, action *v1alpha1.TaintAction) {
		test.Spec.Actions.Taint = action
	}
	// a and b share a key and an effect with a value of their own, c uses
	// the same key with another effect, and d and e, in two namespaces,
	// share a key, an effect and a value.
	ta := newTest("ns", "a", func(test *v1alpha1.NodeTest) {
		withTaint(test, taint("nodehealth.io/unhealthy", nil))
		test.Spec.Actions.Label = &v1alpha1.LabelAction{Key: "nodehealth.io/down"}
	})
	tb := newTest("ns", "b", func(test *v1alpha1.NodeTest) {
		withTaint(test, taint("nodehealth.io/unhealthy", func(taint *v1alpha1.TaintAction) { taint.Value = "ns.b" }))
		test.Spec.Actions.Label = &v1alpha1.LabelAction{Key: "nodehealth.io/down"}
	})
	tc := newTest("ns", "c", func(test *v1alpha1.NodeTest) {
		withTaint(test, taint("nodehealth.io/unhealthy", func(taint *v1alpha1.TaintAction) { taint.Effect = "NoExecute" }))
	})
	td := newTest("ns", "d", func(test *v1alpha1.NodeTest) {
		withTaint(test, taint("nodehealth.io/other", func(taint *v1alpha1.TaintAction) { taint.Value = "shared" }))
	})
	te := newTest("other", "e", func(test *v1alpha1.NodeTest) {
		withTaint(test, taint("nodehealth.io/other", func(taint *v1alpha1.TaintAction) { taint.Value = "shared" }))
	})
	objects := make([]client.Object, 0, 11)
	objects = append(objects, node("n1", nil), ta, tb, tc, td, te)
	for _, test := range []*v1alpha1.NodeTest{ta, tb, tc, td, te} {
		objects = append(objects, failedRun(test.Namespace, test.Name, "n1", test.Name+".n1.r1", at))
	}
	cl, w := trackWrites(newClient(t, objects...))
	r := newNodeHealthReconciler(cl)
	key := req("", "n1")
	shared := corev1.Taint{Key: "nodehealth.io/other", Value: "shared", Effect: corev1.TaintEffectNoSchedule}
	evicting := corev1.Taint{Key: "nodehealth.io/unhealthy", Value: "ns.c", Effect: corev1.TaintEffectNoExecute}

	// Five tests fail on the node and declare four taints between them, of
	// which three differ in key or effect: that is what the node carries.
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	n := fetch(t, ctx, cl, client.ObjectKey{Name: "n1"}, &corev1.Node{})
	var scheduling *corev1.Taint
	for i := range n.Spec.Taints {
		if entry := &n.Spec.Taints[i]; entry.Key == "nodehealth.io/unhealthy" && entry.Effect == corev1.TaintEffectNoSchedule {
			scheduling = entry
		}
	}
	if scheduling == nil || (scheduling.Value != "ns.a" && scheduling.Value != "ns.b") {
		t.Fatalf("the taint a and b share = %+v, want a single one carrying the value of whichever was added first", scheduling)
	}
	requireTaints(t, ctx, cl, "n1", shared, evicting, *scheduling)
	if health := requireHealth(t, ctx, cl, "n1", v1alpha1.HealthUnhealthy, engine.ReasonFailingTests); health.Status.Failing != 5 || health.Status.Tests != 5 {
		t.Errorf("status = %+v, want five failing tests", health.Status)
	}
	if labels := n.Labels; labels["nodehealth.io/down"] != engine.DefaultLabelValue || len(labels) != 1 {
		t.Errorf("the labels of node n1 = %v, want the single label a and b share", labels)
	}

	// a and b recover: the taint they own goes. c still fails, so the same
	// key stays with the other effect, and d and e keep theirs.
	for _, test := range []*v1alpha1.NodeTest{ta, tb} {
		addRecoveryRun(t, ctx, cl, test, "n1", test.Name+".n1.r2", at.Add(time.Second))
	}
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	requireTaints(t, ctx, cl, "n1", shared, evicting)

	// The rest recovers: nothing of the engine is left on the node.
	for _, test := range []*v1alpha1.NodeTest{tc, td, te} {
		addRecoveryRun(t, ctx, cl, test, "n1", test.Name+".n1.r2", at.Add(time.Second))
	}
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	requireTaints(t, ctx, cl, "n1")
	if health := requireHealth(t, ctx, cl, "n1", v1alpha1.HealthHealthy, engine.ReasonAllPassing); health.Status.Passing != 5 {
		t.Errorf("status = %+v, want five passing tests", health.Status)
	}
	if w.patch != 3 {
		t.Errorf("%d node patches in all, want 3: apply, drop the taint of a and b, drop the rest", w.patch)
	}
}

func TestNodeHealthAnnouncesHealthChanges(t *testing.T) {
	ctx := context.Background()
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	a := newTest("ns", "a", nil)
	b := newTest("ns", "b", nil)
	c, w := trackWrites(newClient(t, node("n1", nil), a, b,
		passedRun("ns", "a", "n1", "a.n1.r1", at),
		passedRun("ns", "b", "n1", "b.n1.r1", at),
	))
	r := newNodeHealthReconciler(c)
	key := req("", "n1")

	// Healthy from the start: the object is created and nothing is announced.
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	requireHealth(t, ctx, c, "n1", v1alpha1.HealthHealthy, engine.ReasonAllPassing)
	requireEvents(t, r.Recorder)

	// b starts failing: the node is degraded, which is a warning.
	if err := c.Create(ctx, failedRun("ns", "b", "n1", "b.n1.r2", at.Add(time.Second))); err != nil {
		t.Fatalf("creating the failing run of b: %v", err)
	}
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	requireHealth(t, ctx, c, "n1", v1alpha1.HealthDegraded, engine.ReasonFailingTests)
	requireEvents(t, r.Recorder, "Warning NodeDegraded FailingTests: 1 passing, 1 failing, 0 erroring of 2 tests")

	// Nothing changed: no event and no status write.
	before := w.status
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	requireEvents(t, r.Recorder)
	if w.status != before {
		t.Errorf("%d status writes for an unchanged node, want %d", w.status, before)
	}

	// b passes again: back to healthy, which is good news.
	addRecoveryRun(t, ctx, c, b, "n1", "b.n1.r3", at.Add(2*time.Second))
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	requireHealth(t, ctx, c, "n1", v1alpha1.HealthHealthy, engine.ReasonAllPassing)
	requireEvents(t, r.Recorder, "Normal NodeHealthy AllTestsPassing: all 2 evaluated tests passing")
}

func TestNodeHealthAnnounceReportsEveryChangeOfHealth(t *testing.T) {
	health := func(to v1alpha1.Health) *v1alpha1.NodeHealth {
		return &v1alpha1.NodeHealth{Status: v1alpha1.NodeHealthStatus{Health: to, Reason: "SomeReason", Message: "what happened"}}
	}
	const explained = " SomeReason: what happened"
	for _, tc := range []struct {
		name      string
		from, to  v1alpha1.Health
		wantEvent string
	}{
		{"healthy to degraded", v1alpha1.HealthHealthy, v1alpha1.HealthDegraded, "Warning NodeDegraded" + explained},
		{"degraded to healthy", v1alpha1.HealthDegraded, v1alpha1.HealthHealthy, "Normal NodeHealthy" + explained},
		{"healthy to unhealthy", v1alpha1.HealthHealthy, v1alpha1.HealthUnhealthy, "Warning NodeUnhealthy" + explained},
		{"unhealthy to degraded", v1alpha1.HealthUnhealthy, v1alpha1.HealthDegraded, "Warning NodeDegraded" + explained},
		{"degraded to unhealthy", v1alpha1.HealthDegraded, v1alpha1.HealthUnhealthy, "Warning NodeUnhealthy" + explained},
		{"unknown to healthy", v1alpha1.HealthUnknown, v1alpha1.HealthHealthy, "Normal NodeHealthy" + explained},
		{"healthy to unknown", v1alpha1.HealthHealthy, v1alpha1.HealthUnknown, "Warning NodeUnknown" + explained},
		{"the same health", v1alpha1.HealthDegraded, v1alpha1.HealthDegraded, ""},
		{"the first observation", "", v1alpha1.HealthHealthy, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newNodeHealthReconciler(newClient(t))
			r.announce(health(tc.to), tc.from)
			if tc.wantEvent == "" {
				requireEvents(t, r.Recorder)
			} else {
				requireEvents(t, r.Recorder, tc.wantEvent)
			}
		})
	}

	// Without a recorder nothing is announced and nothing breaks.
	(&NodeHealthReconciler{}).announce(health(v1alpha1.HealthDegraded), v1alpha1.HealthHealthy)
}

func TestNodeHealthAggregatesTheTestsOfANode(t *testing.T) {
	ctx := context.Background()
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	z := newTest("ns-b", "z", nil)
	// y targets the one node, x the other: targeting comes from the spec.
	y := newTest("ns-a", "y", func(test *v1alpha1.NodeTest) {
		test.Spec.NodeSelector = map[string]string{"pool": "one"}
	})
	x := newTest("ns-a", "x", func(test *v1alpha1.NodeTest) {
		test.Spec.NodeSelector = map[string]string{"pool": "two"}
	})
	errored := runOf("ns-a", "y", "n1", "y.n1.r1", at, v1alpha1.CheckRunError, func(run *v1alpha1.CheckRun) {
		run.Status.Reason = engine.ReasonPodLost
	})
	c := newClient(t, node("n1", map[string]string{"pool": "one"}), node("n2", map[string]string{"pool": "two"}), x, y, z,
		passedRun("ns-b", "z", "n1", "z.n1.r1", at.Add(-time.Minute)),
		passedRun("ns-b", "z", "n2", "z.n2.r1", at.Add(-time.Minute)),
		errored,
		failedRun("ns-a", "x", "n2", "x.n2.r1", at),
	)
	r := newNodeHealthReconciler(c)

	expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, nil)
	health := requireHealth(t, ctx, c, "n1", v1alpha1.HealthDegraded, engine.ReasonTestErrors)
	// Only the tests that target the node are listed, by namespace and name.
	if got := checks(health); !slices.Equal(got, []string{"ns-a/y=Error failing=false", "ns-b/z=Pass failing=false"}) {
		t.Errorf("checks = %v, want only the tests of the node, ordered by namespace and name", got)
	}
	if health.Status.Tests != 2 || health.Status.Passing != 1 || health.Status.Errored != 1 || health.Status.Failing != 0 {
		t.Errorf("counts = %+v, want 2 tests: 1 passing and 1 erroring", health.Status)
	}
	if health.Status.LastEvaluatedTime == nil || !health.Status.LastEvaluatedTime.Time.Equal(at) {
		t.Errorf("last evaluated = %v, want the newest run of the node at %v", health.Status.LastEvaluatedTime, at)
	}
	if health.Status.Message != "1 passing, 0 failing, 1 erroring of 2 tests" {
		t.Errorf("message = %q", health.Status.Message)
	}
	// An error says nothing on its own, but next to a pass it degrades the node.
	requireGauge(t, "node_health", map[string]string{"node": "n1", "health": "Degraded"}, 1)

	expectReconcile(t, ctx, r, req("", "n2"), ctrl.Result{}, nil)
	health = requireHealth(t, ctx, c, "n2", v1alpha1.HealthDegraded, engine.ReasonFailingTests)
	if got := checks(health); !slices.Equal(got, []string{"ns-a/x=Fail failing=true", "ns-b/z=Pass failing=false"}) {
		t.Errorf("checks = %v, want only the tests of the node, ordered by namespace and name", got)
	}
	if health.Status.Tests != 2 || health.Status.Passing != 1 || health.Status.Failing != 1 || health.Status.Errored != 0 {
		t.Errorf("counts = %+v, want 2 tests: 1 passing and 1 failing", health.Status)
	}
}

func TestNodeHealthReportsANodeWhoseKubeletIsNotReady(t *testing.T) {
	ctx := context.Background()
	// The test on the node passes: the kubelet is what is wrong.
	c := newClient(t, node("n1", nil), newTest("ns", "t", nil),
		passedRun("ns", "t", "n1", "t.n1.r1", time.Now().Add(-time.Minute)))
	r := newNodeHealthReconciler(c)
	key := req("", "n1")
	setConditions := func(ready, pressure corev1.ConditionStatus) {
		t.Helper()
		n := fetch(t, ctx, c, client.ObjectKey{Name: "n1"}, &corev1.Node{})
		for i := range n.Status.Conditions {
			switch n.Status.Conditions[i].Type {
			case corev1.NodeReady:
				n.Status.Conditions[i].Status = ready
			case corev1.NodeMemoryPressure:
				n.Status.Conditions[i].Status = pressure
			}
		}
		// The conditions of a node live in its status subresource.
		if err := c.Status().Update(ctx, n); err != nil {
			t.Fatalf("updating the conditions of the node: %v", err)
		}
	}

	// Not ready is unhealthy whatever the tests say: it outranks them.
	setConditions(corev1.ConditionFalse, corev1.ConditionTrue)
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	health := requireHealth(t, ctx, c, "n1", v1alpha1.HealthUnhealthy, engine.ReasonNodeNotReady)
	if health.Status.Kubelet.Ready || health.Status.Passing != 1 || len(health.Status.Checks) != 1 || health.Status.Checks[0].Verdict != v1alpha1.VerdictPass {
		t.Errorf("status = %+v, want a node that is not ready although its test passes", health.Status)
	}
	// Every condition that is not healthy is spelled out; MemoryPressure
	// is the healthy one when it is False.
	if got := health.Status.Kubelet.Conditions; !slices.Equal(got, []string{"Ready=False", "MemoryPressure=True"}) {
		t.Errorf("kubelet conditions = %v, want the two that are not healthy", got)
	}
	if health.Status.Message != "the kubelet reports Ready=False" {
		t.Errorf("message = %q", health.Status.Message)
	}
	requireGauge(t, "node_health", map[string]string{"node": "n1", "health": "Unhealthy"}, 1)

	// The kubelet is back: the node is healthy again, and that is good news.
	setConditions(corev1.ConditionTrue, corev1.ConditionFalse)
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	health = requireHealth(t, ctx, c, "n1", v1alpha1.HealthHealthy, engine.ReasonAllPassing)
	if !health.Status.Kubelet.Ready || len(health.Status.Kubelet.Conditions) != 0 {
		t.Errorf("kubelet = %+v, want a ready node without a condition to report", health.Status.Kubelet)
	}
	requireEvents(t, r.Recorder, "Normal NodeHealthy AllTestsPassing: all 1 evaluated tests passing")
}

func TestNodeHealthDropsTheSeriesOfANodeThatIsGone(t *testing.T) {
	ctx := context.Background()
	series := map[string]string{"node": "vanished"}

	// Without a NodeHealth object there is nothing to remove, and that is fine.
	engine.SetNodeHealth("vanished", v1alpha1.HealthHealthy)
	requireGauge(t, "node_health", series, 1)
	r := newNodeHealthReconciler(newClient(t))
	expectReconcile(t, ctx, r, req("", "vanished"), ctrl.Result{}, nil)
	if _, ok := exportedGauge(t, "node_health", series); ok {
		t.Error("the node_health series of a deleted node is still exported")
	}

	// One that the garbage collector has not removed yet goes here.
	engine.SetNodeHealth("vanished", v1alpha1.HealthUnhealthy)
	c := newClient(t, &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: "vanished"}})
	r = newNodeHealthReconciler(c)
	expectReconcile(t, ctx, r, req("", "vanished"), ctrl.Result{}, nil)
	if err := c.Get(ctx, client.ObjectKey{Name: "vanished"}, &v1alpha1.NodeHealth{}); !apierrors.IsNotFound(err) {
		t.Errorf("getting the NodeHealth of a deleted node: %v, want it gone", err)
	}
	if _, ok := exportedGauge(t, "node_health", series); ok {
		t.Error("the node_health series of a deleted node is still exported")
	}
}

func TestNodeHealthReconcilerReturnsApiErrors(t *testing.T) {
	ctx := context.Background()
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	failing := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.Actions.Taint = &v1alpha1.TaintAction{Key: "nodehealth.io/unhealthy"}
	})
	cluster := func(objects ...client.Object) []client.Object {
		return append([]client.Object{node("n1", nil), failing, failedRun("ns", "t", "n1", "t.n1.r1", at)}, objects...)
	}
	failsOn := func(kind any) interceptor.Funcs {
		return interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if fmt.Sprintf("%T", obj) == fmt.Sprintf("%T", kind) {
					return errAPIDown
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		}
	}

	t.Run("listing the NodeTests fails", func(t *testing.T) {
		c := intercepting(newClient(t, cluster()...), interceptor.Funcs{
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				return errAPIDown
			},
		})
		r := newNodeHealthReconciler(c)
		expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, errAPIDown)
	})

	t.Run("reading the node fails", func(t *testing.T) {
		c := intercepting(newClient(t, cluster()...), failsOn(&corev1.Node{}))
		r := newNodeHealthReconciler(c)
		// A node that cannot be read is not a node that is gone: its
		// health is not dropped.
		engine.SetNodeHealth("n1", v1alpha1.HealthHealthy)
		expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, errAPIDown)
		requireGauge(t, "node_health", map[string]string{"node": "n1"}, 1)
	})

	t.Run("patching the node fails", func(t *testing.T) {
		c := intercepting(newClient(t, cluster()...), interceptor.Funcs{
			Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
				return errAPIDown
			},
		})
		r := newNodeHealthReconciler(c)
		expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, errAPIDown)
		// The taint was not applied, and no NodeHealth was written either.
		requireTaints(t, ctx, c, "n1")
		if err := c.Get(ctx, client.ObjectKey{Name: "n1"}, &v1alpha1.NodeHealth{}); !apierrors.IsNotFound(err) {
			t.Errorf("getting the NodeHealth after a failed patch: %v, want none", err)
		}
	})

	t.Run("reading the NodeHealth fails", func(t *testing.T) {
		existing := &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: "n1"}, Status: v1alpha1.NodeHealthStatus{Health: v1alpha1.HealthHealthy}}
		c := intercepting(newClient(t, cluster(existing)...), failsOn(&v1alpha1.NodeHealth{}))
		r := newNodeHealthReconciler(c)
		expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, errAPIDown)
	})

	t.Run("updating the status fails", func(t *testing.T) {
		existing := &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: "n1"}, Status: v1alpha1.NodeHealthStatus{Health: v1alpha1.HealthHealthy}}
		c := intercepting(newClient(t, cluster(existing)...), interceptor.Funcs{
			SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
				return errAPIDown
			},
		})
		r := newNodeHealthReconciler(c)
		expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, errAPIDown)
	})

	t.Run("a status conflict is requeued", func(t *testing.T) {
		existing := &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: "n1"}, Status: v1alpha1.NodeHealthStatus{Health: v1alpha1.HealthHealthy}}
		c := conflictOn(newClient(t, cluster(existing)...), "*v1alpha1.NodeHealth")
		r := newNodeHealthReconciler(c)

		// The status write loses the race and is asked for again; the
		// taint of the failure was applied before it.
		expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{RequeueAfter: time.Millisecond}, nil)
		requireTaints(t, ctx, c, "n1", corev1.Taint{Key: "nodehealth.io/unhealthy", Value: "ns.t", Effect: corev1.TaintEffectNoSchedule})
	})
}

// An action the engine refuses to apply, here a value that is not a label
// value, does not block the NodeHealth: the test counts as failing, the
// action is left off the node and the refusal is reported when the
// NodeHealth is created.
func TestNodeHealthReportsAnActionItRefusesToApply(t *testing.T) {
	ctx := context.Background()
	tooLong := strings.Repeat("x", 64)
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.Actions.Label = &v1alpha1.LabelAction{Key: "nodehealth.io/broken", Value: tooLong}
	})
	c := newClient(t, node("n1", nil), test, failedRun("ns", "t", "n1", "t.n1.r1", time.Now().Add(-time.Minute)))
	r := newNodeHealthReconciler(c)

	expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, nil)
	if health := fetch(t, ctx, c, client.ObjectKey{Name: "n1"}, &v1alpha1.NodeHealth{}); health.Status.Failing != 1 || health.Status.Tests != 1 {
		t.Errorf("status = %+v, want the test to count as failing", health.Status)
	}
	requireEvents(t, r.Recorder, `label nodehealth.io/broken has invalid value "`+tooLong+`"`)
	if n := fetch(t, ctx, c, client.ObjectKey{Name: "n1"}, &corev1.Node{}); len(n.Labels) != 0 {
		t.Errorf("the labels of node n1 = %v, want none: the refused action is not applied", n.Labels)
	}
}

// ---- NodeHealthReconciler: watches and mappings ----

// checkRunToNodeHealth maps every CheckRun of a node to the NodeHealth of
// that node, and nothing else to anything.
func TestCheckRunToNodeHealthMapsARunToItsNode(t *testing.T) {
	run := &v1alpha1.CheckRun{Spec: v1alpha1.CheckRunSpec{Node: "n1"}}
	if got := requestKeys(checkRunToNodeHealth(context.Background(), run)); !slices.Equal(got, []string{"/n1"}) {
		t.Errorf("checkRunToNodeHealth() = %v, want the NodeHealth of n1", got)
	}
	// A run without a node wakes nobody.
	if got := checkRunToNodeHealth(context.Background(), &v1alpha1.CheckRun{}); got != nil {
		t.Errorf("checkRunToNodeHealth() = %v for a run without a node, want nil", got)
	}
	// Neither does anything that is not a CheckRun.
	for _, other := range []client.Object{&v1alpha1.NodeTest{}, &corev1.Node{}} {
		if got := checkRunToNodeHealth(context.Background(), other); got != nil {
			t.Errorf("checkRunToNodeHealth(%T) = %v, want nil", other, got)
		}
	}
}

// A NodeTest update wakes the NodeHealths only when something the
// derivation reads moved: the spec, or the shape of the status report. A
// write that moves only verdicts, streaks or the summary is dropped - the
// run behind it woke the NodeHealth through the CheckRun watch.
func TestNodeTestUpdateRelevant(t *testing.T) {
	base := func() *v1alpha1.NodeTest {
		return &v1alpha1.NodeTest{
			ObjectMeta: metav1.ObjectMeta{Name: "t", Namespace: "ns", Generation: 1},
			Status: v1alpha1.NodeTestStatus{
				Nodes:       []v1alpha1.NodeState{{Name: "n1"}, {Name: "n2"}},
				NodesListed: 2,
			},
		}
	}
	old := base()
	for _, tc := range []struct {
		name string
		next *v1alpha1.NodeTest
		want bool
	}{
		{"the same status twice", base(), false},
		{"the generation moved", mutate(base(), func(next *v1alpha1.NodeTest) { next.Generation = 2 }), true},
		{"a name was added", mutate(base(), func(next *v1alpha1.NodeTest) {
			next.Status.Nodes = append(next.Status.Nodes, v1alpha1.NodeState{Name: "n3"})
			next.Status.NodesListed = 3
		}), true},
		{"a name was removed", mutate(base(), func(next *v1alpha1.NodeTest) {
			next.Status.Nodes = next.Status.Nodes[:1]
			next.Status.NodesListed = 1
		}), true},
		{"nodesOmitted moved", mutate(base(), func(next *v1alpha1.NodeTest) { next.Status.NodesOmitted = 2 }), true},
		{"nodesListed moved", mutate(base(), func(next *v1alpha1.NodeTest) { next.Status.NodesListed = 3 }), true},
		// A verdict that flips moves the entry to the front of the list
		// (failing nodes first) without changing who is listed: still no wake.
		{"only a verdict moved", mutate(base(), func(next *v1alpha1.NodeTest) {
			next.Status.Nodes = []v1alpha1.NodeState{
				{Name: "n1", Verdict: v1alpha1.VerdictFail, Failing: true},
				{Name: "n2", Verdict: v1alpha1.VerdictPass},
			}
		}), false},
		{"only a streak moved", mutate(base(), func(next *v1alpha1.NodeTest) {
			next.Status.Nodes[0].ConsecutiveFailures = 3
		}), false},
		{"only the summary moved", mutate(base(), func(next *v1alpha1.NodeTest) {
			next.Status.Nodes[0].Summary = "disk full"
		}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := nodeTestUpdateRelevant(old, tc.next); got != tc.want {
				t.Errorf("nodeTestUpdateRelevant() = %t, want %t", got, tc.want)
			}
		})
	}
}

// mutate returns obj with mutate applied to it, for test tables.
func mutate[T any](obj T, f func(T)) T {
	f(obj)
	return obj
}

// newTestQueue is a workqueue a watch test can drain.
func newTestQueue() workqueue.TypedRateLimitingInterface[reconcile.Request] {
	return workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
}

// drainQueue returns the names of the requests that are waiting on the queue.
func drainQueue(t *testing.T, q workqueue.TypedRateLimitingInterface[reconcile.Request]) []string {
	t.Helper()
	var got []string
	for q.Len() > 0 {
		item, shutdown := q.Get()
		if shutdown {
			t.Fatal("the queue shut down under the test")
		}
		got = append(got, item.Name)
		q.Done(item)
	}
	return got
}

// nodeTestEvents routes the NodeTest events to the NodeHealths: the listed
// nodes, and every NodeHealth when the status leaves nodes out.
func TestNodeTestEventsWakeTheNodeHealths(t *testing.T) {
	ctx := context.Background()
	objects := make([]client.Object, 0, 3)
	for _, name := range []string{"n1", "n2", "n3"} {
		objects = append(objects, &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: name}})
	}
	h := nodeTestEvents{Client: newClient(t, objects...)}
	newQueue := newTestQueue
	drain := drainQueue
	testWith := func(nodes []string, omitted int32) *v1alpha1.NodeTest {
		test := &v1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{Name: "t", Namespace: "ns"}}
		for _, name := range nodes {
			test.Status.Nodes = append(test.Status.Nodes, v1alpha1.NodeState{Name: name})
		}
		test.Status.NodesListed = int32(len(nodes))
		test.Status.NodesOmitted = omitted
		return test
	}

	t.Run("a create wakes the listed nodes", func(t *testing.T) {
		q := newQueue()
		h.Create(ctx, event.TypedCreateEvent[client.Object]{Object: testWith([]string{"n2", "n1"}, 0)}, q)
		if got := drain(t, q); !slices.Equal(got, []string{"n2", "n1"}) {
			t.Errorf("requests = %v, want the two listed NodeHealths", got)
		}
	})

	t.Run("a delete wakes the listed nodes", func(t *testing.T) {
		q := newQueue()
		h.Delete(ctx, event.TypedDeleteEvent[client.Object]{Object: testWith([]string{"n3"}, 0)}, q)
		if got := drain(t, q); !slices.Equal(got, []string{"n3"}) {
			t.Errorf("requests = %v, want the listed NodeHealth", got)
		}
	})

	t.Run("nodesOmitted above zero wakes every NodeHealth", func(t *testing.T) {
		q := newQueue()
		h.Create(ctx, event.TypedCreateEvent[client.Object]{Object: testWith([]string{"n2"}, 2)}, q)
		got := drain(t, q)
		slices.Sort(got)
		if !slices.Equal(got, []string{"n1", "n2", "n3"}) {
			t.Errorf("requests = %v, want every NodeHealth, with n2 once", got)
		}
	})

	t.Run("an irrelevant update wakes nobody", func(t *testing.T) {
		q := newQueue()
		old, next := testWith([]string{"n1"}, 0), testWith([]string{"n1"}, 0)
		next.Status.Nodes[0].Verdict = v1alpha1.VerdictPass
		h.Update(ctx, event.TypedUpdateEvent[client.Object]{ObjectOld: old, ObjectNew: next}, q)
		if got := drain(t, q); len(got) != 0 {
			t.Errorf("requests = %v, want none for a verdict-only write", got)
		}
	})

	t.Run("a relevant update wakes the old and the new listed nodes", func(t *testing.T) {
		q := newQueue()
		old, next := testWith([]string{"n1", "n2"}, 0), testWith([]string{"n1", "n3"}, 0)
		old.Generation, next.Generation = 1, 2
		h.Update(ctx, event.TypedUpdateEvent[client.Object]{ObjectOld: old, ObjectNew: next}, q)
		if got := drain(t, q); !slices.Equal(got, []string{"n1", "n2", "n3"}) {
			t.Errorf("requests = %v, want n1 once and the dropped and added nodes", got)
		}
	})

	t.Run("a relevant update with omitted nodes wakes every NodeHealth", func(t *testing.T) {
		q := newQueue()
		old, next := testWith([]string{"n1"}, 0), testWith([]string{"n1"}, 0)
		next.Status.NodesOmitted = 1
		h.Update(ctx, event.TypedUpdateEvent[client.Object]{ObjectOld: old, ObjectNew: next}, q)
		got := drain(t, q)
		slices.Sort(got)
		if !slices.Equal(got, []string{"n1", "n2", "n3"}) {
			t.Errorf("requests = %v, want every NodeHealth, with n1 once", got)
		}
	})

	t.Run("anything that is not a NodeTest is ignored", func(t *testing.T) {
		q := newQueue()
		other := event.TypedCreateEvent[client.Object]{Object: &corev1.ConfigMap{}}
		h.Create(ctx, other, q)
		h.Update(ctx, event.TypedUpdateEvent[client.Object]{ObjectOld: other.Object, ObjectNew: other.Object}, q)
		h.Delete(ctx, event.TypedDeleteEvent[client.Object]{Object: other.Object}, q)
		h.Generic(ctx, event.TypedGenericEvent[client.Object]{Object: other.Object}, q)
		if got := drain(t, q); len(got) != 0 {
			t.Errorf("requests = %v, want none for a ConfigMap", got)
		}
	})

	t.Run("a generic event is handled like a creation", func(t *testing.T) {
		q := newQueue()
		h.Generic(ctx, event.TypedGenericEvent[client.Object]{Object: testWith([]string{"n1"}, 0)}, q)
		if got := drain(t, q); !slices.Equal(got, []string{"n1"}) {
			t.Errorf("requests = %v, want the listed NodeHealth", got)
		}
	})
}

// The NodeHealth of a node that the capped status of a NodeTest leaves out
// still carries the test with its verdict and acts on the node: the state is
// derived from the runs of the node, not from the report (#90, #80).
func TestNodeHealthOfANodeTheStatusLeavesOut(t *testing.T) {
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
		test.Spec.Actions.Taint = &v1alpha1.TaintAction{Key: "nodehealth.io/unhealthy"}
	})
	// The status is the report of #88: at most engine.MaxStatusNodes entries,
	// the first 1000 targets by name, so n1000 and n1001 are left out.
	test.Status.Nodes = make([]v1alpha1.NodeState, 0, engine.MaxStatusNodes)
	for i := range engine.MaxStatusNodes {
		test.Status.Nodes = append(test.Status.Nodes, v1alpha1.NodeState{Name: name(i)})
	}
	test.Status.NodesListed = engine.MaxStatusNodes
	test.Status.NodesOmitted = targets - engine.MaxStatusNodes
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	objects = append(objects, test, passedRun("ns", "big", name(1001), "big.n1001.r1", at))
	c := newClient(t, objects...)
	r := newNodeHealthReconciler(c)

	// The NodeHealth of the omitted node carries the check of the test.
	expectReconcile(t, ctx, r, req("", name(1001)), ctrl.Result{}, nil)
	health := requireHealth(t, ctx, c, name(1001), v1alpha1.HealthHealthy, engine.ReasonAllPassing)
	if health.Status.Tests != 1 || health.Status.Passing != 1 || len(health.Status.Checks) != 1 {
		t.Fatalf("status = %+v, want the one test of the omitted node", health.Status)
	}
	if check := health.Status.Checks[0]; check.Namespace != "ns" || check.Name != "big" ||
		check.Verdict != v1alpha1.VerdictPass || check.Failing {
		t.Errorf("check = %+v, want the passing check of test big", check)
	}
	if lastRun := health.Status.Checks[0].LastRunTime; lastRun == nil || !lastRun.Time.Equal(at) {
		t.Errorf("lastRunTime = %v, want the finish time of the run (%v)", lastRun, at)
	}

	// A failing history puts the taint of the test on the node the report
	// left out.
	if err := c.Create(ctx, failedRun("ns", "big", name(1000), "big.n1000.r1", at.Add(time.Second))); err != nil {
		t.Fatalf("creating the failing run: %v", err)
	}
	expectReconcile(t, ctx, r, req("", name(1000)), ctrl.Result{}, nil)
	requireHealth(t, ctx, c, name(1000), v1alpha1.HealthUnhealthy, engine.ReasonFailingTests)
	requireTaints(t, ctx, c, name(1000), corev1.Taint{
		Key: "nodehealth.io/unhealthy", Value: "ns.big", Effect: corev1.TaintEffectNoSchedule,
	})
}

// A run of the same test name in another namespace belongs to another test:
// the history is grouped by namespace and name, and a stray run whose test
// does not exist changes nothing.
func TestNodeHealthIgnoresRunsOfAnotherNamespace(t *testing.T) {
	ctx := context.Background()
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	test := newTest("ns", "t", nil)
	c := newClient(t, node("n1", nil), test,
		failedRun("ns", "t", "n1", "t.n1.r1", at),
		passedRun("other", "t", "n1", "t.n1.stray", at.Add(time.Second)),
	)
	r := newNodeHealthReconciler(c)

	expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, nil)
	health := requireHealth(t, ctx, c, "n1", v1alpha1.HealthUnhealthy, engine.ReasonFailingTests)
	if health.Status.Tests != 1 || len(health.Status.Checks) != 1 {
		t.Fatalf("status = %+v, want exactly the check of ns/t", health.Status)
	}
	check := health.Status.Checks[0]
	if check.Namespace != "ns" || check.Name != "t" || check.Verdict != v1alpha1.VerdictFail || !check.Failing {
		t.Errorf("check = %+v, want ns/t failing: the passing run of other/t must not count", check)
	}
}

// The NodeHealth of a node the NodeTest stops targeting is reconciled away
// (issue #102): the update of the test wakes the nodes of the old and the new
// report, and the reconcile derives from the spec - the check of the test
// goes, and with it the taint and the label of its actions, while everything
// foreign on the node stays. An update that does not move the generation
// wakes nobody.
func TestNodeHealthOfANodeTheTestStopsTargeting(t *testing.T) {
	ctx := context.Background()
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	foreign := corev1.Taint{Key: "dedicated", Value: "gpu", Effect: corev1.TaintEffectNoSchedule}
	n := node("n1", map[string]string{"team": "infra", "pool": "one"})
	n.Spec.Taints = []corev1.Taint{foreign}
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.NodeSelector = map[string]string{"pool": "one"}
		test.Spec.Actions.Taint = &v1alpha1.TaintAction{Key: "nodehealth.io/unhealthy"}
		test.Spec.Actions.Label = &v1alpha1.LabelAction{Key: "nodehealth.io/state"}
	})
	test.Generation = 1
	// The report the manager would have written: the failing node first.
	test.Status.Nodes = []v1alpha1.NodeState{{Name: "n1", Verdict: v1alpha1.VerdictFail, Failing: true}}
	test.Status.NodesListed = 1
	c := newClient(t, n, test, failedRun("ns", "t", "n1", "t.n1.r1", at))
	r := newNodeHealthReconciler(c)

	// The failing test put its marks on the node and its check in the health.
	expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, nil)
	requireTaints(t, ctx, c, "n1", foreign,
		corev1.Taint{Key: "nodehealth.io/unhealthy", Value: "ns.t", Effect: corev1.TaintEffectNoSchedule})
	if labels := fetch(t, ctx, c, client.ObjectKey{Name: "n1"}, &corev1.Node{}).Labels; !hasLabels(labels, map[string]string{
		"team": "infra", "nodehealth.io/state": engine.DefaultLabelValue,
	}) {
		t.Errorf("the labels of node n1 = %v, want the foreign one kept and the action applied", labels)
	}
	if health := requireHealth(t, ctx, c, "n1", v1alpha1.HealthUnhealthy, engine.ReasonFailingTests); health.Status.Failing != 1 {
		t.Errorf("status = %+v, want the one check failing", health.Status)
	}

	// The test stops targeting the node: the generation moves, the manager
	// drops the node from its report, and the update wakes exactly the node
	// the old report listed.
	next := test.DeepCopy()
	next.Generation = 2
	next.Spec.NodeSelector = map[string]string{"pool": "two"}
	next.Status.Nodes = nil
	next.Status.NodesListed = 0
	if err := c.Update(ctx, next); err != nil {
		t.Fatalf("updating the spec of the test: %v", err)
	}
	q := newTestQueue()
	nodeTestEvents{Client: c}.Update(ctx, event.TypedUpdateEvent[client.Object]{ObjectOld: test, ObjectNew: next}, q)
	if got := drainQueue(t, q); !slices.Equal(got, []string{"n1"}) {
		t.Errorf("requests = %v, want only the node the old report listed", got)
	}

	// The reconcile of the node: the check of the test is gone, the health
	// reads no tests, and the engine's marks are lifted from the node while
	// the foreign ones stay.
	expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, nil)
	health := requireHealth(t, ctx, c, "n1", v1alpha1.HealthUnknown, engine.ReasonNoTests)
	if health.Status.Tests != 0 || health.Status.Failing != 0 || len(health.Status.Checks) != 0 {
		t.Errorf("status = %+v, want no check and no failing test", health.Status)
	}
	requireTaints(t, ctx, c, "n1", foreign)
	labels := fetch(t, ctx, c, client.ObjectKey{Name: "n1"}, &corev1.Node{}).Labels
	if _, still := labels["nodehealth.io/state"]; still {
		t.Errorf("the label of the engine survived the lost test: %v", labels)
	}
	if labels["team"] != "infra" || labels["pool"] != "one" {
		t.Errorf("the labels of node n1 = %v, want the foreign ones untouched", labels)
	}

	// A write that does not move the generation - a verdict-only status
	// update - wakes nobody.
	stale := next.DeepCopy()
	stale.Status.Nodes = []v1alpha1.NodeState{{Name: "n1", Verdict: v1alpha1.VerdictPass}}
	q = newTestQueue()
	nodeTestEvents{Client: c}.Update(ctx, event.TypedUpdateEvent[client.Object]{ObjectOld: next, ObjectNew: stale}, q)
	if got := drainQueue(t, q); len(got) != 0 {
		t.Errorf("requests = %v, want none for an update that did not move the generation", got)
	}
}

// A run that is not final, or final without a finishedTime, is not history:
// only what finished says something about the node (T11).
func TestNodeHealthIgnoresRunsThatAreNotHistory(t *testing.T) {
	ctx := context.Background()
	at := time.Now()
	test := newTest("ns", "t", nil)
	failed := failedRun("ns", "t", "n1", "t.n1.r1", at)
	failed.Status.FinishedTime = nil
	running := runOf("ns", "t", "n1", "t.n1.r2", at, v1alpha1.CheckRunRunning, nil)
	running.Status.FinishedTime = nil
	c := newClient(t, node("n1", nil), test, failed, running)
	r := newNodeHealthReconciler(c)

	expectReconcile(t, ctx, r, req("", "n1"), ctrl.Result{}, nil)
	health := requireHealth(t, ctx, c, "n1", v1alpha1.HealthUnknown, engine.ReasonNotEvaluated)
	if health.Status.Tests != 1 || len(health.Status.Checks) != 1 {
		t.Fatalf("status = %+v, want the check of the test without a verdict", health.Status)
	}
	check := health.Status.Checks[0]
	if check.Verdict != "" || check.Failing || check.LastRunTime != nil {
		t.Errorf("check = %+v, want no verdict: neither run is history", check)
	}
}

// A node no test targets reads as it always did: no check, no counts, even
// when a finished run of some test sits on it.
func TestNodeHealthOfANodeNoTestTargets(t *testing.T) {
	ctx := context.Background()
	test := newTest("ns", "t", func(test *v1alpha1.NodeTest) {
		test.Spec.ExcludeNodes = []string{"n9"}
	})
	c := newClient(t, node("n9", nil), test, passedRun("ns", "t", "n9", "t.n9.r1", time.Now().Add(-time.Minute)))
	r := newNodeHealthReconciler(c)

	expectReconcile(t, ctx, r, req("", "n9"), ctrl.Result{}, nil)
	health := requireHealth(t, ctx, c, "n9", v1alpha1.HealthUnknown, engine.ReasonNoTests)
	if health.Status.Tests != 0 || len(health.Status.Checks) != 0 || health.Status.Passing != 0 {
		t.Errorf("status = %+v, want no check: no test targets n9", health.Status)
	}
}

// ---- wiring ----

func TestSetupWithManagerWiresEveryController(t *testing.T) {
	// Controller names are unique per process in controller-runtime, so a
	// repeated run of this test within one process has to skip that check.
	skipNames := true
	// A manager is built but never started, so nothing talks to the API
	// server at this address: setting a controller up only registers it.
	mgr, err := ctrl.NewManager(&rest.Config{Host: "http://127.0.0.1:1"}, ctrl.Options{
		Scheme:                 testScheme(),
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             config.Controller{SkipNameValidation: &skipNames},
	})
	if err != nil {
		t.Fatalf("building a manager: %v", err)
	}

	runs := &CheckRunReconciler{
		Recorder:             record.NewFakeRecorder(16),
		MaxConcurrentRuns:    7,
		MaxConcurrentPerNode: 3,
	}
	if err := runs.SetupWithManager(mgr, 2); err != nil {
		t.Fatalf("setting up the CheckRun controller: %v", err)
	}
	// Without a LogReader of its own the controller reads the logs through
	// the Kubernetes API, and it publishes the limits it was given.
	if runs.LogReader == nil {
		t.Error("LogReader = nil after SetupWithManager, want the Kubernetes API")
	}
	requireGauge(t, "dispatch_capacity", map[string]string{"limit": "global"}, 7)
	requireGauge(t, "dispatch_capacity", map[string]string{"limit": "per_node"}, 3)

	for _, controller := range []struct {
		name  string
		setup func() error
	}{
		{"plugin", func() error { return (&PluginReconciler{Recorder: record.NewFakeRecorder(16)}).SetupWithManager(mgr) }},
		{"nodetest", func() error {
			return (&NodeTestReconciler{Recorder: record.NewFakeRecorder(16)}).SetupWithManager(mgr, 4)
		}},
		{"nodehealth", func() error {
			return (&NodeHealthReconciler{Recorder: record.NewFakeRecorder(16)}).SetupWithManager(mgr, 4)
		}},
	} {
		if err := controller.setup(); err != nil {
			t.Errorf("setting up the %s controller: %v", controller.name, err)
		}
	}
}

// The dispatcher runs at most one pass per cooldown. The first reconcile of a
// waiting run runs a pass and admits the run, the next reconcile inside the
// cooldown is throttled to the rest of it plus the offset of the run, the
// first reconcile after the cooldown runs the next pass and admits the run,
// and a pass that ran without admitting anything sends the run back with the
// 2 s tick.
func TestDispatchThrottlesThePassesToTheCooldown(t *testing.T) {
	ctx := context.Background()
	current := time.Now()
	run1 := &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: "ns"},
		Spec:       v1alpha1.CheckRunSpec{Test: "t", Node: "w1"},
	}
	c := newClient(t, node("w1", nil), node("w2", nil), echoPlugin("ns"), newTest("ns", "t", nil), run1)
	r := &CheckRunReconciler{
		Client:               c,
		Scheme:               testScheme(),
		Recorder:             record.NewFakeRecorder(64),
		MaxConcurrentRuns:    2,
		MaxConcurrentPerNode: 1,
		PodStartTimeout:      time.Minute,
		now:                  func() time.Time { return current },
	}
	// A run that was never written to has no phase at all, and the queue
	// counts that as Pending.
	queued := func(p v1alpha1.CheckRunPhase) bool { return p == "" || p == v1alpha1.CheckRunPending }

	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run1)})
	if err != nil {
		t.Fatalf("Reconcile(r1) error = %v", err)
	}
	if res.RequeueAfter != watchInterval {
		t.Errorf("Reconcile(r1) RequeueAfter = %s, want the %s tick", res.RequeueAfter, watchInterval)
	}
	var got v1alpha1.CheckRun
	if err := c.Get(ctx, client.ObjectKeyFromObject(run1), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != v1alpha1.CheckRunRunning {
		t.Fatalf("r1 is %s, want Running", got.Status.Phase)
	}

	// A second waiting run asks for a pass within the cooldown: throttled, it
	// is sent back for the rest of the cooldown plus its own offset, and no
	// pass runs for it.
	current = current.Add(100 * time.Millisecond)
	run2 := &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: "r2", Namespace: "ns"},
		Spec:       v1alpha1.CheckRunSpec{Test: "t", Node: "w2"},
	}
	if err := c.Create(ctx, run2); err != nil {
		t.Fatal(err)
	}
	res, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run2)})
	if err != nil {
		t.Fatalf("Reconcile(r2) error = %v", err)
	}
	if want := dispatchCooldown - 100*time.Millisecond + dispatchJitter("ns", "r2"); res.RequeueAfter != want {
		t.Errorf("throttled Reconcile(r2) RequeueAfter = %s, want %s", res.RequeueAfter, want)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(run2), &got); err != nil {
		t.Fatal(err)
	}
	if !queued(got.Status.Phase) {
		t.Errorf("r2 is %s, want still Pending", got.Status.Phase)
	}

	// After the cooldown the next reconcile runs the next pass, which admits
	// the run.
	current = current.Add(dispatchCooldown)
	res, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run2)})
	if err != nil {
		t.Fatalf("Reconcile(r2) after the cooldown error = %v", err)
	}
	if res.RequeueAfter != watchInterval {
		t.Errorf("Reconcile(r2) after the cooldown RequeueAfter = %s, want the %s tick", res.RequeueAfter, watchInterval)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(run2), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != v1alpha1.CheckRunRunning {
		t.Errorf("r2 is %s, want Running after the cooldown", got.Status.Phase)
	}

	// A third run asks for a pass after the cooldown: the pass runs, the run
	// does not fit into the budget, and it comes back with the 2 s tick.
	run3 := &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: "r3", Namespace: "ns"},
		Spec:       v1alpha1.CheckRunSpec{Test: "t", Node: "w1"},
	}
	if err := c.Create(ctx, run3); err != nil {
		t.Fatal(err)
	}
	current = current.Add(dispatchCooldown)
	res, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run3)})
	if err != nil {
		t.Fatalf("Reconcile(r3) error = %v", err)
	}
	if res.RequeueAfter != watchInterval {
		t.Errorf("Reconcile(r3) RequeueAfter = %s, want the %s tick", res.RequeueAfter, watchInterval)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(run3), &got); err != nil {
		t.Fatal(err)
	}
	if !queued(got.Status.Phase) {
		t.Errorf("r3 is %s, want still Pending", got.Status.Phase)
	}
}

// The offset of a waiting run is fixed: the same run is sent back for the
// same moment on every retry, an empty name is valid, twenty names produce
// offsets that differ, and no offset reaches the watch interval.
func TestDispatchJitter(t *testing.T) {
	if got, want := dispatchJitter("ns", "same"), dispatchJitter("ns", "same"); got != want {
		t.Fatalf("dispatchJitter is not deterministic: %s then %s", got, want)
	}
	for _, name := range []string{"", "r1"} {
		if got := dispatchJitter("ns", name); got < 0 || got >= watchInterval {
			t.Errorf("dispatchJitter(%q) = %s, want one in [0, %s)", name, got, watchInterval)
		}
	}
	if got := dispatchJitter("", ""); got < 0 || got >= watchInterval {
		t.Errorf("dispatchJitter of an empty namespace and name = %s, want one in [0, %s)", got, watchInterval)
	}

	offsets := map[time.Duration]bool{}
	for i := range 20 {
		offset := dispatchJitter("ns", fmt.Sprintf("run-%d", i))
		if offset < 0 || offset >= watchInterval {
			t.Fatalf("dispatchJitter(run-%d) = %s, want one in [0, %s)", i, offset, watchInterval)
		}
		offsets[offset] = true
	}
	if len(offsets) < 2 {
		t.Errorf("twenty names produced %d distinct offsets, want at least 2", len(offsets))
	}
}
