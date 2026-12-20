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
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cron "github.com/robfig/cron/v3"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// Condition types of a NodeTest.
const (
	// ConditionReady is False while the NodeTest cannot schedule runs.
	ConditionReady = "Ready"
	// ConditionExpectations is False when an expectation uses a metric the
	// Plugin does not declare.
	ConditionExpectations = "Expectations"
)

// Reason of the Ready condition.
const (
	ReasonReady            = "Ready"
	ReasonInvalidSchedule  = "InvalidSchedule"
	ReasonInvalidTrigger   = "InvalidTrigger"
	ReasonPluginNotFound   = "PluginNotFound"
	ReasonNoTargetNodes    = "NoTargetNodes"
	ReasonMetricsDeclared  = "MetricsDeclared"
	ReasonUndeclaredMetric = "UndeclaredMetric"
)

// NodeTestReconciler reconciles a NodeTest object. It schedules CheckRuns,
// derives the state of every target node from the run history and prunes
// that history.
type NodeTestReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=nodehealth.io,resources=nodetests,verbs=get;list;watch
// +kubebuilder:rbac:groups=nodehealth.io,resources=nodetests/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nodehealth.io,resources=checkruns,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=nodehealth.io,resources=plugins,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile is part of the main Kubernetes reconciliation loop.
func (r *NodeTestReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	result, err := r.reconcile(ctx, req)
	return requeueOnConflict(result, err)
}

// reconcile schedules whatever cron slot is due, handles a trigger
// annotation, recomputes the status from the CheckRuns and prunes old runs.
// It is level triggered: running it twice in a row changes nothing the second
// time.
func (r *NodeTestReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var test v1alpha1.NodeTest
	if err := r.Get(ctx, req.NamespacedName, &test); err != nil {
		if apierrors.IsNotFound(err) {
			engine.DeleteTest(req.Namespace, req.Name)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !test.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return ctrl.Result{}, err
	}
	var runs v1alpha1.CheckRunList
	if err := r.List(ctx, &runs, client.InNamespace(test.Namespace), client.MatchingFields{CheckRunTestIndex: test.Name}); err != nil {
		return ctrl.Result{}, err
	}
	plugin, found, err := r.plugin(ctx, &test)
	if err != nil {
		return ctrl.Result{}, err
	}

	settings := engine.SettingsOf(&test)
	targets := engine.SelectNodes(nodes.Items, &test.Spec)
	before := indexStates(test.Status.Nodes)

	status := *test.Status.DeepCopy()
	status.ObservedGeneration = test.Generation
	if found {
		// Report the version of the Plugin this reconcile read from the cache
		// of the manager. The dispatcher builds the Pod of a run from the same
		// cache, so a run created after this version is reported cannot pick up
		// the Plugin as it was before. A missing Plugin leaves the last value.
		status.ObservedPluginResourceVersion = plugin.ResourceVersion
	}

	now := time.Now()
	var requeue time.Duration
	var scheduleErr error
	sched, err := engine.ParseSchedule(test.Spec.Schedule, now)
	if err != nil {
		scheduleErr = err
		status.NextScheduleTime = nil
	} else {
		if slot, due := dueSlot(sched, &test, &status, now); due {
			created, err := r.createRuns(ctx, &test, targets, runs.Items, slot, v1alpha1.TriggerSchedule, "", nil)
			if err != nil {
				return ctrl.Result{}, err
			}
			// The runs of the slot count in the same write: the trigger below
			// is judged against the run of the slot through the concurrency
			// policy (issue #106), and status.active does not have to wait for
			// the create events to come back.
			runs.Items = append(runs.Items, created...)
			log.V(1).Info("Scheduled CheckRuns", "slot", slot.Format(time.RFC3339), "nodes", len(targets))
			status.LastScheduleTime = &metav1.Time{Time: slot}
		}
		status.NextScheduleTime = nil
		if !test.Spec.Suspend {
			next := engine.NextSlot(sched, scheduleBase(&test, &status))
			if !next.After(now) {
				// Missed slots were skipped (for example by startingDeadlineSeconds);
				// advance past now so NextScheduleTime points to a future slot.
				next = engine.NextSlot(sched, now)
			}
			status.NextScheduleTime = &metav1.Time{Time: next}
			requeue = clamp(next.Sub(now)+time.Second, time.Second, time.Hour)
		}
	}

	// The events of the reconcile are computed where their causes are
	// derived, and recorded once the status write below has made them
	// durable or no write was needed (issue #118): a conflict on the write
	// is a requeue, and the retry records them once, not twice.
	var events []nodeTestEvent

	// The trigger annotation fires a run on every target node; the nonce
	// makes run names deterministic, so a retried reconcile adds nothing. A
	// nonce longer than engine.MaxTriggerNonceBytes is refused before
	// anything is created: no run, status.lastTrigger stays as it was, and
	// the Ready condition says why (issue #128).
	var triggerErr error
	if nonce := test.Annotations[v1alpha1.AnnotationTrigger]; nonce != "" && nonce != status.LastTrigger {
		if len(nonce) > engine.MaxTriggerNonceBytes {
			triggerErr = fmt.Errorf("the %s annotation is %d bytes long, at most %d are taken",
				v1alpha1.AnnotationTrigger, len(nonce), engine.MaxTriggerNonceBytes)
			if !test.Spec.Actions.DisableEvents {
				// The refusal is recorded with the other events of the
				// reconcile, after the status write that carries it.
				events = append(events, nodeTestEvent{
					eventType: corev1.EventTypeWarning,
					reason:    "TriggerRejected",
					message:   truncateUTF8(triggerErr.Error(), 1000),
				})
			}
		} else {
			created, err := r.createRuns(ctx, &test, targets, runs.Items, now, v1alpha1.TriggerByEvent, nonce, func(node string) string {
				return engine.TriggerRunName(test.Name, node, nonce)
			})
			if err != nil {
				return ctrl.Result{}, err
			}
			status.LastTrigger = nonce
			log.Info("Triggered CheckRuns", "created", len(created), "nodes", len(targets))
			if !test.Spec.Actions.DisableEvents {
				// The count is the one of the attempt that will write the status:
				// after a conflict it can be 0, because the retry finds the runs of
				// its predecessor already created.
				events = append(events, nodeTestEvent{
					eventType: corev1.EventTypeNormal,
					reason:    "Triggered",
					message:   fmt.Sprintf("Created %d run(s) across %d target node(s) through the %s annotation", len(created), len(targets), v1alpha1.AnnotationTrigger),
				})
			}
		}
	}

	// The states of all target nodes drive the summary, the transition
	// events and the metrics; the status itself carries at most
	// engine.MaxStatusNodes of them (issue #80).
	states := nodeStates(targets, runs.Items, settings)
	status.Summary = engine.Summarize(states)
	status.Active = countActive(runs.Items)
	setConditions(&status, &test, found, plugin, targets, scheduleErr, triggerErr)

	listed, omitted := engine.TrimNodeStates(states)

	// The transitions are computed while test.Status is still the previous
	// status: the baseline is the nodes it listed, and omittedBefore is how
	// many of them it left out (issue #97). Recording waits for the status
	// write below (issue #118).
	if !test.Spec.Actions.DisableEvents {
		events = append(events, transitionsOf(before, listed, test.Status.NodesOmitted)...)
	}

	status.Nodes = listed
	status.NodesListed = int32(len(listed))
	status.NodesOmitted = int32(omitted)

	keep := engine.RetentionLimit(settings.HistoryLimit, settings.FailureThreshold, settings.SuccessThreshold)
	if err := r.prune(ctx, runs.Items, keep); err != nil {
		return ctrl.Result{}, err
	}

	if !apiequality.Semantic.DeepEqual(test.Status, status) {
		test.Status = status
		if err := r.Status().Update(ctx, &test); err != nil {
			return ctrl.Result{}, err
		}
	}
	// The events follow the write that made their cause durable: on a
	// conflict they were never recorded, and the retry records them once.
	r.record(&test, events)
	// The metrics registry is fed the full derivation, so the entries of the
	// nodes the status leaves out are kept too.
	reported := test
	reported.Status.Nodes = states
	engine.SetTestStates(&reported, reported.Spec.Plugin)
	return ctrl.Result{RequeueAfter: requeue}, nil
}

// dueSlot returns the cron slot that has to be scheduled now, if any.
func dueSlot(sched cron.Schedule, test *v1alpha1.NodeTest, status *v1alpha1.NodeTestStatus, now time.Time) (time.Time, bool) {
	if test.Spec.Suspend {
		return time.Time{}, false
	}
	if status.LastScheduleTime == nil && !test.Spec.DeferFirstRun {
		// A new test runs right away. A slot that was already missed serves
		// as the first run so that the schedule stays aligned.
		if slot, ok := engine.MissedSlot(sched, test.CreationTimestamp.Time, now); ok {
			return slot, true
		}
		return now, true
	}
	earliest := scheduleBase(test, status)
	if deadline := test.Spec.StartingDeadlineSeconds; deadline != nil && *deadline > 0 {
		if cutoff := now.Add(-time.Duration(*deadline) * time.Second); cutoff.After(earliest) {
			earliest = cutoff
		}
	}
	return engine.MissedSlot(sched, earliest, now)
}

// scheduleBase is the instant after which cron slots count as missed.
func scheduleBase(test *v1alpha1.NodeTest, status *v1alpha1.NodeTestStatus) time.Time {
	if status.LastScheduleTime != nil {
		return status.LastScheduleTime.Time
	}
	return test.CreationTimestamp.Time
}

func clamp(d, min, max time.Duration) time.Duration {
	if d < min {
		return min
	}
	if d > max {
		return max
	}
	return d
}

// createRuns creates one CheckRun per target node for slot. nameFor overrides
// the run name; nil means the name of a scheduled run. nonce is the trigger
// annotation the runs were fired with: it is stamped on every trigger run, so
// that the dispatcher can hold the name of a run created by hand against it
// (#31) even when the annotation on the NodeTest has moved on. runs are the
// runs of the test that already exist. The concurrency policy decides what
// happens when a node still has an active run. It returns the runs it created
// (the objects as they were created, their status the zero value: an empty
// phase counts as Pending through engine.IsActive), so the caller can judge a
// later step of the same reconcile against them; a run that already existed is
// in neither the result nor the count. The returned error is nil when every
// run either exists or was created.
func (r *NodeTestReconciler) createRuns(ctx context.Context, test *v1alpha1.NodeTest, targets []string, runs []v1alpha1.CheckRun, slot time.Time, trigger v1alpha1.Trigger, nonce string, nameFor func(string) string) ([]v1alpha1.CheckRun, error) {
	if nameFor == nil {
		nameFor = func(node string) string { return engine.RunName(test.Name, node, slot) }
	}
	// The nonce the run was made from. The annotation on the NodeTest holds
	// only the latest trigger; a run that waits in the queue outlives it.
	var annotations map[string]string
	if nonce != "" {
		annotations = map[string]string{v1alpha1.AnnotationTrigger: nonce}
	}
	active := map[string][]*v1alpha1.CheckRun{}
	for i := range runs {
		run := &runs[i]
		if engine.IsActive(run) {
			active[run.Spec.Node] = append(active[run.Spec.Node], run)
		}
	}

	var created []v1alpha1.CheckRun
	for _, node := range targets {
		name := nameFor(node)
		busy := false
		for _, existing := range active[node] {
			if existing.Name == name {
				// A retry of a slot whose run already exists: creating it
				// again is a no-op.
				continue
			}
			concurrency := engine.SettingsOf(test).Concurrency
			switch concurrency {
			case v1alpha1.ConcurrencyForbid:
				busy = true
			case v1alpha1.ConcurrencyReplace:
				if err := client.IgnoreNotFound(r.Delete(ctx, existing)); err != nil {
					return created, err
				}
			}
		}
		if busy {
			continue
		}

		run := &v1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: test.Namespace,
				Labels: map[string]string{
					v1alpha1.LabelManaged: "true",
					v1alpha1.LabelTest:    labelValue(test.Name),
					v1alpha1.LabelNode:    labelValue(node),
				},
				Annotations: annotations,
			},
			Spec: v1alpha1.CheckRunSpec{Test: test.Name, Node: node, Trigger: trigger},
		}
		if trigger == v1alpha1.TriggerSchedule {
			run.Spec.ScheduledTime = &metav1.Time{Time: slot}
		}
		// Deleting the test deletes its scheduled runs and, through them,
		// their Pods.
		if err := setControllerOwner(test, run, r.Scheme); err != nil {
			return created, err
		}
		if err := r.Create(ctx, run); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return created, err
			}
		} else {
			created = append(created, *run)
		}
	}
	return created, nil
}

// labelValue returns v when it is usable as a label value and "" otherwise.
func labelValue(v string) string {
	if len(validation.IsValidLabelValue(v)) > 0 {
		return ""
	}
	return v
}

// plugin returns the Plugin of a test and whether it exists.
func (r *NodeTestReconciler) plugin(ctx context.Context, test *v1alpha1.NodeTest) (*v1alpha1.Plugin, bool, error) {
	plugin := &v1alpha1.Plugin{}
	err := r.Get(ctx, types.NamespacedName{Namespace: test.Namespace, Name: test.Spec.Plugin}, plugin)
	if apierrors.IsNotFound(err) {
		return plugin, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return plugin, true, nil
}

// nodeStates derives the state of every target node from the finished runs.
func nodeStates(targets []string, runs []v1alpha1.CheckRun, settings engine.Settings) []v1alpha1.NodeState {
	history := map[string][]engine.RunView{}
	for i := range runs {
		run := &runs[i]
		view, finished := runViewOf(run)
		if !finished {
			continue
		}
		history[run.Spec.Node] = append(history[run.Spec.Node], view)
	}
	states := make([]v1alpha1.NodeState, 0, len(targets))
	for _, node := range targets {
		runsOfNode := history[node]
		engine.SortRuns(runsOfNode)
		state := engine.DeriveNodeState(runsOfNode, settings.FailureThreshold, settings.SuccessThreshold)
		state.Name = node
		states = append(states, state)
	}
	return states
}

func countActive(runs []v1alpha1.CheckRun) int32 {
	var active int32
	for i := range runs {
		if engine.IsActive(&runs[i]) {
			active++
		}
	}
	return active
}

func indexStates(states []v1alpha1.NodeState) map[string]v1alpha1.NodeState {
	index := make(map[string]v1alpha1.NodeState, len(states))
	for _, state := range states {
		index[state.Name] = state
	}
	return index
}

// setConditions fills the Ready and Expectations conditions. A triggerErr
// that is not nil is the refusal of an oversized trigger nonce; it is
// reported after an invalid schedule and before a missing Plugin.
func setConditions(status *v1alpha1.NodeTestStatus, test *v1alpha1.NodeTest, pluginFound bool, plugin *v1alpha1.Plugin, targets []string, scheduleErr error, triggerErr error) {
	ready := metav1.Condition{
		Type:               ConditionReady,
		Status:             metav1.ConditionTrue,
		Reason:             ReasonReady,
		Message:            "runs are scheduled",
		ObservedGeneration: test.Generation,
	}
	switch {
	case scheduleErr != nil:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, ReasonInvalidSchedule, scheduleErr.Error()
	case triggerErr != nil:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, ReasonInvalidTrigger, triggerErr.Error()
	case !pluginFound:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, ReasonPluginNotFound,
			"Plugin "+test.Spec.Plugin+" does not exist in namespace "+test.Namespace
	case len(targets) == 0:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, ReasonNoTargetNodes, "no node is targeted by the test"
	}
	meta.SetStatusCondition(&status.Conditions, ready)

	expectations := metav1.Condition{
		Type:               ConditionExpectations,
		Status:             metav1.ConditionTrue,
		Reason:             ReasonMetricsDeclared,
		Message:            "every expectation uses a declared metric",
		ObservedGeneration: test.Generation,
	}
	if pluginFound && len(plugin.Spec.Outputs) > 0 {
		// Only outputs of kind metric count as declared metrics, the kind the
		// CRD spells as its default: empty counts, "metric" counts, "detail"
		// does not, and a kind the CRD rejects does not count either.
		declared := map[string]bool{}
		details := map[string]bool{}
		for _, output := range plugin.Spec.Outputs {
			switch output.Kind {
			case "", "metric":
				declared[output.Name] = true
			case "detail":
				details[output.Name] = true
			}
		}
		var missing, asDetails []string
		for _, expectation := range test.Spec.Expect {
			if !declared[expectation.Metric] {
				missing = append(missing, expectation.Metric)
				if details[expectation.Metric] {
					asDetails = append(asDetails, expectation.Metric)
				}
			}
		}
		if len(missing) > 0 {
			expectations.Status, expectations.Reason = metav1.ConditionFalse, ReasonUndeclaredMetric
			if len(asDetails) > 0 {
				expectations.Message = "metrics not declared as metrics by Plugin " + plugin.Name + ": " + strings.Join(missing, ", ") +
					" (declared as details: " + strings.Join(asDetails, ", ") + ")"
			} else {
				expectations.Message = "metrics not declared by Plugin " + plugin.Name + ": " + strings.Join(missing, ", ")
			}
		}
	}
	meta.SetStatusCondition(&status.Conditions, expectations)
}

// nodeTestEvent is one event a reconcile owes: it is computed where its
// cause is derived and recorded after the status write that made the cause
// durable (issue #118), so that a conflict on the write cannot repeat it.
type nodeTestEvent struct {
	eventType string
	reason    string
	message   string
}

// transitionsOf returns the events for the nodes that started or stopped
// failing. The event message carries the plugin summary, so it is cut like
// every other.
//
// Only the nodes the status lists are walked: a node the cap leaves out
// records nothing, in either direction, so its events cannot repeat on every
// reconcile over the same failing history (issue #97). Its state still shows
// in status.summary and in the NodeHealth of the node.
//
// The baseline is the previous status. A node it listed keeps the usual
// rules. A node it did not list is a target that joined the test only when
// the previous status left nothing out (omittedBefore is zero): otherwise it
// may have been failing beyond the cap all along, and it records nothing.
func transitionsOf(before map[string]v1alpha1.NodeState, listed []v1alpha1.NodeState, omittedBefore int32) []nodeTestEvent {
	events := make([]nodeTestEvent, 0, len(listed))
	joined := omittedBefore == 0
	for _, state := range listed {
		old, had := before[state.Name]
		started := (had && !old.Failing) || (!had && joined)
		switch {
		case state.Failing && started:
			events = append(events, nodeTestEvent{
				eventType: corev1.EventTypeWarning,
				reason:    "NodeCheckFailed",
				message:   truncateUTF8("Node "+state.Name+" fails: "+describe(state), 1000),
			})
		case had && old.Failing && !state.Failing:
			events = append(events, nodeTestEvent{
				eventType: corev1.EventTypeNormal,
				reason:    "NodeRecovered",
				message:   truncateUTF8("Node "+state.Name+" passes again: "+describe(state), 1000),
			})
		}
	}
	return events
}

// record makes the Eventf calls of the events a reconcile computed. test is
// the object the events are attached to.
func (r *NodeTestReconciler) record(test *v1alpha1.NodeTest, events []nodeTestEvent) {
	for _, e := range events {
		r.Recorder.Eventf(test, e.eventType, e.reason, "%s", e.message)
	}
}

func describe(state v1alpha1.NodeState) string {
	text := state.Summary
	if state.Reason != "" {
		if text != "" {
			text += " (" + state.Reason + ")"
		} else {
			text = state.Reason
		}
	}
	if text == "" {
		text = "no verdict"
	}
	return text
}

// prune keeps the newest keep finished runs per node and deletes the rest.
// Their Pods go with them through the owner reference.
func (r *NodeTestReconciler) prune(ctx context.Context, runs []v1alpha1.CheckRun, keep int32) error {
	var finished []v1alpha1.CheckRun
	for i := range runs {
		if runs[i].Status.Phase.Final() {
			finished = append(finished, runs[i])
		}
	}
	slices.SortFunc(finished, func(a, b v1alpha1.CheckRun) int {
		if a.Status.FinishedTime != nil && b.Status.FinishedTime != nil {
			if c := b.Status.FinishedTime.Compare(a.Status.FinishedTime.Time); c != 0 {
				return c
			}
		}
		return cmp.Compare(b.Name, a.Name)
	})
	kept := map[string]int32{}
	for i := range finished {
		run := &finished[i]
		if kept[run.Spec.Node] < keep {
			kept[run.Spec.Node]++
			continue
		}
		if err := r.Delete(ctx, run); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

// SetupWithManager sets up the controller with the Manager. The NodeTest is
// reconciled when its runs, its Plugin or any Node changes, and again when
// the next cron slot is due.
func (r *NodeTestReconciler) SetupWithManager(mgr ctrl.Manager, concurrency int) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.NodeTest{}).
		Named("nodetest").
		Watches(&v1alpha1.CheckRun{}, handler.EnqueueRequestsFromMapFunc(runToTest),
			builder.WithPredicates(checkRunPhaseChanged())).
		Watches(&v1alpha1.Plugin{}, handler.EnqueueRequestsFromMapFunc(r.testsUsingPlugin),
			builder.WithPredicates(predicate.ResourceVersionChangedPredicate{})).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.allTests),
			builder.WithPredicates(nodeUpdatesOnly())).
		WithOptions(controller.Options{MaxConcurrentReconciles: concurrency}).
		Complete(r)
}

func runToTest(_ context.Context, obj client.Object) []reconcile.Request {
	run, ok := obj.(*v1alpha1.CheckRun)
	if !ok {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.Test}}}
}

func (r *NodeTestReconciler) testsUsingPlugin(ctx context.Context, plugin client.Object) []reconcile.Request {
	var tests v1alpha1.NodeTestList
	if err := r.List(ctx, &tests, client.InNamespace(plugin.GetNamespace()), client.MatchingFields{NodeTestPluginIndex: plugin.GetName()}); err != nil {
		return nil
	}
	return requestsFor(tests.Items)
}

func (r *NodeTestReconciler) allTests(ctx context.Context, _ client.Object) []reconcile.Request {
	var tests v1alpha1.NodeTestList
	if err := r.List(ctx, &tests); err != nil {
		return nil
	}
	return requestsFor(tests.Items)
}

func requestsFor(tests []v1alpha1.NodeTest) []reconcile.Request {
	requests := make([]reconcile.Request, 0, len(tests))
	for i := range tests {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&tests[i])})
	}
	return requests
}

// nodeUpdatesOnly is a predicate for Node watches that ignores updates which
// only move heartbeat timestamps, so that the periodic kubelet updates do not
// reconcile every NodeTest.
func nodeUpdatesOnly() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.TypedUpdateEvent[client.Object]) bool {
			oldNode, oldOK := e.ObjectOld.(*corev1.Node)
			newNode, newOK := e.ObjectNew.(*corev1.Node)
			if !oldOK || !newOK {
				return true
			}
			return nodeFingerprint(oldNode) != nodeFingerprint(newNode)
		},
	}
}

// nodeFingerprint is the part of a Node the engine reacts to: schedulability,
// taints, labels and the state of the conditions, without timestamps.
func nodeFingerprint(node *corev1.Node) string {
	var b strings.Builder
	fmt.Fprintf(&b, "unschedulable=%t;", node.Spec.Unschedulable)
	for _, taint := range node.Spec.Taints {
		fmt.Fprintf(&b, "taint=%s=%s:%s;", taint.Key, taint.Value, taint.Effect)
	}
	for _, label := range slices.Sorted(maps.Keys(node.Labels)) {
		fmt.Fprintf(&b, "label=%s=%s;", label, node.Labels[label])
	}
	for _, condition := range node.Status.Conditions {
		fmt.Fprintf(&b, "condition=%s:%s;", condition.Type, condition.Status)
	}
	return b.String()
}
