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
	"hash/fnv"
	"io"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// Tunables of the executor that are not exposed as flags.
const (
	// watchInterval is how often an active run is looked at again, so that
	// timeouts and stuck Pods are noticed without waiting for an event.
	watchInterval = 2 * time.Second
	// podGrace is added to the test timeout before the engine gives up on a
	// Pod the kubelet has not stopped yet.
	podGrace = 15 * time.Second
	// logGrace is how long the engine keeps retrying to read the output of a
	// finished Pod before it records the run as an error.
	logGrace = 30 * time.Second
	// maxLogBytes is how much of the Pod output is read.
	maxLogBytes = 1 << 20
	// logTailBytes is how much of the output is kept on the CheckRun.
	logTailBytes = 4096
	// maxPodAttempts is how many Pods the engine creates for one run before
	// it gives up.
	maxPodAttempts = 3
	// dispatchCooldown is the minimum time between two dispatch passes. Every
	// waiting run would run a pass on each of its 2 s ticks, and each pass
	// looks at every waiting run of the cluster, so a deep queue would pay
	// for its length many times over. Two passes a second keep a slot that
	// frees refilled quickly enough without that.
	dispatchCooldown = 500 * time.Millisecond
)

// CheckRunReconciler reconciles a CheckRun object. It is both the queue
// dispatcher, which moves Pending runs to Running while capacity lasts, and
// the executor, which launches the plugin Pod of a Running run and records
// the outcome.
type CheckRunReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder

	// APIReader reads straight from the API server, without the informer
	// cache. The dispatcher uses it to confirm a miss of the cache before the
	// miss counts as a deletion: a run is refused as TestNotFound,
	// PluginNotFound or NodeNotTargeted only when the API server does not
	// have the object either. The executor uses the same confirming read
	// (getConfirmed) for the NodeTest and the Plugin of a Running run (#137):
	// the dispatch that made the run Running may have confirmed the object
	// with the API server alone, and the cache can still miss it. A nil
	// reader behaves as before (the cache decides), so a reconciler built
	// without one keeps working and does not panic.
	APIReader client.Reader

	// MaxConcurrentRuns limits the runs that are Running at the same time
	// across all NodeTests. Zero means unlimited.
	MaxConcurrentRuns int
	// MaxConcurrentPerNode limits the runs that are Running at the same time
	// on one node. Zero means unlimited.
	MaxConcurrentPerNode int
	// PodStartTimeout is how long a plugin Pod may take to start its
	// container before the run fails as stuck.
	PodStartTimeout time.Duration
	// KeepFailedPods leaves the plugin Pod of runs that did not succeed in
	// place for debugging.
	KeepFailedPods bool
	// ManualTargetsOnly ends a run created by hand whose node is not a
	// target of its NodeTest, instead of running the Plugin there. It is
	// the manager flag --manual-runs-targets-only.
	ManualTargetsOnly bool
	// LogReader reads the output of a plugin Pod. It defaults to the
	// Kubernetes API and is replaced in unit tests.
	LogReader func(ctx context.Context, namespace, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error)

	// now is the clock of the dispatcher. A nil clock is the wall clock;
	// tests replace it to drive the cooldown deterministically.
	now func() time.Time

	// dispatchMu serializes dispatch and guards lastPass, so parallel
	// reconciles cannot admit more runs than the concurrency limits while
	// informer cache updates lag behind, and cannot run two passes inside the
	// cooldown.
	dispatchMu       sync.Mutex
	admittedInFlight map[types.NamespacedName]struct{}
	lastPass         time.Time
}

// +kubebuilder:rbac:groups=nodehealth.io,resources=checkruns,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=nodehealth.io,resources=checkruns/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nodehealth.io,resources=nodetests,verbs=get;list;watch
// +kubebuilder:rbac:groups=nodehealth.io,resources=plugins,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile is part of the main Kubernetes reconciliation loop.
func (r *CheckRunReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	result, err := r.reconcile(ctx, req)
	return requeueOnConflict(result, err)
}

// reconcile gives a Pending run a chance to be dispatched, looks after the
// Pod of a Running run and gives a final run without a controller owner its
// adoption once more.
func (r *CheckRunReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var run v1alpha1.CheckRun
	if err := r.Get(ctx, req.NamespacedName, &run); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !run.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	if run.Status.Phase.Final() {
		// The status write that made the run final woke this reconcile; it is
		// the last chance to give the run its NodeTest as owner, so that the
		// run is deleted together with the test.
		if err := r.adoptFinal(ctx, &run); err != nil {
			return ctrl.Result{}, err
		}
		// The same pass is the net under the immediate cleanup: a run that
		// was finished by a path that never looked at its Pod loses the Pod
		// here.
		if err := r.cleanupFinalPod(ctx, &run); err != nil {
			return ctrl.Result{}, err
		}
		// The two lists of refreshActive come from the informer cache, which
		// lags behind the status write that made the run final (T8): a
		// refresh taken in the reconcile that wrote the status reads the
		// past, and the gauge would keep counting this run as active. Repeat
		// until the cache stopped listing the run; that is the moment the
		// picture is right. A list that failed published nothing and reports
		// the run as gone, which ends the loop here.
		if r.refreshActive(ctx, req.NamespacedName) {
			return ctrl.Result{RequeueAfter: watchInterval}, nil
		}
		return ctrl.Result{}, nil
	}

	if run.Status.Phase != v1alpha1.CheckRunRunning {
		admitted, wait, err := r.dispatch(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		// Work on the object the dispatcher updated: reading it back from the
		// informer cache could still return the version from before the
		// status write.
		started, ok := admitted[req.NamespacedName]
		if !ok {
			if wait > 0 {
				// The pass was throttled by the cooldown. Come back when the
				// next one may run, with a fixed offset per run so that the
				// waiting runs, all throttled to the same instant, do not
				// arrive as one burst.
				return ctrl.Result{RequeueAfter: wait + dispatchJitter(run.Namespace, run.Name)}, nil
			}
			// Still queued, or failed while being dispatched. Come back with
			// the next tick.
			return ctrl.Result{RequeueAfter: watchInterval}, nil
		}
		run = *started
		log.V(1).Info("Dispatched CheckRun", "queueDuration", run.Status.QueueDuration.Duration.String())
	}

	if err := r.execute(ctx, &run); err != nil {
		if errors.Is(err, errLogsNotReady) {
			// A failed read of the logs inside the grace is a poll, not a
			// reconcile error: an error would send the key through the
			// exponential backoff of the queue, away from the 2 s tick, and
			// the run would hold a slot long past the grace (#104).
			log.Info("Waiting for the logs of the plugin Pod", "checkRun", run.Name, "error", err)
			return ctrl.Result{RequeueAfter: watchInterval}, nil
		}
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: watchInterval}, nil
}

// dispatch moves Pending runs to Running while the concurrency limits allow
// it and returns the keys of the runs it dispatched, together with the time
// the caller has to wait for the next pass: zero once a pass ran, the rest of
// the cooldown while a pass is throttled. Pending runs that can never be
// dispatched, because their NodeTest or Plugin is gone, because their params
// can never reach a plugin, or because refuseUntargeted turns them down, fail
// right away instead of waiting for capacity. Every refusal goes through
// refuse, which writes it before the owner patch. The map holds the runs that
// were dispatched, with their updated status.
//
// At most one pass runs per dispatchCooldown, whatever the number of waiting
// runs asks for passes: a pass that started after less than the cooldown
// returns at once with the remaining time and no list at all, and a pass that
// runs sets lastPass to the time it started, so a slow pass is followed at
// once by the next and a fast one not earlier than the cooldown later.
func (r *CheckRunReconciler) dispatch(ctx context.Context) (map[types.NamespacedName]*v1alpha1.CheckRun, time.Duration, error) {
	r.dispatchMu.Lock()
	defer r.dispatchMu.Unlock()

	start := r.clock()
	if rest := dispatchCooldown - start.Sub(r.lastPass); rest > 0 {
		return nil, rest, nil
	}
	r.lastPass = start
	admitted, err := r.dispatchPass(ctx)
	engine.ObserveDispatchPass(r.clock().Sub(start).Seconds())
	return admitted, 0, err
}

// clock reads the reconciler's clock. A nil clock is the wall clock.
func (r *CheckRunReconciler) clock() time.Time {
	if r.now == nil {
		return time.Now()
	}
	return r.now()
}

// dispatchJitter returns a fixed offset for one waiting run: FNV-1a over its
// namespace and name, modulo the watch interval. A throttled pass sends every
// waiting run back at the same instant; the offset spreads the requeues over
// the interval that follows, so the next pass sees the runs one by one
// instead of as one burst. The offset is a pure function of the run, so a
// retried reconcile waits for the same moment.
func dispatchJitter(namespace, name string) time.Duration {
	h := fnv.New32a()
	_, _ = h.Write([]byte(namespace))
	_, _ = h.Write([]byte(name))
	return time.Duration(h.Sum32()%uint32(watchInterval/time.Millisecond)) * time.Millisecond
}

// dispatchPass is one pass of the dispatcher, under the cooldown and the
// mutex of dispatch.
func (r *CheckRunReconciler) dispatchPass(ctx context.Context) (map[types.NamespacedName]*v1alpha1.CheckRun, error) {

	var pending, running v1alpha1.CheckRunList
	if err := r.List(ctx, &pending, client.MatchingFields{CheckRunPhaseIndex: string(v1alpha1.CheckRunPending)}); err != nil {
		return nil, err
	}
	if err := r.List(ctx, &running, client.MatchingFields{CheckRunPhaseIndex: string(v1alpha1.CheckRunRunning)}); err != nil {
		return nil, err
	}
	engine.SetActive(len(pending.Items), len(running.Items))

	tests := map[types.NamespacedName]*v1alpha1.NodeTest{}
	plugins := map[types.NamespacedName]*v1alpha1.Plugin{}

	// Track runs admitted in a previous dispatch whose status update may not
	// yet have reached the informer cache as Running.
	pendingKeys := make(map[types.NamespacedName]bool, len(pending.Items))
	for i := range pending.Items {
		pendingKeys[client.ObjectKeyFromObject(&pending.Items[i])] = true
	}
	inFlight := make(map[types.NamespacedName]*v1alpha1.CheckRun)
	for i := range pending.Items {
		run := &pending.Items[i]
		key := client.ObjectKeyFromObject(run)
		if _, tracked := r.admittedInFlight[key]; tracked {
			inFlight[key] = run
		}
	}
	for key := range r.admittedInFlight {
		if !pendingKeys[key] {
			delete(r.admittedInFlight, key)
		}
	}

	budget := engine.NewBudget(r.MaxConcurrentRuns, r.MaxConcurrentPerNode)
	for i := range running.Items {
		run := &running.Items[i]
		if !engine.IsActive(run) {
			continue
		}
		if _, already := inFlight[client.ObjectKeyFromObject(run)]; already {
			continue
		}
		test, err := r.lookupTest(ctx, run, tests)
		if err != nil {
			return nil, err
		}
		limit := int32(0)
		if test != nil {
			limit = engine.SettingsOf(test).MaxConcurrent
		}
		budget.Add(run, limit)
	}
	for _, run := range inFlight {
		test, err := r.lookupTest(ctx, run, tests)
		if err != nil {
			return nil, err
		}
		limit := int32(0)
		if test != nil {
			limit = engine.SettingsOf(test).MaxConcurrent
		}
		budget.Add(run, limit)
	}

	admitted := map[types.NamespacedName]*v1alpha1.CheckRun{}
	candidates, err := r.candidatesOf(ctx, pending.Items, inFlight, tests, plugins)
	if err != nil {
		return nil, err
	}
	engine.SortPending(candidates)

	for _, candidate := range candidates {
		run := candidate.Run
		if !budget.Fits(run, candidate.MaxConcurrent) {
			continue
		}
		test := tests[types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.Test}]
		plugin := plugins[types.NamespacedName{Namespace: run.Namespace, Name: test.Spec.Plugin}]
		if err := r.start(ctx, run, test, plugin); err != nil {
			logWriteFailure(ctx, err, "Could not dispatch CheckRun", run.Name)
			continue
		}
		budget.Reserve(run, candidate.MaxConcurrent)
		key := client.ObjectKeyFromObject(run)
		if r.admittedInFlight == nil {
			r.admittedInFlight = map[types.NamespacedName]struct{}{}
		}
		r.admittedInFlight[key] = struct{}{}
		admitted[key] = run
	}
	return admitted, nil
}

// candidatesOf decides about every Pending run of a dispatch pass. A run that
// can never be dispatched is refused here — its NodeTest is gone, its node is
// not a target of the test, its shape is not one the engine makes, its Plugin
// is gone or its params can never reach a plugin — and the others are adopted
// and returned as candidates for the capacity check. tests and plugins are
// the caches of the pass: the lookups fill them, and the admission loop of
// dispatch reads the same entries back.
func (r *CheckRunReconciler) candidatesOf(ctx context.Context, pending []v1alpha1.CheckRun, inFlight map[types.NamespacedName]*v1alpha1.CheckRun, tests map[types.NamespacedName]*v1alpha1.NodeTest, plugins map[types.NamespacedName]*v1alpha1.Plugin) ([]engine.Candidate, error) {
	log := logf.FromContext(ctx)
	candidates := make([]engine.Candidate, 0, len(pending))
	for i := range pending {
		run := &pending[i]
		if !engine.IsActive(run) {
			continue
		}
		if _, already := inFlight[client.ObjectKeyFromObject(run)]; already {
			continue
		}
		test, err := r.lookupTest(ctx, run, tests)
		if err != nil {
			return nil, err
		}
		if test == nil {
			log.Error(nil, "NodeTest of pending CheckRun is gone", "checkRun", run.Name, "nodeTest", run.Spec.Test)
			if err := r.finish(ctx, run, v1alpha1.CheckRunError, engine.ReasonTestNotFound,
				fmt.Sprintf("NodeTest %q was deleted before the run was dispatched", run.Spec.Test)); err != nil {
				logWriteFailure(ctx, err, "Could not refuse the CheckRun", run.Name)
			}
			continue
		}
		held, err := r.refuseUntargeted(ctx, run, test)
		if err != nil {
			return nil, err
		}
		if held {
			continue
		}
		if r.refuseNotEngineMade(ctx, run, test) {
			continue
		}
		plugin, err := r.lookupPlugin(ctx, run.Namespace, test.Spec.Plugin, plugins)
		if err != nil {
			return nil, err
		}
		if r.refuseUndispatchable(ctx, run, test, plugin) {
			continue
		}
		// Best effort: without it the run only outlives its NodeTest.
		r.adopt(ctx, run, test)
		settings := engine.SettingsOf(test)
		candidates = append(candidates, engine.Candidate{Run: run, Priority: settings.Priority, MaxConcurrent: settings.MaxConcurrent})
	}
	return candidates, nil
}

// getConfirmed reads obj at key, first from the informer cache. A NotFound
// of the cache is confirmed with one read through the APIReader before it
// counts as a deletion: the cache lags behind the API server (T8), and a run
// whose NodeTest, Plugin or Node is still on its way into the cache must not
// be refused for the miss. The error returned is NotFound only when the API
// server said so too (or when there is no APIReader, in which case the cache
// decides, as it always has).
func (r *CheckRunReconciler) getConfirmed(ctx context.Context, key types.NamespacedName, obj client.Object) error {
	err := r.Get(ctx, key, obj)
	if apierrors.IsNotFound(err) && r.APIReader != nil {
		err = r.APIReader.Get(ctx, key, obj)
	}
	return err
}

// lookupPlugin returns the Plugin of a test, or nil when it does not exist:
// a miss of the informer cache is confirmed with the API server before it
// counts as one, and an object only the API server has is used for this pass
// and put into the cache of the pass.
func (r *CheckRunReconciler) lookupPlugin(ctx context.Context, namespace, name string, cache map[types.NamespacedName]*v1alpha1.Plugin) (*v1alpha1.Plugin, error) {
	key := types.NamespacedName{Namespace: namespace, Name: name}
	if plugin, ok := cache[key]; ok {
		return plugin, nil
	}
	plugin := &v1alpha1.Plugin{}
	err := r.getConfirmed(ctx, key, plugin)
	if apierrors.IsNotFound(err) {
		cache[key] = nil
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	cache[key] = plugin
	return plugin, nil
}

// lookupTest returns the NodeTest of a run, or nil when it does not exist:
// a miss of the informer cache is confirmed with the API server before it
// counts as one, and an object only the API server has is used for this pass
// and put into the cache of the pass.
func (r *CheckRunReconciler) lookupTest(ctx context.Context, run *v1alpha1.CheckRun, cache map[types.NamespacedName]*v1alpha1.NodeTest) (*v1alpha1.NodeTest, error) {
	key := types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.Test}
	if test, ok := cache[key]; ok {
		return test, nil
	}
	test := &v1alpha1.NodeTest{}
	err := r.getConfirmed(ctx, key, test)
	if apierrors.IsNotFound(err) {
		cache[key] = nil
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	cache[key] = test
	return test, nil
}

// start moves a run out of the queue.
func (r *CheckRunReconciler) start(ctx context.Context, run *v1alpha1.CheckRun, test *v1alpha1.NodeTest, plugin *v1alpha1.Plugin) error {
	settings := engine.SettingsOf(test)
	now := time.Now()
	waited := now.Sub(run.CreationTimestamp.Time)
	priority := settings.Priority

	run.Status.Phase = v1alpha1.CheckRunRunning
	run.Status.StartedTime = &metav1.Time{Time: now}
	run.Status.QueueDuration = &metav1.Duration{Duration: waited}
	run.Status.Plugin = plugin.Name
	run.Status.Image = plugin.Spec.Pod.Image
	run.Status.Priority = &priority
	if err := r.Status().Update(ctx, run); err != nil {
		return err
	}
	engine.ObserveDispatch(run, waited.Seconds())
	return nil
}

// adopt makes the NodeTest the controller owner of a run that has none. Runs
// the engine schedules get their owner at creation; a run created by hand
// does not, so it would outlive its NodeTest and count as history for a test
// created later under the same name. A run another controller owns is left
// to it. The patch is best effort: when it fails the error is logged and the
// run goes on all the same; while the run is active, the executor repeats
// the patch on every pass, and once the run is final, adoptFinal does.
func (r *CheckRunReconciler) adopt(ctx context.Context, run *v1alpha1.CheckRun, test *v1alpha1.NodeTest) {
	if metav1.GetControllerOf(run) != nil {
		return
	}
	if err := r.setOwner(ctx, run, test); err != nil {
		logf.FromContext(ctx).Error(err, "Could not make the NodeTest the owner of the CheckRun", "checkRun", run.Name, "nodeTest", test.Name)
	}
}

// adoptFinal makes the NodeTest the controller owner of a final run that has
// none and returns the error of the patch. A final run is never active, so
// the executor never looks at it again; the reconcile that the status write
// of the refusal or of the outcome woke is the last chance, and a failed
// patch is retried with the backoff of the controller — a conflict requeues
// at once (requeueOnConflict). A run whose NodeTest is gone can never be
// adopted: the miss of the cache is confirmed with the API server first
// (getConfirmed), and only a NotFound of both ends the pass without a write
// and without an error, because a retry could never succeed. The same goes
// for a run that ended Error/TestNotFound (#109): it is the history of no
// NodeTest, so adopting it would hand it to whichever test carries the name
// later, for the garbage collector to delete it with that test. The status
// of the run is never touched here.
func (r *CheckRunReconciler) adoptFinal(ctx context.Context, run *v1alpha1.CheckRun) error {
	if metav1.GetControllerOf(run) != nil {
		return nil
	}
	// Before the NodeTest is read: no patch and no error, a retry could never
	// make the run right.
	if run.Status.Phase == v1alpha1.CheckRunError && run.Status.Reason == engine.ReasonTestNotFound {
		return nil
	}
	test := &v1alpha1.NodeTest{}
	err := r.getConfirmed(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.Test}, test)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return r.setOwner(ctx, run, test)
}

// cleanupFinalPod is the net under the immediate Pod cleanup of the executor:
// every status write that makes a run final wakes this reconcile once more,
// and a run that was finished by a path that never looked at its Pod — a
// refusal at dispatch, PluginNotFound, TestNotFound, LogsUnavailable, a delete
// that failed — loses the Pod here. For a final run that is not being deleted,
// when the run succeeded or failed Pods are not kept, the Pod is read by its
// deterministic name; one that exists and is not already going away is
// deleted. A read or a delete that failed with anything but NotFound is
// returned, so the reconcile is retried with the backoff of the controller —
// that is the retry of a failed delete. A kept Pod (KeepFailedPods with a run
// that did not succeed) is never read and never touched. The status of the run
// is never written here.
func (r *CheckRunReconciler) cleanupFinalPod(ctx context.Context, run *v1alpha1.CheckRun) error {
	if !run.DeletionTimestamp.IsZero() {
		return nil
	}
	if run.Status.Phase != v1alpha1.CheckRunSucceeded && r.KeepFailedPods {
		return nil
	}
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: run.Namespace, Name: engine.PodName(run.UID, run.Namespace, run.Name)}
	if err := r.Get(ctx, key, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if !pod.DeletionTimestamp.IsZero() {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, pod))
}

// setControllerOwner makes owner the controller owner of object with
// blockOwnerDeletion false, everywhere the engine sets a controller
// reference. The default of controllerutil.SetControllerReference sets the
// field to true, and under the OwnerReferencesPermissionEnforcement admission
// plugin (on by default on OpenShift) writing such an owner reference demands
// the update verb on the finalizers subresource of the owner, which the
// generated role does not grant: the create of a scheduled run, the adoption
// patch and the create of the plugin Pod would all be Forbidden. This engine
// has no finalizer and never deletes in the foreground, so the field buys
// nothing here; the garbage collector still removes a run with its NodeTest
// and a Pod with its run.
func setControllerOwner(owner, object metav1.Object, scheme *runtime.Scheme) error {
	return controllerutil.SetControllerReference(owner, object, scheme, controllerutil.WithBlockOwnerDeletion(false))
}

// setOwner patches the NodeTest in as the controller owner of the run.
func (r *CheckRunReconciler) setOwner(ctx context.Context, run *v1alpha1.CheckRun, test *v1alpha1.NodeTest) error {
	patched := run.DeepCopy()
	if err := setControllerOwner(test, patched, r.Scheme); err != nil {
		return err
	}
	if err := r.Patch(ctx, patched, client.MergeFrom(run)); err != nil {
		return err
	}
	// The status write that follows must carry the version of this patch.
	run.OwnerReferences = patched.OwnerReferences
	run.ResourceVersion = patched.ResourceVersion
	return nil
}

// refuse ends a pending run at dispatch as Error with the reason. Whether
// the write got through or not, the run is out of this pass: a run whose
// refusal could not be recorded stays Pending and is refused on its next
// tick, so it is never a candidate here.
//
// The refusal is written before the run gets its NodeTest as owner. The
// informer cache lags behind the writes, so a later pass may still list the
// run as Pending. That copy carries the version from before the refusal, and
// its write ends in a conflict instead of a second refusal with a second
// event; an owner patch first would hand the copy the current version (#30).
// A refused run is a record of its NodeTest all the same: once the refusal
// is in, the run is adopted, so it is deleted together with the test.
func (r *CheckRunReconciler) refuse(ctx context.Context, run *v1alpha1.CheckRun, test *v1alpha1.NodeTest, reason, message string) {
	if err := r.finish(ctx, run, v1alpha1.CheckRunError, reason, message); err != nil {
		logWriteFailure(ctx, err, "Could not refuse the CheckRun", run.Name)
		return
	}
	r.adopt(ctx, run, test)
}

// refuseUntargeted ends a run created by hand whose node its NodeTest does
// not target and reports whether the run is out of this dispatch pass: it
// was refused, or the refusal could not be recorded and it waits for its
// next tick. Either way it is never a candidate and never takes capacity.
// Nothing happens while ManualTargetsOnly is off, and runs the engine
// scheduled itself are not checked: they come from the target list.
//
// The node is read from the informer cache, and a miss of the cache is
// confirmed with the API server before the node counts as unknown: the note
// "(the engine does not know the node)" is written only when the API server
// says NotFound too. The returned error kept the engine from deciding, that
// is the node could not be read.
func (r *CheckRunReconciler) refuseUntargeted(ctx context.Context, run *v1alpha1.CheckRun, test *v1alpha1.NodeTest) (bool, error) {
	if !r.ManualTargetsOnly || engine.TriggerOf(run) != v1alpha1.TriggerManual {
		return false, nil
	}
	node := &corev1.Node{}
	err := r.getConfirmed(ctx, types.NamespacedName{Name: run.Spec.Node}, node)
	note := ""
	switch {
	case apierrors.IsNotFound(err):
		note = " (the engine does not know the node)"
	case err != nil:
		return false, err
	case engine.Targets(node, &test.Spec):
		return false, nil
	}
	message := fmt.Sprintf("Node %q is not a target of NodeTest %q%s, so the manual run was refused", run.Spec.Node, test.Name, note)
	r.refuse(ctx, run, test, engine.ReasonNodeNotTargeted, message)
	return true, nil
}

// refuseUndispatchable ends a pending run that can never be dispatched, no
// matter how free the queue is: the Plugin of its NodeTest does not exist,
// or the params of the test are not a JSON object. It reports whether the
// run is out of this pass, which is the case as soon as it was refused or
// its refusal could not be recorded yet. Like every refusal at dispatch, the
// write goes through refuse, before the owner patch.
func (r *CheckRunReconciler) refuseUndispatchable(ctx context.Context, run *v1alpha1.CheckRun, test *v1alpha1.NodeTest, plugin *v1alpha1.Plugin) bool {
	if plugin == nil {
		logf.FromContext(ctx).Error(nil, "Plugin of pending CheckRun is gone", "checkRun", run.Name, "plugin", test.Spec.Plugin)
		r.refuse(ctx, run, test, engine.ReasonPluginNotFound,
			fmt.Sprintf("Plugin %q of NodeTest %q does not exist", test.Spec.Plugin, run.Spec.Test))
		return true
	}
	// Params that are not a JSON object can never reach a plugin.
	if _, err := engine.BuildInput(run, test, plugin, time.Now()); err != nil {
		r.refuse(ctx, run, test, engine.ReasonInvalidParams, err.Error())
		return true
	}
	return false
}

// refuseNotEngineMade ends a run that claims a trigger the engine uses but is
// not shaped like a run the engine makes: a scheduled run without the slot it
// was named from, a trigger run whose nonce is longer than the cap the engine
// takes, or any run whose name is not what the engine would have
// computed from its spec and, for a trigger run, from the nonce it stamps on
// the runs it makes (#31). It only runs when --manual-runs-targets-only is
// on; manual runs are the business of refuseUntargeted. A run that carries no
// trigger at all counts as a manual run (engine.TriggerOf applies the default
// the API server would have), so refuseUntargeted judges it, never this one.
func (r *CheckRunReconciler) refuseNotEngineMade(ctx context.Context, run *v1alpha1.CheckRun, test *v1alpha1.NodeTest) bool {
	if !r.ManualTargetsOnly || engine.TriggerOf(run) == v1alpha1.TriggerManual {
		return false
	}
	name, ok := engine.NameOfEngineRun(run.Spec, run.Annotations)
	if ok && name == run.Name {
		return false
	}
	// Every message names the NodeTest and the node, the way the refusal of
	// an untargeted run does: an event is read without its object.
	switch {
	case !ok && engine.TriggerOf(run) == v1alpha1.TriggerSchedule:
		// A scheduled run without the slot it belongs to: the engine names a
		// scheduled run from its slot and nothing else.
		r.refuse(ctx, run, test, engine.ReasonNotEngineMade,
			fmt.Sprintf("NodeTest %q on node %q: CheckRun claims trigger %q without a scheduledTime, and the engine names a scheduled run from the slot it belongs to",
				test.Name, run.Spec.Node, engine.TriggerOf(run)))
		return true
	case !ok && engine.TriggerOf(run) == v1alpha1.TriggerByEvent && len(run.Annotations[v1alpha1.AnnotationTrigger]) > engine.MaxTriggerNonceBytes:
		// A trigger run whose nonce is longer than the cap: the engine
		// refuses such a nonce in the NodeTest and fires no run of it, so a
		// run that carries one was not made by the engine.
		r.refuse(ctx, run, test, engine.ReasonNotEngineMade,
			fmt.Sprintf("NodeTest %q on node %q: the nonce under the %s annotation is longer than engine.MaxTriggerNonceBytes (%d), and the engine does not make a run of it",
				test.Name, run.Spec.Node, v1alpha1.AnnotationTrigger, engine.MaxTriggerNonceBytes))
		return true
	case !ok && engine.TriggerOf(run) == v1alpha1.TriggerByEvent:
		// A trigger run without the nonce: the engine stamps the nonce of
		// the trigger on every run it makes.
		r.refuse(ctx, run, test, engine.ReasonNotEngineMade,
			fmt.Sprintf("NodeTest %q on node %q: CheckRun claims trigger %q without the nonce annotation, and the engine stamps the nonce of the trigger on every run it makes",
				test.Name, run.Spec.Node, engine.TriggerOf(run)))
		return true
	}
	r.refuse(ctx, run, test, engine.ReasonNotEngineMade,
		fmt.Sprintf("NodeTest %q on node %q: CheckRun claims trigger %q, but the engine would have named it %q",
			test.Name, run.Spec.Node, engine.TriggerOf(run), name))
	return true
}

// logWriteFailure reports an error of a status write made during a dispatch
// pass. Such a run stays Pending and is looked at again on its next tick. A
// conflict is not reported: the informer cache lags behind the writes, so a
// run that was just started or refused may be listed as Pending once more,
// and the stale write is all that is left of it.
func logWriteFailure(ctx context.Context, err error, what, name string) {
	if !apierrors.IsConflict(err) {
		logf.FromContext(ctx).Error(err, what, "checkRun", name)
	}
}

// execute drives the plugin Pod of a Running run.
func (r *CheckRunReconciler) execute(ctx context.Context, run *v1alpha1.CheckRun) error {
	// The NodeTest and the Plugin are read through the same confirming read
	// as at dispatch (#137): the dispatch that made the run Running may have
	// confirmed the object with the API server alone, and the cache still
	// misses it when this pass reads it again. Only a NotFound of both counts
	// as a deletion and ends the run.
	test := &v1alpha1.NodeTest{}
	err := r.getConfirmed(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.Test}, test)
	if apierrors.IsNotFound(err) {
		return r.finish(ctx, run, v1alpha1.CheckRunError, engine.ReasonTestNotFound,
			fmt.Sprintf("NodeTest %q was deleted while the run was active", run.Spec.Test))
	}
	if err != nil {
		return err
	}
	// A run whose owner patch failed at dispatch gets another chance on
	// every pass while it is active.
	r.adopt(ctx, run, test)
	plugin := &v1alpha1.Plugin{}
	err = r.getConfirmed(ctx, types.NamespacedName{Namespace: run.Namespace, Name: test.Spec.Plugin}, plugin)
	if apierrors.IsNotFound(err) {
		return r.finish(ctx, run, v1alpha1.CheckRunError, engine.ReasonPluginNotFound,
			fmt.Sprintf("Plugin %q was deleted while the run was active", test.Spec.Plugin))
	}
	if err != nil {
		return err
	}
	settings := engine.SettingsOf(test)

	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: run.Namespace, Name: engine.PodName(run.UID, run.Namespace, run.Name)}
	err = r.Get(ctx, key, pod)
	switch {
	case apierrors.IsNotFound(err):
		return r.ensurePod(ctx, run, test, plugin, settings)
	case err != nil:
		return err
	}

	// The deadline is judged before anything else is decided about the Pod: a
	// Pod that is being deleted — a drain, an eviction, a manual delete — can
	// stay in Terminating indefinitely, and a run that waited for it past the
	// deadline would hold its queue slot forever (#103).
	elapsed := time.Since(startedAt(run))
	if !pod.DeletionTimestamp.IsZero() {
		if elapsed > settings.Timeout+podGrace {
			if err := r.finish(ctx, run, v1alpha1.CheckRunTimedOut, engine.ReasonDeadlineExceeded,
				fmt.Sprintf("the plugin Pod is being deleted and did not go away within %s", settings.Timeout)); err != nil {
				return err
			}
			return r.cleanupFailedPod(ctx, pod)
		}
		// Inside the deadline the Pod is waited for: once it is gone it is
		// recreated (ensurePod, PodLost after three attempts). PodStuck and
		// the fatal waiting reasons do not apply — the Pod is not stuck, it is
		// on its way out — and the next Pod is judged by them.
		return nil
	}

	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return r.collect(ctx, run, test, pod)
	}

	if reason := engine.FatalWaitingReason(pod); reason != "" {
		if err := r.finish(ctx, run, v1alpha1.CheckRunError, reason, waitingMessage(pod)); err != nil {
			return err
		}
		return r.cleanupFailedPod(ctx, pod)
	}
	if elapsed > settings.Timeout+podGrace {
		if err := r.finish(ctx, run, v1alpha1.CheckRunTimedOut, engine.ReasonDeadlineExceeded,
			fmt.Sprintf("the plugin Pod did not finish within %s", settings.Timeout)); err != nil {
			return err
		}
		return r.cleanupFailedPod(ctx, pod)
	}
	if pod.Status.Phase != corev1.PodRunning && elapsed > r.PodStartTimeout {
		if err := r.finish(ctx, run, v1alpha1.CheckRunError, engine.ReasonPodStuck,
			fmt.Sprintf("the plugin Pod did not start within %s: %s", r.PodStartTimeout, waitingMessage(pod))); err != nil {
			return err
		}
		return r.cleanupFailedPod(ctx, pod)
	}
	return nil
}

func startedAt(run *v1alpha1.CheckRun) time.Time {
	if run.Status.StartedTime != nil {
		return run.Status.StartedTime.Time
	}
	return run.CreationTimestamp.Time
}

func (r *CheckRunReconciler) cleanupFailedPod(ctx context.Context, pod *corev1.Pod) error {
	if r.KeepFailedPods {
		return nil
	}
	return r.deletePod(ctx, pod)
}

// ensurePod creates the plugin Pod of a run that does not have one yet.
func (r *CheckRunReconciler) ensurePod(ctx context.Context, run *v1alpha1.CheckRun, test *v1alpha1.NodeTest, plugin *v1alpha1.Plugin, settings engine.Settings) error {
	if elapsed := time.Since(startedAt(run)); elapsed > settings.Timeout+podGrace {
		return r.finish(ctx, run, v1alpha1.CheckRunTimedOut, engine.ReasonDeadlineExceeded,
			fmt.Sprintf("the plugin Pod is gone and %s passed", settings.Timeout))
	}
	if run.Status.Attempts >= maxPodAttempts {
		return r.finish(ctx, run, v1alpha1.CheckRunError, engine.ReasonPodLost,
			fmt.Sprintf("the plugin Pod disappeared %d times", run.Status.Attempts))
	}
	input, err := engine.BuildInput(run, test, plugin, time.Now().Add(settings.Timeout))
	if err != nil {
		return r.finish(ctx, run, v1alpha1.CheckRunError, engine.ReasonInvalidParams, err.Error())
	}
	pod, err := engine.BuildPod(run, test, plugin, input, settings.Timeout)
	if err != nil {
		return err
	}
	if err := setControllerOwner(run, pod, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, pod); err != nil && !apierrors.IsAlreadyExists(err) {
		if apierrors.IsInvalid(err) || apierrors.IsForbidden(err) || apierrors.IsBadRequest(err) {
			return r.finish(ctx, run, v1alpha1.CheckRunError, engine.ReasonPodRejected,
				fmt.Sprintf("the API server rejected the plugin Pod: %v", err))
		}
		return err
	}
	run.Status.Attempts++
	return r.Status().Update(ctx, run)
}

// errLogsNotReady marks a failed read of the logs of a finished Pod inside
// the grace period: the kubelet has not produced them yet. It is a poll, not
// a reconcile error — an error would send the key through the exponential
// backoff of the queue instead of the 2 s tick, and the run would hold a slot
// long past the grace (#104). reconcile turns it into a requeue on the watch
// interval; past the grace collect ends the run as Error/LogsUnavailable, so
// the grace stays a bound.
var errLogsNotReady = errors.New("the logs of the plugin Pod are not ready yet")

// collect reads the output of a finished plugin Pod and records the outcome.
func (r *CheckRunReconciler) collect(ctx context.Context, run *v1alpha1.CheckRun, test *v1alpha1.NodeTest, pod *corev1.Pod) error {
	output, err := r.readLogs(ctx, pod)
	if err != nil {
		if time.Since(startedAt(run)) > engine.SettingsOf(test).Timeout+logGrace {
			return r.finish(ctx, run, v1alpha1.CheckRunError, engine.ReasonLogsUnavailable, err.Error())
		}
		// The kubelet may not have the logs ready yet; poll again on the next
		// tick, wrapped so the reconcile can tell it from a real failure.
		return fmt.Errorf("%w: %w", errLogsNotReady, err)
	}
	outcome := engine.Outcome{Output: output, PodReason: pod.Status.Reason, PodMessage: pod.Status.Message}
	if terminated, ok := engine.TerminatedState(pod); ok {
		outcome.Terminated = true
		outcome.ExitCode = terminated.ExitCode
		outcome.TerminatedReason = terminated.Reason
	}
	judgment := engine.Judge(outcome, test.Spec.Expect)

	now := time.Now()
	duration := now.Sub(startedAt(run))
	exitCode := outcome.ExitCode
	run.Status.Phase = judgment.Phase
	run.Status.Reason = judgment.Reason
	run.Status.Message = judgment.Message
	run.Status.FinishedTime = &metav1.Time{Time: now}
	run.Status.Duration = &metav1.Duration{Duration: duration}
	run.Status.Result = judgment.Result
	run.Status.Expectations = judgment.Expectations
	if outcome.Terminated {
		run.Status.ExitCode = &exitCode
	}
	if judgment.Phase != v1alpha1.CheckRunSucceeded {
		run.Status.Log = engine.Tail(output, logTailBytes)
	}
	if err := r.Status().Update(ctx, run); err != nil {
		return err
	}
	r.record(run)
	if judgment.Phase != v1alpha1.CheckRunSucceeded {
		if !r.KeepFailedPods {
			if err := r.deletePod(ctx, pod); err != nil {
				return err
			}
		}
	} else if err := r.deletePod(ctx, pod); err != nil {
		return err
	}
	// The run freed capacity: let the next ones through instead of waiting
	// for their next tick. The cooldown wait is ignored here: the requeues of
	// the waiting runs bring the next pass within the cooldown.
	if _, _, err := r.dispatch(ctx); err != nil {
		return err
	}
	return nil
}

// finish moves a run to a final phase. It is only used for phases the engine
// decides on its own; collect records the phases that come out of a plugin.
func (r *CheckRunReconciler) finish(ctx context.Context, run *v1alpha1.CheckRun, phase v1alpha1.CheckRunPhase, reason, message string) error {
	now := time.Now()
	run.Status.Phase = phase
	run.Status.Reason = reason
	run.Status.Message = message
	run.Status.FinishedTime = &metav1.Time{Time: now}
	if run.Status.StartedTime != nil {
		run.Status.Duration = &metav1.Duration{Duration: now.Sub(run.Status.StartedTime.Time)}
	}
	if err := r.Status().Update(ctx, run); err != nil {
		return err
	}
	r.record(run)
	return nil
}

// refreshActive republishes the active-runs gauge from the phase index and
// reports whether the run with the given key is still listed as pending or
// running. It is called from the final branch of reconcile: the lists come
// from the informer cache, which lags behind the status write that made the
// run final (T8), so the caller repeats until the run dropped out of both
// lists. A list that fails publishes nothing and reports false, which ends
// the loop; the next dispatcher pass or the next finished run publishes
// again.
func (r *CheckRunReconciler) refreshActive(ctx context.Context, key types.NamespacedName) bool {
	var pending, running v1alpha1.CheckRunList
	if err := r.List(ctx, &pending, client.MatchingFields{CheckRunPhaseIndex: string(v1alpha1.CheckRunPending)}); err != nil {
		return false
	}
	if err := r.List(ctx, &running, client.MatchingFields{CheckRunPhaseIndex: string(v1alpha1.CheckRunRunning)}); err != nil {
		return false
	}
	engine.SetActive(len(pending.Items), len(running.Items))
	for i := range pending.Items {
		if client.ObjectKeyFromObject(&pending.Items[i]) == key {
			return true
		}
	}
	for i := range running.Items {
		if client.ObjectKeyFromObject(&running.Items[i]) == key {
			return true
		}
	}
	return false
}

// record exports the outcome of a finalised run to Prometheus and Events.
// Every path that makes a run final calls it once, after the status write
// succeeded, so a run counts exactly once no matter how it ended: also a run
// refused at dispatch, which never started and carries no duration (#29). A
// second pass over a run the cache still lists as Pending counts nothing,
// because its stale write ends in a conflict (T8) — which is why the
// refusals of dispatch are written before the owner patch (#30).
func (r *CheckRunReconciler) record(run *v1alpha1.CheckRun) {
	if run.Status.Duration != nil {
		engine.ObserveRun(run, string(engine.TriggerOf(run)), run.Status.Duration.Seconds())
	} else {
		// The run never started: it counts all the same, only the duration
		// histogram is for runs that started.
		engine.CountRun(run, string(engine.TriggerOf(run)))
	}
	if run.Status.Phase != v1alpha1.CheckRunSucceeded && r.Recorder != nil {
		r.Recorder.Eventf(run, corev1.EventTypeWarning, run.Status.Reason, "%s", truncateUTF8(run.Status.Message, 1000))
	}
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := s[:maxBytes]
	for len(cut) > 0 && !utf8.RuneStart(cut[len(cut)-1]) {
		cut = cut[:len(cut)-1]
	}
	if len(cut) > 0 {
		_, size := utf8.DecodeLastRuneInString(cut)
		if len(cut)-size >= 0 && cut[len(cut)-1] == 0 {
			cut = cut[:len(cut)-size]
		}
	}
	// Step back to a guaranteed rune start boundary.
	for len(cut) > 0 && !utf8.ValidString(cut) {
		cut = cut[:len(cut)-1]
	}
	return cut + "..."
}

func (r *CheckRunReconciler) readLogs(ctx context.Context, pod *corev1.Pod) (string, error) {
	logCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	limit := int64(maxLogBytes)
	reader, err := r.LogReader(logCtx, pod.Namespace, pod.Name, &corev1.PodLogOptions{Container: engine.ContainerName, LimitBytes: &limit})
	if err != nil {
		return "", err
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(reader)
	if err != nil {
		return string(data), fmt.Errorf("reading Pod logs: %w", err)
	}
	return string(data), nil
}

func (r *CheckRunReconciler) deletePod(ctx context.Context, pod *corev1.Pod) error {
	return client.IgnoreNotFound(r.Delete(ctx, pod))
}

// waitingMessage describes why the plugin container is not running.
func waitingMessage(pod *corev1.Pod) string {
	for _, status := range pod.Status.ContainerStatuses {
		if waiting := status.State.Waiting; status.Name == engine.ContainerName && waiting != nil {
			return fmt.Sprintf("container %s: %s: %s", engine.ContainerName, waiting.Reason, waiting.Message)
		}
	}
	return fmt.Sprintf("Pod phase %s: %s", pod.Status.Phase, pod.Status.Message)
}

// SetupWithManager sets up the controller with the Manager.
func (r *CheckRunReconciler) SetupWithManager(mgr ctrl.Manager, concurrency int) error {
	if r.LogReader == nil {
		clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
		if err != nil {
			return err
		}
		r.LogReader = func(ctx context.Context, namespace, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			return clientset.CoreV1().Pods(namespace).GetLogs(name, opts).Stream(ctx)
		}
	}
	engine.SetDispatchCapacity(r.MaxConcurrentRuns, r.MaxConcurrentPerNode)
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.CheckRun{}).
		Named("checkrun").
		Owns(&corev1.Pod{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: concurrency}).
		Complete(r)
}
