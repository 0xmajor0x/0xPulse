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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

const (
	// targetsOnlyFlag is the manager flag this file turns on.
	targetsOnlyFlag = "--manual-runs-targets-only"
	// managerContainerName is the container of the manager in its Pod.
	managerContainerName = "manager"
	// managerRolloutTimeout bounds the wait for a changed manager: its Pod
	// has to pass the readiness probe and to take the lease.
	managerRolloutTimeout = 120 * time.Second
	// managerStamp marks the Pod template of a manager rollout, so that the
	// Pods of the rollout can be told apart from the Pods they replace. The
	// restart scenario uses the same annotation.
	managerStamp = "nodehealth.io/restartedAt"
)

// errNotYet is what the check of pollUntil returns while the fact it waits
// for has not happened yet.
var errNotYet = errors.New("not yet")

// TestManualRunTargetsOnly turns --manual-runs-targets-only on for the
// manager and checks on a real API server what the unit tests can only check
// on the fake client, which applies no defaulting:
//
//   - a manual CheckRun on a node that its NodeTest does not target ends as
//     Error/NodeNotTargeted, with the Warning on the CheckRun and without a
//     plugin Pod;
//   - a manual CheckRun on a node that is still a target runs as before;
//   - a hand-made run that claims spec.trigger Schedule or Trigger is refused
//     as Error/NotEngineMade, with the Warning and without a plugin Pod,
//     unless it carries the name (and slot or nonce) the engine gives its own
//     runs;
//   - the runs the engine fired itself - the scheduled run of a slot and the
//     run of a trigger nonce - carry that shape and run as before, also when
//     their node stops being a target while the run waits in the queue.
//
// The manager is changed the way the restart scenario changes it: the Pod
// template of its Deployment is replaced. Its args are restored at the end
// and, when an assertion fails, in the cleanup, and every change waits until
// the manager that runs was made from it and holds the lease. The scenarios
// that follow create manual runs on nodes their tests do not target, so they
// need the flag off again.
func TestManualRunTargetsOnly(t *testing.T) {
	ctx := context.Background()
	workers := readyWorkerNodes(t)
	if len(workers) < 2 {
		t.Skip("need two Ready workers: the scheduled run of one has to wait in the queue while its node is excluded")
	}
	const test = "targets-only"

	// Turn the flag on. What follows needs the manager that runs with it,
	// not merely a manager whose Pod is Ready.
	original := managerArgs(t)
	if slices.Contains(original, targetsOnlyFlag) {
		t.Fatalf("the manager already runs with %s; the scenario starts from the flag off: %v", targetsOnlyFlag, original)
	}
	restored := false
	restore := func(soft bool) {
		if restored {
			return
		}
		rolloutManager(t, soft, func(template *corev1.PodTemplateSpec) {
			managerContainerIn(&template.Spec).Args = original
		})
		restored = true
	}
	t.Cleanup(func() { restore(true) })
	rolloutManager(t, false, func(template *corev1.PodTemplateSpec) {
		container := managerContainerIn(&template.Spec)
		container.Args = append(slices.Clone(container.Args), targetsOnlyFlag)
	})

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: test},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				// The first run stays Running while the second one is seen in
				// the queue and its node is excluded.
				Args: []string{`sleep 8; echo '{"status":"Pass","summary":"ok","metrics":{"up":1}}'`},
			},
		},
	})
	// One run of the test at a time: the first slot runs at once on both
	// workers, and the run of one of them waits in the queue until the run
	// of the other is over.
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: test},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:              test,
			Schedule:            "@every 1h",
			IncludeControlPlane: boolPtr(false),
			MaxConcurrentRuns:   int32Ptr(1),
		},
	})

	// The runs of the first slot, by node: one is dispatched, the other waits.
	slot := map[string]string{}
	requireSoon(t, defaultWaitTimeout, "the runs of the first slot on both workers", func() error {
		var runs nodehealthv1alpha1.CheckRunList
		if err := k8sClient.List(ctx, &runs, client.InNamespace(testNamespace), client.MatchingLabels{
			nodehealthv1alpha1.LabelManaged: "true",
			nodehealthv1alpha1.LabelTest:    test,
		}); err != nil {
			return err
		}
		if len(runs.Items) > len(workers) {
			return fmt.Errorf("%d runs carry the labels of the first slot (%v), want one per worker (%d)",
				len(runs.Items), runNames(runs.Items), len(workers))
		}
		if len(runs.Items) < len(workers) {
			return errNotYet
		}
		for i := range runs.Items {
			slot[runs.Items[i].Spec.Node] = runs.Items[i].Name
		}
		return nil
	})
	var dispatched, waiting string
	requireSoon(t, defaultWaitTimeout, "one run of the first slot to be dispatched and the other to wait", func() error {
		var started []string
		for _, name := range slot {
			if startedRun(ctx, t, name) {
				started = append(started, name)
			}
		}
		switch {
		case len(started) == 1:
			dispatched = started[0]
			for _, name := range slot {
				if name != dispatched {
					waiting = name
				}
			}
			return nil
		case len(started) == 0:
			return errNotYet
		}
		return fmt.Errorf("%d of the %d runs of the first slot were dispatched at once (%v), want one: "+
			"maxConcurrentRuns is not honoured", len(started), len(slot), started)
	})
	waitForQueuedBehind(t, dispatched, waiting)
	excluded := nodeOfRun(ctx, t, waiting)
	stillTarget := nodeOfRun(ctx, t, dispatched)

	// The node of the waiting run stops being a target while the run is
	// queued. The schedule changes in the same write, no slot is due under
	// either period: that is what lets waitForReconcileAfter see the
	// reconcile, so that the engine has the new spec before anything else is
	// dispatched. Without that barrier a manager that checks scheduled runs
	// could still let this one through on a stale spec.
	waitForReconcileAfter(t, test, func(nt *nodehealthv1alpha1.NodeTest) {
		nt.Spec.ExcludeNodes = []string{excluded}
		nt.Spec.Schedule = "@every 2h"
	})
	// The run has to be waiting here. A run that is over already says
	// nothing about scheduled runs: it ended the same way whether the check
	// covers them or not.
	if queued := getRun(ctx, t, waiting); queued.Status.StartedTime != nil || queued.Status.Phase.Final() {
		t.Fatalf("the scheduled run %s on %s, excluded while the run waited, is %s/%s (message %q), "+
			"want it still Pending: the scenario cannot tell whether scheduled runs are checked",
			waiting, excluded, queued.Status.Phase, queued.Status.Reason, queued.Status.Message)
	}

	// A manual run on the node that is not a target any more. It is created
	// without spec.trigger: the API server defaults it to Manual, which is
	// what the check reads (the fake client of the unit tests applies no
	// default).
	refusedName := test + "-manual-excluded"
	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: refusedName},
		Spec:       nodehealthv1alpha1.CheckRunSpec{Test: test, Node: excluded},
	})
	refused := waitForRunFinal(t, refusedName, defaultWaitTimeout)
	if refused.Spec.Trigger != nodehealthv1alpha1.TriggerManual {
		t.Fatalf("CheckRun %s was created without spec.trigger and has %q, want the default %q",
			refusedName, refused.Spec.Trigger, nodehealthv1alpha1.TriggerManual)
	}
	if refused.Status.Phase != nodehealthv1alpha1.CheckRunError || refused.Status.Reason != engine.ReasonNodeNotTargeted {
		t.Fatalf("manual run on %s, which the NodeTest excludes: %s/%s (message %q), want Error/%s",
			excluded, refused.Status.Phase, refused.Status.Reason, refused.Status.Message, engine.ReasonNodeNotTargeted)
	}
	if !strings.Contains(refused.Status.Message, excluded) || !strings.Contains(refused.Status.Message, test) {
		t.Errorf("message of the refused run names neither the node %q nor the NodeTest %q: %q",
			excluded, test, refused.Status.Message)
	}
	if refused.Status.StartedTime != nil {
		t.Errorf("the refused run was dispatched: startedTime %s", refused.Status.StartedTime)
	}
	requireNoPluginPod(t, refused)
	requireRunEvent(t, refused, engine.ReasonNodeNotTargeted)
	// A refused run is a record of its NodeTest all the same: it goes when
	// the test goes. The ownership is asserted on a fresh read, not on the
	// snapshot waitForRunFinal returned: that snapshot can fall between the
	// refusal write and the owner patch that follows it.
	refused = waitForRunOwner(t, refused, defaultWaitTimeout)
	var nt nodehealthv1alpha1.NodeTest
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: test}, &nt); err != nil {
		t.Fatalf("getting NodeTest %s: %v", test, err)
	}
	if !metav1.IsControlledBy(refused, &nt) {
		t.Errorf("ownerReferences of the refused run = %+v, want the NodeTest as controller", refused.OwnerReferences)
	}

	// A manual run on a node that is still a target runs as before.
	allowedName := test + "-manual-target"
	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: allowedName},
		Spec:       nodehealthv1alpha1.CheckRunSpec{Test: test, Node: stillTarget},
	})
	allowed := waitForRunFinal(t, allowedName, defaultWaitTimeout)
	if allowed.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded {
		t.Fatalf("manual run on %s, which is still a target: %s/%s (message %q), want Succeeded",
			stillTarget, allowed.Status.Phase, allowed.Status.Reason, allowed.Status.Message)
	}

	// The run the engine scheduled for the node before it was excluded is
	// not refused by the check: it was made from the target list, and it
	// carries the name and the slot the engine gave it, so it passes the
	// identity check as well.
	scheduled := waitForRunFinal(t, waiting, defaultWaitTimeout)
	if scheduled.Spec.Trigger != nodehealthv1alpha1.TriggerSchedule {
		t.Fatalf("run %s of the first slot has trigger %q, want %q",
			waiting, scheduled.Spec.Trigger, nodehealthv1alpha1.TriggerSchedule)
	}
	if scheduled.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded {
		t.Fatalf("the scheduled run %s on %s, excluded while the run was queued: %s/%s (message %q), want Succeeded: "+
			"the check leaves alone the runs the engine scheduled itself",
			waiting, excluded, scheduled.Status.Phase, scheduled.Status.Reason, scheduled.Status.Message)
	}

	// A hand-made run that claims the schedule of the engine is refused: it
	// carries a slot, but a name the engine would never have given the slot.
	// Against a manager without the identity check the run is dispatched and
	// succeeds - this and the refusal below are the assertions that fail
	// there.
	forgedScheduledName := test + "-forged-scheduled"
	forgedSlot := metav1.NewTime(time.Now().Add(time.Hour).Truncate(time.Second))
	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: forgedScheduledName},
		Spec: nodehealthv1alpha1.CheckRunSpec{
			Test: test, Node: excluded, Trigger: nodehealthv1alpha1.TriggerSchedule,
			ScheduledTime: &forgedSlot,
		},
	})
	forgedScheduled := waitForRunFinal(t, forgedScheduledName, defaultWaitTimeout)
	if got := forgedScheduled.Status; got.Phase != nodehealthv1alpha1.CheckRunError ||
		got.Reason != engine.ReasonNotEngineMade {
		t.Fatalf("the run that claims the schedule of the engine with a name of its own: %s/%s (message %q), want Error/%s",
			got.Phase, got.Reason, got.Message, engine.ReasonNotEngineMade)
	}
	if forgedScheduled.Status.StartedTime != nil {
		t.Errorf("the forged scheduled run was dispatched: startedTime %s", forgedScheduled.Status.StartedTime)
	}
	requireNoPluginPod(t, forgedScheduled)
	requireRunEvent(t, forgedScheduled, engine.ReasonNotEngineMade)
	forgedScheduled = waitForRunOwner(t, forgedScheduled, defaultWaitTimeout)
	if !metav1.IsControlledBy(forgedScheduled, &nt) {
		t.Errorf("ownerReferences of the forged scheduled run = %+v, want the NodeTest as controller",
			forgedScheduled.OwnerReferences)
	}

	// The same for a run that claims a trigger without carrying the nonce and
	// the name of one.
	forgedTriggerName := test + "-forged-trigger"
	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: forgedTriggerName},
		Spec:       nodehealthv1alpha1.CheckRunSpec{Test: test, Node: excluded, Trigger: nodehealthv1alpha1.TriggerByEvent},
	})
	forgedTrigger := waitForRunFinal(t, forgedTriggerName, defaultWaitTimeout)
	if got := forgedTrigger.Status; got.Phase != nodehealthv1alpha1.CheckRunError ||
		got.Reason != engine.ReasonNotEngineMade {
		t.Fatalf("the run that claims a trigger of the engine without its nonce: %s/%s (message %q), want Error/%s",
			got.Phase, got.Reason, got.Message, engine.ReasonNotEngineMade)
	}
	requireNoPluginPod(t, forgedTrigger)
	requireRunEvent(t, forgedTrigger, engine.ReasonNotEngineMade)
	forgedTrigger = waitForRunOwner(t, forgedTrigger, defaultWaitTimeout)
	if !metav1.IsControlledBy(forgedTrigger, &nt) {
		t.Errorf("ownerReferences of the forged trigger run = %+v, want the NodeTest as controller",
			forgedTrigger.OwnerReferences)
	}

	// The run the engine fires itself through a fresh nonce passes the
	// identity check: it carries the nonce and the name the engine gives it.
	// This is the assertion that keeps the check from refusing the runs of
	// the engine.
	nonce := fmt.Sprintf("scenario-%d", time.Now().UnixNano())
	triggeredName := engine.TriggerRunName(test, stillTarget, nonce)
	triggerTest(t, test, nonce)
	triggered := waitForRunFinal(t, triggeredName, defaultWaitTimeout)
	if triggered.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded {
		t.Fatalf("the run the engine fired itself for the nonce %q: %s/%s (message %q), want Succeeded: "+
			"the identity check must not refuse the runs of the engine",
			nonce, triggered.Status.Phase, triggered.Status.Reason, triggered.Status.Message)
	}
	if triggered.Annotations[nodehealthv1alpha1.AnnotationTrigger] != nonce {
		t.Errorf("the triggered run carries the annotation %q, want the nonce %q",
			triggered.Annotations[nodehealthv1alpha1.AnnotationTrigger], nonce)
	}

	// The manager gets its args back, without the flag. This is the last
	// thing the scenario does; the cleanup repeats it only when an
	// assertion above failed.
	restore(false)
}

// TestAFinalRunWithoutOwnerIsAdoptedAgain proves on the real API server what
// the unit tests pin on the fake client: a run that is already final and has
// lost its controller owner gets it back. The owner patch that follows a
// refusal is best effort, and a final run is never active, so the executor
// would never repeat it; the reconcile that the writes woke adopts the run
// once more as long as its NodeTest exists. Against a manager without that
// path the owner never comes back and the last wait ends at its deadline.
func TestAFinalRunWithoutOwnerIsAdoptedAgain(t *testing.T) {
	ctx := context.Background()
	w1 := readyWorkerNodes(t)[0]
	const test = "adopt-final"

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: test},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{`echo '{"status":"Pass","summary":"ok","metrics":{"up":1}}'`},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: test},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:              test,
			Schedule:            "@every 1h",
			DeferFirstRun:       true,
			IncludeControlPlane: boolPtr(false),
		},
	})

	const name = test + "-manual"
	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: nodehealthv1alpha1.CheckRunSpec{
			Test:    test,
			Node:    w1,
			Trigger: nodehealthv1alpha1.TriggerManual,
		},
	})
	run := waitForRunFinal(t, name, defaultWaitTimeout)
	if run.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded {
		t.Fatalf("the manual run on %s: %s/%s (message %q), want Succeeded",
			w1, run.Status.Phase, run.Status.Reason, run.Status.Message)
	}
	run = waitForRunOwner(t, run, defaultWaitTimeout)

	// The owner references go away: what is left is a final run without a
	// controller. The update wakes the reconcile of the run, and that is
	// where the adoption happens again.
	key := types.NamespacedName{Namespace: testNamespace, Name: name}
	err := retryOnConflict(ctx, func() error {
		var stripped nodehealthv1alpha1.CheckRun
		if err := k8sClient.Get(ctx, key, &stripped); err != nil {
			return err
		}
		stripped.OwnerReferences = nil
		return k8sClient.Update(ctx, &stripped)
	})
	if err != nil {
		t.Fatalf("removing the owner references of CheckRun %s: %v", name, err)
	}
	adopted := waitForRunOwner(t, run, defaultWaitTimeout)
	var nt nodehealthv1alpha1.NodeTest
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: test}, &nt); err != nil {
		t.Fatalf("getting NodeTest %s: %v", test, err)
	}
	if !metav1.IsControlledBy(adopted, &nt) {
		t.Fatalf("after the owner references were removed: ownerReferences of CheckRun %s = %+v,"+
			" want the NodeTest as controller again", name, adopted.OwnerReferences)
	}
}

// managerArgs returns the args of the manager container in the Pod template
// of the manager Deployment.
func managerArgs(t *testing.T) []string {
	t.Helper()
	ctx := context.Background()
	key := types.NamespacedName{Namespace: systemNamespace, Name: managerDeploymentName}
	template, err := managerTemplate(ctx, key)
	if err != nil {
		t.Fatalf("reading the Pod template of the manager: %v", err)
	}
	container := managerContainerIn(&template.Spec)
	if container == nil {
		t.Fatalf("no container %q in the Pod template of the manager", managerContainerName)
	}
	return container.Args
}

// managerTemplate returns the Pod template of the manager Deployment.
func managerTemplate(ctx context.Context, key types.NamespacedName) (*corev1.PodTemplateSpec, error) {
	var deploy appsv1.Deployment
	if err := k8sClient.Get(ctx, key, &deploy); err != nil {
		return nil, err
	}
	return deploy.Spec.Template.DeepCopy(), nil
}

// managerContainerIn returns the container of the manager in a Pod spec, or
// nil when the spec has none.
func managerContainerIn(spec *corev1.PodSpec) *corev1.Container {
	for i := range spec.Containers {
		if spec.Containers[i].Name == managerContainerName {
			return &spec.Containers[i]
		}
	}
	return nil
}

// rolloutManager changes the Pod template of the manager Deployment with
// mutate, the way the restart scenario changes the manager, and waits until
// the manager that runs was made from the changed template: every Pod of the
// Deployment is Ready, carries the args of the template and the stamp this
// rollout put on it, and, when the manager elects its leader, one of these
// Pods holds the lease. A manager whose Pod is Ready is not necessarily the
// one in charge yet.
//
// With soft set a failure is reported and the function returns instead of
// stopping the test: a cleanup uses it and has to get to the end.
func rolloutManager(t *testing.T, soft bool, mutate func(*corev1.PodTemplateSpec)) {
	t.Helper()
	ctx := context.Background()
	key := types.NamespacedName{Namespace: systemNamespace, Name: managerDeploymentName}
	template, err := managerTemplate(ctx, key)
	var want []string
	stamp := time.Now().Format(time.RFC3339Nano)
	if err == nil {
		mutate(template)
		container := managerContainerIn(&template.Spec)
		if container == nil {
			err = fmt.Errorf("no container %q in the Pod template of the manager", managerContainerName)
		} else {
			want = container.Args
		}
	}
	if err == nil {
		if template.Annotations == nil {
			template.Annotations = map[string]string{}
		}
		template.Annotations[managerStamp] = stamp
		err = replaceManagerTemplate(ctx, key, template)
	}
	if err == nil {
		elects := slices.Contains(want, "--leader-elect")
		err = pollUntil(managerRolloutTimeout, "the manager to be rolled out from a changed Pod template", func() error {
			return managerRuns(ctx, key, stamp, want, elects)
		})
	}
	if err != nil {
		if soft {
			t.Errorf("rolling out the manager: %v", err)
			return
		}
		t.Fatalf("rolling out the manager: %v", err)
	}
}

// replaceManagerTemplate patches the Pod template of the manager Deployment
// with template, as one JSON patch that replaces the template whole.
func replaceManagerTemplate(ctx context.Context, key types.NamespacedName, template *corev1.PodTemplateSpec) error {
	var deploy appsv1.Deployment
	if err := k8sClient.Get(ctx, key, &deploy); err != nil {
		return err
	}
	after, err := json.Marshal(template)
	if err != nil {
		return err
	}
	patch := fmt.Appendf(nil, `[{"op":"replace","path":"/spec/template","value":%s}]`, after)
	return k8sClient.Patch(ctx, &deploy, client.RawPatch(types.JSONPatchType, patch))
}

// managerRuns reports errNotYet until every Pod of the manager Deployment is
// Ready and was made from the Pod template that carries the stamp and the
// args, and, when the manager elects its leader, until one of these Pods
// holds the lease. The stamp tells the Pods of a rollout apart from the Pods
// they replace; the args tell the flag under test apart from its absence.
func managerRuns(ctx context.Context, key types.NamespacedName, stamp string, args []string, elects bool) error {
	var deploy appsv1.Deployment
	if err := k8sClient.Get(ctx, key, &deploy); err != nil {
		return err
	}
	// The Deployment controller has not seen the changed template yet.
	if deploy.Generation > deploy.Status.ObservedGeneration || deploy.Spec.Selector == nil {
		return errNotYet
	}
	var pods corev1.PodList
	if err := k8sClient.List(ctx, &pods, client.InNamespace(systemNamespace),
		client.MatchingLabels(deploy.Spec.Selector.MatchLabels)); err != nil {
		return err
	}
	if len(pods.Items) == 0 {
		return errNotYet
	}
	current := make([]corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		pod := &pods.Items[i]
		ready := slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
		})
		container := managerContainerIn(&pod.Spec)
		if pod.DeletionTimestamp != nil || !ready || pod.Annotations[managerStamp] != stamp ||
			container == nil || !slices.Equal(container.Args, args) {
			return errNotYet
		}
		current = append(current, *pod)
	}
	if !elects {
		return nil
	}
	return leaseHeldBy(ctx, current)
}

// leaseHeldBy reports errNotYet until the leader lease of the manager is held
// by one of the Pods. A candidate for the lease names itself "<Pod name>_<uuid>".
func leaseHeldBy(ctx context.Context, pods []corev1.Pod) error {
	const lease = "b0f3540e.nodehealth.io" // LeaderElectionID in cmd/main.go
	var held coordinationv1.Lease
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: systemNamespace, Name: lease}, &held); err != nil {
		return err
	}
	if held.Spec.HolderIdentity == nil {
		return errNotYet
	}
	for i := range pods {
		if strings.HasPrefix(*held.Spec.HolderIdentity, pods[i].Name+"_") {
			return nil
		}
	}
	return errNotYet
}

// requireRunEvent waits for the Warning of reason on the CheckRun and fails
// unless it names the node and the NodeTest of the run.
func requireRunEvent(t *testing.T, run *nodehealthv1alpha1.CheckRun, reason string) {
	t.Helper()
	ctx := context.Background()
	requireSoon(t, defaultWaitTimeout, fmt.Sprintf("Event %s on CheckRun %s", reason, run.Name), func() error {
		var events corev1.EventList
		in := client.MatchingFields{
			"involvedObject.kind":      "CheckRun",
			"involvedObject.namespace": run.Namespace,
			"involvedObject.name":      run.Name,
			"involvedObject.uid":       string(run.UID),
		}
		if err := k8sClient.List(ctx, &events, client.InNamespace(run.Namespace), in); err != nil {
			return err
		}
		for i := range events.Items {
			event := &events.Items[i]
			if event.Reason != reason {
				continue
			}
			if event.Type != corev1.EventTypeWarning {
				return fmt.Errorf("Event %s on CheckRun %s has the type %q, want Warning", reason, run.Name, event.Type)
			}
			if !strings.Contains(event.Message, run.Spec.Node) || !strings.Contains(event.Message, run.Spec.Test) {
				return fmt.Errorf("Event %s on CheckRun %s names neither the node %q nor the NodeTest %q: %q",
					reason, run.Name, run.Spec.Node, run.Spec.Test, event.Message)
			}
			return nil
		}
		return errNotYet
	})
}

// requireNoPluginPod fails when the engine made a plugin Pod for the run: no
// Pod may carry the label of the run, and the Pod of its deterministic name
// must not exist.
func requireNoPluginPod(t *testing.T, run *nodehealthv1alpha1.CheckRun) {
	t.Helper()
	ctx := context.Background()
	var pods corev1.PodList
	if err := k8sClient.List(ctx, &pods, client.InNamespace(run.Namespace),
		client.MatchingLabels{nodehealthv1alpha1.LabelCheckRun: run.Name}); err != nil {
		t.Fatalf("listing the plugin Pods of CheckRun %s: %v", run.Name, err)
	}
	if len(pods.Items) != 0 {
		names := make([]string, 0, len(pods.Items))
		for i := range pods.Items {
			names = append(names, pods.Items[i].Name)
		}
		t.Fatalf("plugin Pods of the refused CheckRun %s: %v, want none", run.Name, names)
	}
	podName := engine.PodName(run.UID, run.Namespace, run.Name)
	err := k8sClient.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: podName}, &corev1.Pod{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("plugin Pod %s of the refused CheckRun %s: %v, want it not to exist", podName, run.Name, err)
	}
}

// startedRun reports whether the engine has dispatched the CheckRun.
func startedRun(ctx context.Context, t *testing.T, name string) bool {
	t.Helper()
	return getRun(ctx, t, name).Status.StartedTime != nil
}

// nodeOfRun returns spec.node of the CheckRun.
func nodeOfRun(ctx context.Context, t *testing.T, name string) string {
	t.Helper()
	return getRun(ctx, t, name).Spec.Node
}

func getRun(ctx context.Context, t *testing.T, name string) *nodehealthv1alpha1.CheckRun {
	t.Helper()
	var run nodehealthv1alpha1.CheckRun
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: name}, &run); err != nil {
		t.Fatalf("getting CheckRun %s: %v", name, err)
	}
	return &run
}

// pollUntil polls check until it returns nil. errNotYet means "not yet"; any
// other error and the timeout are returned. Unlike waitUntil it does not
// fail the test, so that a cleanup can report a failure and go on.
func pollUntil(timeout time.Duration, desc string, check func() error) error {
	deadline := time.Now().Add(timeout)
	for {
		err := check()
		if err == nil {
			return nil
		}
		if !errors.Is(err, errNotYet) {
			return fmt.Errorf("waiting for %s: %w", desc, err)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %s waiting for %s", timeout, desc)
		}
		time.Sleep(pollInterval)
	}
}

// requireSoon fails the test when the fact check waits for has not happened
// within the timeout.
func requireSoon(t *testing.T, timeout time.Duration, desc string, check func() error) {
	t.Helper()
	if err := pollUntil(timeout, desc, check); err != nil {
		t.Fatal(err)
	}
}
