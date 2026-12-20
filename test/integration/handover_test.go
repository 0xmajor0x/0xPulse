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
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// Lease timings of the manager. cmd/main.go sets none of them, so the
// defaults of controller-runtime apply (pkg/manager/internal.go), which
// cmd/main_test.go pins. client-go spaces the attempts of a candidate on the
// Lease, and the renewals of a holder, by the retry period stretched by up to
// JitterFactor times itself (k8s.io/client-go, tools/leaderelection).
const (
	handoverLeaseDuration = 15 * time.Second
	handoverRenewDeadline = 10 * time.Second
	handoverRetryPeriod   = 2 * time.Second
	handoverRetryJitter   = 1.2

	// handoverMarginPolls is the margin of the bound, in poll intervals of a
	// candidate: the API stores timestamps in whole seconds.
	handoverMarginPolls = 1

	// restartAnnotation is the annotation `kubectl rollout restart` writes
	// into the Pod template of a Deployment.
	restartAnnotation = "kubectl.kubernetes.io/restartedAt"

	handoverPlugin = "handover-echo"
	handoverTest   = "handover-check"
	holdPodName    = "handover-hold"

	// heldRequest is a request without its body. The health server of the
	// manager keeps its connection open until the body arrives or the client
	// goes away, and it cannot shut down while it waits.
	heldRequest = "POST %s HTTP/1.1\r\nHost: hold\r\nContent-Length: 100\r\n\r\n"

	// connectedProbe is the readiness probe of the helper Pod: it succeeds
	// exactly while a connection to the manager is established.
	connectedProbe = "netstat -tn | grep -q ' %s:%d .*ESTABLISHED'"
)

// holdScript is the command of the Pod that holds a request open on the
// manager. nc reads the request from a pipe whose writing end the shell keeps
// open, so its input never ends and it never half-closes the connection. The
// Pod stays up, with or without the connection: whether the connection is
// still established is what its readiness probe reports.
const holdScript = `mkfifo /tmp/hold
nc "$POD_IP" "$POD_PORT" </tmp/hold >/dev/null &
exec 3>/tmp/hold
printf '%s' "$REQUEST" >&3
wait $!
`

// TestHandoverOnRollingRestartIsBounded restarts the Deployment of the
// manager, as `kubectl rollout restart` does, and measures how long the
// cluster is without a leader: from the Killing event of the old Pod, its
// SIGTERM, to the moment the new holder takes the Lease, read from the Lease
// and from its LeaderElection events.
//
// The old manager is given something to wait for: a request held open on its
// health endpoint by a helper Pod. The HTTP server of controller-runtime
// cannot shut down while a request is unfinished (pkg/manager/server.go:
// Shutdown with no timeout), so a manager that waits for its runnables before
// it releases its Lease is stuck until the kubelet kills it, and its
// successor waits for the Lease to expire: that is the gap of issue #5. The
// manager releases its Lease at once (GracefulShutdownTimeout 0 in
// cmd/main.go), so the gap is one poll interval of the successor.
//
// The helper is the premise of the measurement and says so itself: it is
// Ready exactly while its connection is established, and it must be Ready
// when the restart begins. A handover that the old manager closed the held
// connection before it was asked to stop proves nothing, and fails.
func TestHandoverOnRollingRestartIsBounded(t *testing.T) {
	ctx := context.Background()
	// Registered first, so that it runs last: whatever fails below, the
	// suite has a manager again before this scenario returns.
	t.Cleanup(func() {
		t.Helper()
		waitUntil(t, 2*defaultWaitTimeout, "a manager Pod to hold the Lease again after the restart", func() (bool, error) {
			pod, _, err := managerInCharge(context.Background())
			return pod != nil, err
		})
	})

	var oldPod *corev1.Pod
	var oldLease *coordinationv1.Lease
	waitUntil(t, defaultWaitTimeout, "a manager Pod to hold the Lease before the restart", func() (bool, error) {
		var err error
		oldPod, oldLease, err = managerInCharge(ctx)
		return oldPod != nil, err
	})
	oldHolder := *oldLease.Spec.HolderIdentity
	t.Logf("before the restart: Lease %s is held by %s (Pod %s) since %s, last renewed at %s",
		oldLease.Name, oldHolder, oldPod.Name, takenTime(oldLease).Format(time.RFC3339),
		renewedTime(oldLease).Format(time.RFC3339))

	var deploy appsv1.Deployment
	deployKey := types.NamespacedName{Namespace: systemNamespace, Name: managerDeploymentName}
	if err := k8sClient.Get(ctx, deployKey, &deploy); err != nil {
		t.Fatalf("getting Deployment %s: %v", managerDeploymentName, err)
	}
	if deploy.Spec.Replicas == nil || *deploy.Spec.Replicas != 1 {
		t.Fatalf("Deployment %s must run exactly one replica: one manager hands over to one", managerDeploymentName)
	}
	grace := 30 * time.Second // the default of the API server
	if seconds := deploy.Spec.Template.Spec.TerminationGracePeriodSeconds; seconds != nil {
		grace = time.Duration(*seconds) * time.Second
	}
	bound, earliestExpiry := handoverBound(grace)
	if bound >= earliestExpiry {
		t.Fatalf("the bound of %s is not below the %s at which a Lease that was not released can be "+
			"taken over at the earliest: the scenario could not tell a handover by release from one by expiry",
			bound, earliestExpiry)
	}

	// Something the old manager has to wait for when it stops.
	helper, heldSince := holdHealthRequest(t, oldPod)

	// A NodeTest created before the restart must produce runs after it.
	worker := readyWorkerNodes(t)[0]
	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: handoverPlugin},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{`echo '{"status":"Pass","summary":"alive","metrics":{"up":1}}'`},
			},
		},
	})
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: handoverTest},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:        handoverPlugin,
			Schedule:      "@every 1h",
			DeferFirstRun: true,
			NodeSelector:  map[string]string{"kubernetes.io/hostname": worker},
		},
	})
	runHandoverProbe(t, worker, "before-restart")

	// The helper must still hold its request when the restart begins: a
	// connection the manager closed at once leaves the old manager with
	// nothing to wait for.
	waitUntil(t, grace, "Pod "+holdPodName+" to hold its request when the restart begins", func() (bool, error) {
		held, _, err := connectionHeld(ctx, helper)
		return held, err
	})

	// The restart. The Deployment is read again right before the patch: its
	// status may have been written since the grace period was read above, and
	// the patch carries the optimistic lock.
	restartedAt := time.Now().Format(time.RFC3339Nano)
	err := retryOnConflict(ctx, func() error {
		var current appsv1.Deployment
		if err := k8sClient.Get(ctx, deployKey, &current); err != nil {
			return err
		}
		base := current.DeepCopy()
		if current.Spec.Template.Annotations == nil {
			current.Spec.Template.Annotations = map[string]string{}
		}
		current.Spec.Template.Annotations[restartAnnotation] = restartedAt
		patch := client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})
		return k8sClient.Patch(ctx, &current, patch)
	})
	if err != nil {
		t.Fatalf("restarting Deployment %s: %v", managerDeploymentName, err)
	}

	// The Lease: when the old holder lets go of it, and when the new one has it.
	leaseKey := types.NamespacedName{Namespace: oldLease.Namespace, Name: oldLease.Name}
	var released, taken *coordinationv1.Lease
	waitUntil(t, 3*defaultWaitTimeout, "a new manager to hold the Lease", func() (bool, error) {
		var current coordinationv1.Lease
		if err := k8sClient.Get(ctx, leaseKey, &current); err != nil {
			return false, err
		}
		holder := ""
		if current.Spec.HolderIdentity != nil {
			holder = *current.Spec.HolderIdentity
		}
		switch holder {
		case oldHolder:
			return false, nil
		case "":
			if released == nil {
				released = current.DeepCopy()
			}
			return false, nil
		default:
			taken = current.DeepCopy()
			return true, nil
		}
	})
	newPod := waitForManagerRollout(t, restartedAt)
	newHolder := ""
	if taken.Spec.HolderIdentity != nil {
		newHolder = *taken.Spec.HolderIdentity
	}
	if !strings.HasPrefix(newHolder, newPod.Name+"_") {
		t.Errorf("Lease %s is held by %q, which is not Pod %s: the new manager is not the one that was rolled out",
			oldLease.Name, newHolder, newPod.Name)
	}

	// The timestamps of the handover: the Killing event of the old Pod and
	// the events on the Lease.
	var killing, became, stopped time.Time
	waitUntil(t, defaultWaitTimeout, "the events of the handover", func() (bool, error) {
		var events corev1.EventList
		if err := k8sClient.List(ctx, &events, client.InNamespace(systemNamespace)); err != nil {
			return false, err
		}
		killing = firstKillingOf(events.Items, oldPod)
		became = lastEventOf(events.Items, "LeaderElection", oldLease.Name, newHolder+" became leader")
		stopped = lastEventOf(events.Items, "LeaderElection", oldLease.Name, oldHolder+" stopped leading")
		return !killing.IsZero() && !became.IsZero(), nil
	})

	// When the old manager broke the connection: once it was asked to stop,
	// when it exited or when the kubelet killed it. This is evidence about the
	// premise, not the measurement, so a connection that never breaks is only
	// reported.
	var dropped time.Time
	if handoverPoll(grace+2*handoverLongestPoll(), func() (bool, error) {
		held, changed, err := connectionHeld(ctx, helper)
		dropped = changed
		return !held, err
	}) && dropped.Before(heldSince) {
		dropped = time.Time{}
	}
	broke := fmt.Sprintf("the connection held on it did not break within %s", grace+2*handoverLongestPoll())
	if !dropped.IsZero() {
		broke = fmt.Sprintf("the connection held on it broke %s after its Killing", dropped.Sub(killing).Round(time.Second))
	}
	if !dropped.IsZero() && dropped.Before(killing.Add(-time.Second)) {
		t.Errorf("Pod %s broke the connection of Pod %s at %s, before it was asked to stop at %s: "+
			"the old manager had nothing to wait for, so this handover says nothing about the release of the Lease",
			oldPod.Name, holdPodName, dropped.Format(time.RFC3339), killing.Format(time.RFC3339))
	}

	// The new holder is in charge since the later of the two moments it reports.
	acquired := became
	if taken.Spec.AcquireTime != nil && taken.Spec.AcquireTime.After(acquired) {
		acquired = taken.Spec.AcquireTime.Time
	}
	withoutLeader := acquired.Sub(killing)
	longestPoll := handoverLongestPoll()
	facts := fmt.Sprintf("old holder %s (Pod %s, asked to stop at %s, %s); "+
		"new holder %s (Pod %s, took the Lease at %s, became leader at %s); an unreleased Lease could not "+
		"have been taken before %s; %s",
		oldHolder, oldPod.Name, killing.Format(time.RFC3339), broke,
		newHolder, newPod.Name, takenTime(taken).Format(time.RFC3339), became.Format(time.RFC3339),
		killing.Add(earliestExpiry).Format(time.RFC3339), releaseNote(released, stopped))
	if withoutLeader > bound {
		t.Errorf("the cluster was %s without a leader on a rolling restart, want at most %s "+
			"(the shorter of the grace period of the Pod, %s, and the renew deadline, %s, then one poll interval "+
			"of %s for the successor and one more as the margin): %s",
			withoutLeader, bound, grace, handoverRenewDeadline, longestPoll, facts)
	} else {
		t.Logf("handover on a rolling restart: %s without a leader, at most %s are allowed "+
			"(grace period of the Pod %s, renew deadline %s, two poll intervals of %s); %s",
			withoutLeader, bound, grace, handoverRenewDeadline, longestPoll, facts)
	}

	// The NodeTest created before the restart still produces runs.
	runHandoverProbe(t, worker, "after-restart")
}

// handoverLongestPoll is the longest a candidate waits between two attempts on
// the Lease, and a holder between two renewals: the retry period stretched by
// JitterFactor.
func handoverLongestPoll() time.Duration {
	return time.Duration(float64(handoverRetryPeriod) * (1 + handoverRetryJitter))
}

// handoverBound returns how long a rolling restart may leave the cluster
// without a leader, and the earliest moment after the old manager was asked
// to stop at which a Lease that was not released can be taken over instead. A
// manager that is asked to stop releases its Lease at once (cmd/main.go);
// client-go gives the release up to the renew deadline and the kubelet kills
// the Pod after its grace period, so the release is over after the shorter of
// the two. The successor takes a released Lease at its next poll. One more
// poll interval is the margin. A Lease whose holder died waits the lease
// duration, counted from the last renewal its successor saw, which is up to
// one poll interval old when the holder dies: it cannot be taken before the
// grace period of the Pod minus one poll interval plus the lease duration.
// The bound lies between the two, or the scenario cannot tell a handover by
// release from one by expiry.
func handoverBound(grace time.Duration) (bound, earliestExpiry time.Duration) {
	release := min(grace, handoverRenewDeadline)
	return release + time.Duration(handoverMarginPolls+1)*handoverLongestPoll(),
		grace - handoverLongestPoll() + handoverLeaseDuration
}

// handoverPoll runs check every pollInterval until it returns true or the
// timeout passes, and reports whether it did. Unlike waitUntil it does not
// end the scenario when the timeout passes: what it waits for is evidence.
func handoverPoll(timeout time.Duration, check func() (bool, error)) bool {
	deadline := time.Now().Add(timeout)
	for {
		if done, err := check(); err == nil && done {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(pollInterval)
	}
}

// runHandoverProbe triggers the NodeTest of the scenario with nonce and waits
// for its run to succeed.
func runHandoverProbe(t *testing.T, worker, nonce string) {
	t.Helper()
	triggerTest(t, handoverTest, nonce)
	run := waitForRunFinal(t, engine.TriggerRunName(handoverTest, worker, nonce), defaultWaitTimeout)
	if run.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded {
		t.Fatalf("run %s of NodeTest %s ended %s/%s, want Succeeded",
			nonce, handoverTest, run.Status.Phase, run.Status.Reason)
	}
}

// managerInCharge returns the Pod of the manager Deployment that is Ready and
// holds a Lease, and that Lease. It returns nothing, and no error, while the
// Deployment has other Pods left, while its Pod is not Ready, or while no
// Lease names the Pod as its holder: the identity of a holder is the name of
// its Pod followed by an underscore and a UUID (controller-runtime,
// pkg/leaderelection/leader_election.go, NewResourceLock).
func managerInCharge(ctx context.Context) (*corev1.Pod, *coordinationv1.Lease, error) {
	pods, err := managerPods(ctx)
	if err != nil || len(pods) != 1 || !podIsReady(&pods[0]) {
		return nil, nil, err
	}
	var leases coordinationv1.LeaseList
	if err := k8sClient.List(ctx, &leases, client.InNamespace(systemNamespace)); err != nil {
		return nil, nil, err
	}
	pod := &pods[0]
	for i := range leases.Items {
		lease := &leases.Items[i]
		if lease.Spec.HolderIdentity != nil && strings.HasPrefix(*lease.Spec.HolderIdentity, pod.Name+"_") {
			return pod, lease, nil
		}
	}
	return nil, nil, nil
}

// managerPods lists the Pods of the manager Deployment that are not being
// deleted.
func managerPods(ctx context.Context) ([]corev1.Pod, error) {
	var deploy appsv1.Deployment
	deployKey := types.NamespacedName{Namespace: systemNamespace, Name: managerDeploymentName}
	if err := k8sClient.Get(ctx, deployKey, &deploy); err != nil {
		return nil, err
	}
	if deploy.Spec.Selector == nil {
		return nil, fmt.Errorf("Deployment %s has no selector", managerDeploymentName)
	}
	var listed corev1.PodList
	if err := k8sClient.List(ctx, &listed, client.InNamespace(systemNamespace),
		client.MatchingLabels(deploy.Spec.Selector.MatchLabels)); err != nil {
		return nil, err
	}
	var pods []corev1.Pod
	for i := range listed.Items {
		if listed.Items[i].DeletionTimestamp == nil {
			pods = append(pods, listed.Items[i])
		}
	}
	return pods, nil
}

// waitForManagerRollout waits until the one Pod of the manager Deployment was
// created from the template that carries restartedAt and is Ready, and
// returns it. The old Pod counts until it is gone: the rollout is over when
// the new Pod is the only one left.
func waitForManagerRollout(t *testing.T, restartedAt string) *corev1.Pod {
	t.Helper()
	var pod *corev1.Pod
	waitUntil(t, 3*defaultWaitTimeout, "the rollout of the manager to complete", func() (bool, error) {
		pods, err := managerPods(context.Background())
		if err != nil || len(pods) != 1 || !podIsReady(&pods[0]) || pods[0].Annotations[restartAnnotation] != restartedAt {
			return false, err
		}
		pod = &pods[0]
		return true, nil
	})
	return pod
}

func podIsReady(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

// eventMoment is when an event happened: the kubelet writes eventTime, the
// event recorder of client-go the first timestamp.
func eventMoment(event corev1.Event) time.Time {
	if !event.EventTime.IsZero() {
		return event.EventTime.Time
	}
	return event.FirstTimestamp.Time
}

// firstKillingOf is the first Killing event of the Pod since the container of
// the Pod last started: the SIGTERM of the Pod. The kubelet may record more
// Killing events of the same Pod later, for a container that did not exit;
// they must not count.
func firstKillingOf(events []corev1.Event, pod *corev1.Pod) time.Time {
	started := time.Time{}
	for i := range pod.Status.ContainerStatuses {
		if running := pod.Status.ContainerStatuses[i].State.Running; running != nil {
			started = running.StartedAt.Time
		}
	}
	first := time.Time{}
	for i := range events {
		event := &events[i]
		object := event.InvolvedObject
		if event.Reason != "Killing" || object.UID != pod.UID || eventMoment(*event).Before(started) {
			continue
		}
		if first.IsZero() || eventMoment(*event).Before(first) {
			first = eventMoment(*event)
		}
	}
	return first
}

// lastEventOf is the latest event with this reason on this object that
// carries this message; zero when there is none.
func lastEventOf(events []corev1.Event, reason, object, message string) time.Time {
	last := time.Time{}
	for i := range events {
		event := &events[i]
		if event.Reason == reason && event.InvolvedObject.Name == object && event.Message == message {
			last = eventMoment(*event)
		}
	}
	return last
}

func takenTime(lease *coordinationv1.Lease) time.Time {
	if lease.Spec.AcquireTime == nil {
		return time.Time{}
	}
	return lease.Spec.AcquireTime.Time
}

func renewedTime(lease *coordinationv1.Lease) time.Time {
	if lease.Spec.RenewTime == nil {
		return time.Time{}
	}
	return lease.Spec.RenewTime.Time
}

// releaseNote says how the old holder let go of the Lease: it released it
// (the Lease was seen with no holder), it only recorded that it stopped
// leading, or it was never seen letting go before the new holder took over.
func releaseNote(released *coordinationv1.Lease, stopped time.Time) string {
	switch {
	case released == nil && stopped.IsZero():
		return "the Lease was never seen released before the new holder took it"
	case released == nil:
		return fmt.Sprintf("the old holder recorded that it stopped leading at %s", stopped.Format(time.RFC3339))
	default:
		return fmt.Sprintf("the Lease was seen released at %s", renewedTime(released).Format(time.RFC3339))
	}
}

// holdHealthRequest starts a Pod that opens a request on the health endpoint
// of the manager Pod target and never sends its body. It waits until the
// manager acknowledged the request and returns the Pod and the moment its
// connection was first seen established. The health server of the manager
// keeps a connection with an unfinished request open, and its Shutdown waits
// for every request to finish (controller-runtime, pkg/manager/server.go): a
// manager that waits for its runnables when it is asked to stop waits for
// this one until the kubelet kills it. The readiness probe of the helper
// succeeds exactly while its connection is established, so a Ready helper
// holds a request, and connectionHeld tells when the manager broke it.
func holdHealthRequest(t *testing.T, target *corev1.Pod) (*corev1.Pod, time.Time) {
	t.Helper()
	path, port, err := healthEndpoint(target)
	if err != nil {
		t.Fatalf("holding a request on Pod %s: %v", target.Name, err)
	}
	if target.Status.PodIP == "" {
		t.Fatalf("Pod %s has no IP yet", target.Name)
	}
	helper := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: holdPodName, Namespace: testNamespace},
		Spec: corev1.PodSpec{
			RestartPolicy:                corev1.RestartPolicyNever,
			AutomountServiceAccountToken: new(false),
			Containers: []corev1.Container{{
				Name:    "hold",
				Image:   busyboxImage,
				Command: []string{"sh", "-c", holdScript},
				Env: []corev1.EnvVar{
					{Name: "POD_IP", Value: target.Status.PodIP},
					{Name: "POD_PORT", Value: strconv.Itoa(port)},
					{Name: "REQUEST", Value: fmt.Sprintf(heldRequest, path)},
				},
				ReadinessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						Exec: &corev1.ExecAction{Command: []string{"sh", "-c", fmt.Sprintf(connectedProbe, target.Status.PodIP, port)}},
					},
					PeriodSeconds:    1,
					TimeoutSeconds:   2,
					SuccessThreshold: 1,
					FailureThreshold: 3,
				},
			}},
		},
	}
	t.Cleanup(func() {
		_ = client.IgnoreNotFound(k8sClient.Delete(context.Background(), helper))
	})
	if err := k8sClient.Create(context.Background(), helper); err != nil {
		t.Fatalf("creating Pod %s: %v", holdPodName, err)
	}
	var heldSince time.Time
	waitUntil(t, defaultWaitTimeout, "Pod "+holdPodName+" to hold its request on Pod "+target.Name, func() (bool, error) {
		var current corev1.Pod
		if err := k8sClient.Get(context.Background(), client.ObjectKeyFromObject(helper), &current); err != nil {
			return false, err
		}
		if ended := containerEnded(&current); ended != nil {
			t.Fatalf("Pod %s does not hold its request on Pod %s: its container ended at %s with exit code %d",
				holdPodName, target.Name, ended.FinishedAt.Format(time.RFC3339), ended.ExitCode)
		}
		held, changed := readyCondition(&current)
		if held {
			heldSince = changed
		}
		return held, nil
	})
	return helper, heldSince
}

// connectionHeld tells whether the helper Pod still has its connection to the
// manager, and since when its readiness has its current status.
func connectionHeld(ctx context.Context, helper *corev1.Pod) (held bool, changed time.Time, err error) {
	var current corev1.Pod
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(helper), &current); err != nil {
		return false, time.Time{}, err
	}
	held, changed = readyCondition(&current)
	return held, changed, nil
}

// readyCondition is the Ready condition of the Pod and the moment it last
// changed.
func readyCondition(pod *corev1.Pod) (bool, time.Time) {
	for i := range pod.Status.Conditions {
		condition := &pod.Status.Conditions[i]
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue, condition.LastTransitionTime.Time
		}
	}
	return false, time.Time{}
}

// containerEnded returns how the first container of the Pod ended, or nil
// while every container is running or still starting.
func containerEnded(pod *corev1.Pod) *corev1.ContainerStateTerminated {
	for i := range pod.Status.ContainerStatuses {
		if ended := pod.Status.ContainerStatuses[i].State.Terminated; ended != nil {
			return ended
		}
	}
	return nil
}

// healthEndpoint is the path and the port of the HTTP readiness probe of the
// manager Pod: the health server of the manager serves it.
func healthEndpoint(pod *corev1.Pod) (path string, port int, err error) {
	for i := range pod.Spec.Containers {
		probe := pod.Spec.Containers[i].ReadinessProbe
		if probe == nil || probe.HTTPGet == nil {
			continue
		}
		get := probe.HTTPGet
		if get.Port.Type == intstr.Int {
			return get.Path, get.Port.IntValue(), nil
		}
		port, err := namedPort(pod, get.Port.StrVal)
		return get.Path, port, err
	}
	return "", 0, fmt.Errorf("no container of Pod %s has an HTTP readiness probe", pod.Name)
}

// namedPort is the number of the container port of the Pod with this name.
func namedPort(pod *corev1.Pod, name string) (int, error) {
	for i := range pod.Spec.Containers {
		for _, port := range pod.Spec.Containers[i].Ports {
			if port.Name == name {
				return int(port.ContainerPort), nil
			}
		}
	}
	return 0, fmt.Errorf("no container of Pod %s has a port named %q", pod.Name, name)
}
