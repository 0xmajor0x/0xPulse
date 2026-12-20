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
	"os/exec"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// managerVersionLine is the message the manager logs at startup when the API
// server it talks to runs a supported minor. The line that warns about a
// server outside the minors carries the message of
// engine.CheckKubernetesVersion, which names it as well.
const managerVersionLine = "Kubernetes server version"

// TestManagerLoggedTheSupportedMinors reads the log of the manager Pod and
// requires the startup line that carries the version of the API server and
// the supported minors: the manager announces at startup which Kubernetes it
// runs on, so a cluster outside the supported range says so in the log
// instead of failing later in a reconcile (#43). Against a manager without
// that wiring the line does not exist, and the scenario fails on the
// assertion that looks for it.
//
// The scenario runs on every leg of the CI matrix, on the three minors of
// hack/k8s-versions.txt; it reads the server version itself, so the minor it
// expects is always the minor the cluster runs.
func TestManagerLoggedTheSupportedMinors(t *testing.T) {
	ctx := context.Background()
	gitVersion := kubectlServerGitVersion(t)
	podName := readyManagerPod(t, ctx)

	log := kubectlRun(t, "logs", "-n", systemNamespace, podName, "-c", managerContainer)

	// The minor the server runs: the first two dot-separated fields of the
	// gitVersion, without the leading v.
	parts := strings.SplitN(strings.TrimPrefix(gitVersion, "v"), ".", 3)
	if len(parts) < 2 {
		t.Fatalf("the gitVersion %q of the API server has no minor", gitVersion)
	}
	serverMinor := parts[0] + "." + parts[1]

	// One line that names the version, the server minor and every supported
	// minor: the info line of a supported server, or the warning line of one
	// outside the range, both carry all of it.
	var line string
	for _, candidate := range strings.Split(log, "\n") {
		if !strings.Contains(candidate, managerVersionLine) ||
			!strings.Contains(candidate, serverMinor) {
			continue
		}
		if slices.ContainsFunc(engine.SupportedKubernetesMinors, func(minor string) bool {
			return !strings.Contains(candidate, minor)
		}) {
			continue
		}
		line = candidate
		break
	}
	if line == "" {
		restarts := managerPodRestarts(t, ctx, podName)
		if restarts > 0 {
			t.Fatalf("the manager Pod %s restarted %d time(s) and its log carries no line with %q, "+
				"the server minor %s and the supported minors %v: the startup line is at the very start of "+
				"the log and the restart or its rotation scrolled it away; delete the Pod and run the "+
				"scenario against the fresh one",
				podName, restarts, managerVersionLine, serverMinor, engine.SupportedKubernetesMinors)
		}
		t.Fatalf("the log of the manager Pod %s carries no line with %q, the server minor %s and the "+
			"supported minors %v: the manager logs it once at startup (cmd/main.go, logServerVersion), "+
			"so a manager without that wiring fails here",
			podName, managerVersionLine, serverMinor, engine.SupportedKubernetesMinors)
	}
	t.Logf("the manager logged: %s", line)
}

// kubectlServerGitVersion returns the gitVersion of the API server, read the
// way hack/e2e.sh reads it: kubectl version --output=yaml, and the gitVersion
// under serverVersion cut out with awk.
func kubectlServerGitVersion(t *testing.T) string {
	t.Helper()
	out := kubectlRun(t, "version", "--output=yaml")
	ctx, cancel := context.WithTimeout(context.Background(), metricsReadTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "awk", `/^serverVersion:/{seen=1} seen && /gitVersion:/{print $2; exit}`)
	cmd.Stdin = strings.NewReader(out)
	gitVersion, err := cmd.Output()
	if err != nil {
		t.Fatalf("cutting the server gitVersion out of kubectl version --output=yaml: %v\n%s", err, out)
	}
	version := strings.TrimSpace(string(gitVersion))
	if version == "" {
		t.Fatalf("kubectl version --output=yaml printed no serverVersion gitVersion:\n%s", out)
	}
	return version
}

// readyManagerPod waits for a Running and Ready Pod of the manager Deployment
// in the namespace of the system and returns its name: the log the scenario
// reads is the one of the Pod that serves the suite.
func readyManagerPod(t *testing.T, ctx context.Context) string {
	t.Helper()
	deployKey := types.NamespacedName{Namespace: systemNamespace, Name: managerDeploymentName}
	var deploy appsv1.Deployment
	if err := k8sClient.Get(ctx, deployKey, &deploy); err != nil {
		t.Fatalf("getting Deployment %s: %v", managerDeploymentName, err)
	}
	if deploy.Spec.Selector == nil || len(deploy.Spec.Selector.MatchLabels) == 0 {
		t.Fatalf("Deployment %s selects no Pods", managerDeploymentName)
	}
	var podName string
	waitUntil(t, defaultWaitTimeout, "a Ready Pod of Deployment "+managerDeploymentName, func() (bool, error) {
		var pods corev1.PodList
		if err := k8sClient.List(ctx, &pods, client.InNamespace(systemNamespace),
			client.MatchingLabels(deploy.Spec.Selector.MatchLabels)); err != nil {
			return false, err
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			status := slices.IndexFunc(pod.Status.ContainerStatuses, func(s corev1.ContainerStatus) bool {
				return s.Name == managerContainer
			})
			if pod.Status.Phase == corev1.PodRunning && status >= 0 && pod.Status.ContainerStatuses[status].Ready {
				podName = pod.Name
				return true, nil
			}
		}
		return false, nil
	})
	return podName
}

// managerPodRestarts returns how often the manager container of a Pod has
// restarted: a Pod that restarted may have rotated the startup line out of
// the log kubectl reads.
func managerPodRestarts(t *testing.T, ctx context.Context, podName string) int32 {
	t.Helper()
	var pod corev1.Pod
	key := types.NamespacedName{Namespace: systemNamespace, Name: podName}
	if err := k8sClient.Get(ctx, key, &pod); err != nil {
		t.Fatalf("getting Pod %s: %v", podName, err)
	}
	status := slices.IndexFunc(pod.Status.ContainerStatuses, func(s corev1.ContainerStatus) bool {
		return s.Name == managerContainer
	})
	if status < 0 {
		return 0
	}
	return pod.Status.ContainerStatuses[status].RestartCount
}
