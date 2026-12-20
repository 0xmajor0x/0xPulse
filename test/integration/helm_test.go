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
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// The scenario installs the chart under one release, into a namespace of the
// same name. Every resource of the release is named after the release name
// and a hyphen (the "node-health-engine.fullname" helper of the chart): that
// prefix is what tells the objects of the release from the objects of the
// Kustomize deployment when the cluster is searched for what is left behind.
const (
	helmReleaseName = "nhe-it-helm"
	// helmDeployment is the name of the Deployment of the release.
	helmDeployment = helmReleaseName + "-node-health-engine"
	// helmTestName is the name of the Plugin and of the NodeTest that the
	// scenario runs through the Helm-installed manager.
	helmTestName = "helm-echo"
	// managerContainer is the name of the container of the manager, in the
	// Deployment of the Kustomize manifests and in the one of the chart.
	managerContainer = "manager"
	// helmInstallWait is how long helm waits for the manager of the release
	// to become available. helmTimeout bounds every call of helm.
	helmInstallWait = "240s"
	helmTimeout     = 5 * time.Minute
)

// TestHelmChartRunsACheck installs the chart with Helm into a namespace of
// its own, runs a check through the manager it deploys and uninstalls the
// release without leaving anything behind.
//
// helm lint cannot tell a Kubernetes field from a typo (NHE-30), and the
// server-side dry run of hack/e2e.sh only proves that the API server accepts
// the rendered objects. Whether the manager installed through Helm can work
// is what this scenario proves.
//
// The manager of the Kustomize deployment is scaled to 0 for the duration.
// The two managers elect their leaders in their own namespaces, so without
// that step both would be at work and the run would prove nothing about Helm.
//
// The scenario needs helm and the chart: it runs when the suite is started
// with HELM_CHART_DIR, which hack/e2e.sh sets when helm is on the host, and
// skips itself otherwise.
func TestHelmChartRunsACheck(t *testing.T) {
	if helmChartDir == "" {
		t.Skip("HELM_CHART_DIR is not set: helm is not installed, so the chart is neither installed nor run")
	}
	if _, err := exec.LookPath("helm"); err != nil {
		t.Fatalf("HELM_CHART_DIR is set to %s, but helm cannot be run: %v", helmChartDir, err)
	}
	ctx := context.Background()

	// A run of the suite that died before its cleanup leaves the release,
	// or at least its namespace, behind. What an uninstall cannot reach
	// then, because the deletion of the namespace took the storage of the
	// release with it, goes by hand.
	if err := helmUninstall(ctx); err != nil {
		t.Fatalf("removing the release a previous run left behind: %v", err)
	}
	if err := helmDeleteClusterObjects(ctx); err != nil {
		t.Fatalf("removing the objects a previous run left behind: %v", err)
	}
	if err := helmPoll(ctx, defaultWaitTimeout, "nothing of a previous run to be left", helmNothingLeft(ctx)); err != nil {
		t.Fatalf("cleaning up after a previous run: %v", err)
	}

	deployKey := types.NamespacedName{Namespace: systemNamespace, Name: managerDeploymentName}
	manager := helmReadManager(t, ctx, deployKey)

	// Registered first, so that it runs last: the suite gets its manager
	// back whatever the scenario ended with.
	t.Cleanup(func() {
		if err := helmGiveManagerBack(ctx, deployKey, manager.replicas); err != nil {
			t.Errorf("giving the suite its manager back: %v", err)
		}
	})

	if err := helmScale(ctx, deployKey, 0); err != nil {
		t.Fatalf("scaling Deployment %s to 0: %v", deployKey, err)
	}
	waitUntil(t, defaultWaitTimeout, fmt.Sprintf("the Pods of Deployment %s to be gone", deployKey), func() (bool, error) {
		names, err := helmManagerPods(ctx, manager.selector)
		if err != nil {
			return false, err
		}
		if len(names) > 0 {
			return false, fmt.Errorf("still present: %s", strings.Join(names, ", "))
		}
		return true, nil
	})

	// ran turns true once the check went through: a failure after that is one
	// of the assertions, which the manager log says nothing about.
	ran := false
	t.Cleanup(func() {
		if t.Failed() {
			// Taken before the uninstall takes the manager away: the
			// diagnostics of hack/e2e.sh read the Kustomize manager, which
			// was not the one at work.
			t.Logf("the release when the scenario failed:\n%s", helmDescribe(ctx, !ran))
		}
		if err := helmUninstall(ctx); err != nil {
			t.Errorf("uninstalling release %s: %v", helmReleaseName, err)
		}
		// What the scenario asserts about the uninstall: nothing that is
		// named after the release stays behind. A leftover is waited for and
		// reported here, never removed, so that it fails the scenario.
		if err := helmPoll(ctx, defaultWaitTimeout, "nothing of the release to be left", helmNothingLeft(ctx)); err != nil {
			t.Errorf("the uninstall did not remove everything: %v", err)
		} else {
			t.Logf("release %s is uninstalled: no ClusterRole, ClusterRoleBinding or namespace is named after it",
				helmReleaseName)
		}
	})

	helmInstall(t, ctx, manager.image)
	helmAssertClusterObjects(t, ctx)

	// A new NodeTest runs at once. A shell plugin that reports Pass is all
	// the scenario needs from the check.
	node := readyWorkerNodes(t)[0]
	helmCreateCheck(t, ctx, node)
	run := helmWaitForRun(t, ctx, node)
	if result := run.Status.Result; result == nil || result.Metrics["up"] != 1 {
		t.Errorf("CheckRun %s succeeded without the result of the plugin: %+v", run.Name, result)
	}
	helmWaitForVerdicts(t, ctx, node)
	ran = true

	// What the manager of the release runs with, read back from the cluster.
	helmAssertPodTemplate(t, ctx, manager.image)
	helmAssertManagerAway(t, ctx, deployKey, manager.selector)
	if !t.Failed() {
		t.Logf("CheckRun %s succeeded on %s through the Helm-installed manager %s", run.Name, node, manager.image)
	}
}

// suiteManager is what the scenario needs to set the manager of the Kustomize
// deployment aside and to give it back: how many replicas it runs, how its
// Pods are selected and which image it runs.
type suiteManager struct {
	replicas int32
	selector map[string]string
	image    string
}

// helmReplicas is how many Pods a Deployment is told to run. A Deployment
// without spec.replicas runs one.
func helmReplicas(spec *appsv1.DeploymentSpec) int32 {
	if spec.Replicas == nil {
		return 1
	}
	return *spec.Replicas
}

// helmReadManager reads the Deployment of the Kustomize manager before the
// scenario touches it. The image goes into the install, so that the manager
// of the release is the build under test and not the default of the chart.
func helmReadManager(t *testing.T, ctx context.Context, key types.NamespacedName) suiteManager {
	t.Helper()
	var deploy appsv1.Deployment
	if err := k8sClient.Get(ctx, key, &deploy); err != nil {
		t.Fatalf("getting Deployment %s: %v", key, err)
	}
	if deploy.Spec.Selector == nil || len(deploy.Spec.Selector.MatchLabels) == 0 {
		t.Fatalf("Deployment %s selects no Pods", key)
	}
	if helmReplicas(&deploy.Spec) == 0 {
		t.Fatalf("Deployment %s runs no replica: the suite has no manager to give back", key)
	}
	i := slices.IndexFunc(deploy.Spec.Template.Spec.Containers, func(c corev1.Container) bool {
		return c.Name == managerContainer
	})
	if i < 0 {
		t.Fatalf("Deployment %s has no container named %q", key, managerContainer)
	}
	return suiteManager{
		replicas: helmReplicas(&deploy.Spec),
		selector: deploy.Spec.Selector.MatchLabels,
		image:    deploy.Spec.Template.Spec.Containers[i].Image,
	}
}

// helmScale sets the replicas of the Deployment.
func helmScale(ctx context.Context, key types.NamespacedName, replicas int32) error {
	patch := fmt.Appendf(nil, `{"spec":{"replicas":%d}}`, replicas)
	return retryOnConflict(ctx, func() error {
		var deploy appsv1.Deployment
		if err := k8sClient.Get(ctx, key, &deploy); err != nil {
			return err
		}
		return k8sClient.Patch(ctx, &deploy, client.RawPatch(types.MergePatchType, patch))
	})
}

// helmGiveManagerBack scales the Kustomize manager to the replicas it ran
// with and waits until its rollout is complete: the scenarios that follow
// need a manager that works.
func helmGiveManagerBack(ctx context.Context, key types.NamespacedName, replicas int32) error {
	if err := helmScale(ctx, key, replicas); err != nil {
		return fmt.Errorf("scaling Deployment %s back to %d replica(s): %w", key, replicas, err)
	}
	desc := fmt.Sprintf("Deployment %s to run %d ready replica(s) again", key, replicas)
	return helmPoll(ctx, 2*defaultWaitTimeout, desc, func() (bool, error) {
		var deploy appsv1.Deployment
		if err := k8sClient.Get(ctx, key, &deploy); err != nil {
			return false, err
		}
		if deploy.Generation > deploy.Status.ObservedGeneration {
			return false, nil
		}
		// What `kubectl rollout status` waits for: the Pods are up to date,
		// ready and available.
		status := deploy.Status
		return status.Replicas == replicas && status.UpdatedReplicas == replicas &&
			status.ReadyReplicas == replicas && status.AvailableReplicas == replicas, nil
	})
}

// helmManagerPods returns the names of the Pods that the selector selects in the
// namespace of the system, the ones still terminating included.
func helmManagerPods(ctx context.Context, selector map[string]string) ([]string, error) {
	var pods corev1.PodList
	if err := k8sClient.List(ctx, &pods, client.InNamespace(systemNamespace),
		client.MatchingLabels(selector)); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(pods.Items))
	for i := range pods.Items {
		names = append(names, pods.Items[i].Name)
	}
	return names, nil
}

// helmAssertManagerAway checks that the Kustomize manager was still scaled
// away after the run was dispatched. With no Pod it cannot have dispatched
// it, which leaves the Helm-installed manager as the only one at work.
func helmAssertManagerAway(t *testing.T, ctx context.Context, key types.NamespacedName, selector map[string]string) {
	t.Helper()
	var deploy appsv1.Deployment
	if err := k8sClient.Get(ctx, key, &deploy); err != nil {
		t.Fatalf("getting Deployment %s: %v", key, err)
	}
	if replicas := helmReplicas(&deploy.Spec); replicas != 0 {
		t.Errorf("Deployment %s runs %d replica(s), want 0: the Kustomize manager was not scaled away", key, replicas)
	}
	names, err := helmManagerPods(ctx, selector)
	if err != nil {
		t.Fatalf("listing the Pods of Deployment %s: %v", key, err)
	}
	if len(names) > 0 {
		t.Errorf("the Kustomize manager has Pods while the scenario runs: %s", strings.Join(names, ", "))
	}
}

// helmRun runs helm and returns what it printed, also when it failed.
func helmRun(ctx context.Context, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, helmTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "helm", args...).CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("helm %s: %w", strings.Join(args, " "), err)
	}
	return string(out), nil
}

// helmSplitImage splits an image reference into the repository and the tag
// that the values image.repository and image.tag of the chart take. A
// reference without a tag names the tag "latest", the one the container
// runtime resolves it to. A reference pinned by a digest cannot be split.
func helmSplitImage(image string) (repository, tag string, err error) {
	if repository, _, pinned := strings.Cut(image, "@"); pinned {
		return "", "", fmt.Errorf("the image %s is pinned by a digest, which the chart cannot set: "+
			"image.repository and image.tag form a repository:tag", repository)
	}
	if i := strings.LastIndex(image, ":"); i > strings.LastIndex(image, "/") {
		return image[:i], image[i+1:], nil
	}
	return image, "latest", nil
}

// TestHelmSplitImage pins the cases of helmSplitImage. The scenario depends
// on them to install the image the Kustomize manager runs.
func TestHelmSplitImage(t *testing.T) {
	cases := []struct {
		image      string
		repository string
		tag        string
		wantErr    bool
	}{
		{image: "nodehealth-engine/manager:helm", repository: "nodehealth-engine/manager", tag: "helm"},
		{image: "nodehealth-engine/manager", repository: "nodehealth-engine/manager", tag: "latest"},
		{image: "registry:5000/nhe/manager:dev", repository: "registry:5000/nhe/manager", tag: "dev"},
		{image: "registry:5000/nhe/manager", repository: "registry:5000/nhe/manager", tag: "latest"},
		{image: "manager@sha256:0123456789abcdef", wantErr: true},
		{image: "", tag: "latest"},
	}
	for _, c := range cases {
		repository, tag, err := helmSplitImage(c.image)
		if c.wantErr {
			if err == nil {
				t.Errorf("helmSplitImage(%q) returned %q and %q, want an error", c.image, repository, tag)
			}
			continue
		}
		if err != nil || repository != c.repository || tag != c.tag {
			t.Errorf("helmSplitImage(%q) returned %q, %q and %v, want %q and %q",
				c.image, repository, tag, err, c.repository, c.tag)
		}
	}
}

// helmFlagIsOn reports whether args turn the boolean flag name on: the bare
// flag and name=true are on, name=false and its absence are off. The
// Kustomize manifests pass booleans bare and the chart passes them with an
// explicit value, so an assertion on a boolean flag of the manager accepts
// both forms. A flag given twice is taken from the last occurrence, as the
// flag package and extraArgs (values.yaml) treat it.
func helmFlagIsOn(args []string, name string) bool {
	on := false
	for _, arg := range args {
		switch arg {
		case name:
			// The bare flag: a boolean flag is true without a value.
			on = true
		case name + "=true":
			on = true
		case name + "=false":
			on = false
		}
	}
	return on
}

// TestHelmFlagIsOn pins the cases of helmFlagIsOn.
func TestHelmFlagIsOn(t *testing.T) {
	for _, c := range []struct {
		name string
		args []string
		want bool
	}{
		{"absent", []string{"--health-probe-bind-address=:8081"}, false},
		{"bare", []string{"--health-probe-bind-address=:8081", "--leader-elect"}, true},
		{"explicit true", []string{"--leader-elect=true"}, true},
		{"explicit false", []string{"--leader-elect=false"}, false},
		{"false after true", []string{"--leader-elect=true", "--leader-elect=false"}, false},
		{"a flag that starts with the name", []string{"--leader-elect-other=1"}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := helmFlagIsOn(c.args, "--leader-elect"); got != c.want {
				t.Errorf("helmFlagIsOn(%q, --leader-elect) = %t, want %t", c.args, got, c.want)
			}
		})
	}
}

// helmInstall installs the chart from helmChartDir as the release of the
// scenario and waits until the manager it deploys is available.
func helmInstall(t *testing.T, ctx context.Context, image string) {
	t.Helper()
	repository, tag, err := helmSplitImage(image)
	if err != nil {
		t.Fatal(err)
	}
	out, err := helmRun(ctx, "upgrade", "--install", helmReleaseName, helmChartDir,
		"--namespace", helmReleaseName, "--create-namespace",
		"--wait", "--timeout", helmInstallWait,
		"--set-string", "image.repository="+repository,
		"--set-string", "image.tag="+tag)
	if err != nil {
		t.Fatalf("installing the chart %s as release %s with the image %s: %v\n%s",
			helmChartDir, helmReleaseName, image, err, out)
	}
	t.Logf("installed the chart %s as release %s with the image %s:\n%s", helmChartDir, helmReleaseName, image, out)
}

// helmClusterScopedNames returns the ClusterRoles and the ClusterRoleBindings
// that are named after the release: the objects of the release that do not go
// with its namespace, so the ones an uninstall can leave behind.
func helmClusterScopedNames(ctx context.Context) ([]string, error) {
	var roles rbacv1.ClusterRoleList
	if err := k8sClient.List(ctx, &roles); err != nil {
		return nil, fmt.Errorf("listing ClusterRoles: %w", err)
	}
	var bindings rbacv1.ClusterRoleBindingList
	if err := k8sClient.List(ctx, &bindings); err != nil {
		return nil, fmt.Errorf("listing ClusterRoleBindings: %w", err)
	}
	prefix := helmReleaseName + "-"
	names := make([]string, 0, len(roles.Items)+len(bindings.Items))
	for _, role := range roles.Items {
		if strings.HasPrefix(role.Name, prefix) {
			names = append(names, "ClusterRole/"+role.Name)
		}
	}
	for _, binding := range bindings.Items {
		if strings.HasPrefix(binding.Name, prefix) {
			names = append(names, "ClusterRoleBinding/"+binding.Name)
		}
	}
	slices.Sort(names)
	return names, nil
}

// helmAssertClusterObjects checks that the release created the roles the
// manager needs outside its namespace. Without it the check after the
// uninstall would pass for a chart that has nothing to remove there.
func helmAssertClusterObjects(t *testing.T, ctx context.Context) {
	t.Helper()
	objects, err := helmClusterScopedNames(ctx)
	if err != nil {
		t.Fatal(err)
	}
	role := "ClusterRole/" + helmDeployment + "-manager-role"
	binding := "ClusterRoleBinding/" + helmDeployment + "-manager-rolebinding"
	for _, want := range []string{role, binding} {
		if !slices.Contains(objects, want) {
			t.Errorf("the release did not create %s; its objects outside the namespace are %s",
				want, strings.Join(objects, ", "))
		}
	}
	t.Logf("objects of the release outside its namespace: %s", strings.Join(objects, ", "))
}

// helmNothingLeft is a check for helmPoll that passes once nothing that is
// named after the release is left in the cluster. While it finds something,
// the ClusterRoles, the ClusterRoleBindings or the namespace of the release,
// it names what it found.
func helmNothingLeft(ctx context.Context) func() (bool, error) {
	return func() (bool, error) {
		objects, err := helmClusterScopedNames(ctx)
		if err != nil {
			return false, err
		}
		err = k8sClient.Get(ctx, types.NamespacedName{Name: helmReleaseName}, &corev1.Namespace{})
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return false, fmt.Errorf("getting namespace %s: %w", helmReleaseName, err)
		default:
			objects = append(objects, "Namespace/"+helmReleaseName)
		}
		if len(objects) > 0 {
			return false, fmt.Errorf("%s", strings.Join(objects, ", "))
		}
		return true, nil
	}
}

// helmDeleteClusterObjects deletes the ClusterRoles and the ClusterRoleBindings
// that are named after the release. Only what a previous run left behind gets
// removed this way; the uninstall of the scenario itself is held to remove
// everything on its own.
func helmDeleteClusterObjects(ctx context.Context) error {
	objects, err := helmClusterScopedNames(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, object := range objects {
		kind, name, _ := strings.Cut(object, "/")
		var target client.Object
		switch kind {
		case "ClusterRole":
			target = &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name}}
		case "ClusterRoleBinding":
			target = &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name}}
		default:
			continue
		}
		if err := client.IgnoreNotFound(k8sClient.Delete(ctx, target)); err != nil {
			errs = append(errs, fmt.Errorf("deleting %s: %w", object, err))
		}
	}
	return errors.Join(errs...)
}

// helmUninstall uninstalls the release and deletes its namespace. The
// namespace goes whatever became of the uninstall: it holds the Plugin and
// the NodeTest of the scenario.
func helmUninstall(ctx context.Context) error {
	var errs []error
	out, err := helmRun(ctx, "uninstall", helmReleaseName, "--namespace", helmReleaseName)
	switch {
	case err == nil:
	case strings.Contains(out, "release: not found"):
		// Nothing is installed, or an earlier uninstall went with the namespace.
	default:
		errs = append(errs, fmt.Errorf("uninstalling release %s: %w\n%s", helmReleaseName, err, out))
	}
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: helmReleaseName}}
	if err := client.IgnoreNotFound(k8sClient.Delete(ctx, namespace)); err != nil {
		errs = append(errs, fmt.Errorf("deleting namespace %s: %w", helmReleaseName, err))
	}
	return errors.Join(errs...)
}

// helmCreateCheck creates the Plugin and the NodeTest of the scenario in the
// namespace of the release. The NodeTest targets the node only.
func helmCreateCheck(t *testing.T, ctx context.Context, node string) {
	t.Helper()
	plugin := &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: helmTestName, Namespace: helmReleaseName},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{`echo '{"status":"Pass","summary":"helm ok","metrics":{"up":1}}'`},
			},
		},
	}
	if err := k8sClient.Create(ctx, plugin); err != nil {
		t.Fatalf("creating Plugin %s: %v", helmTestName, err)
	}
	test := &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: helmTestName, Namespace: helmReleaseName},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:       helmTestName,
			Schedule:     "@every 1h",
			NodeSelector: map[string]string{"kubernetes.io/hostname": node},
		},
	}
	if err := k8sClient.Create(ctx, test); err != nil {
		t.Fatalf("creating NodeTest %s: %v", helmTestName, err)
	}
}

// helmWaitForRun waits until a CheckRun of the NodeTest of the scenario
// succeeded on the node and returns it. A run that ends otherwise ends the
// wait at once, with what the engine recorded about it.
func helmWaitForRun(t *testing.T, ctx context.Context, node string) nodehealthv1alpha1.CheckRun {
	t.Helper()
	var succeeded, ended *nodehealthv1alpha1.CheckRun
	var runs nodehealthv1alpha1.CheckRunList
	desc := fmt.Sprintf("a CheckRun of NodeTest %s on %s to Succeed", helmTestName, node)
	waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
		if err := k8sClient.List(ctx, &runs, client.InNamespace(helmReleaseName), client.MatchingLabels{
			nodehealthv1alpha1.LabelTest: helmTestName,
			nodehealthv1alpha1.LabelNode: node,
		}); err != nil {
			return false, err
		}
		for i := range runs.Items {
			run := &runs.Items[i]
			switch {
			case run.Status.Phase == nodehealthv1alpha1.CheckRunSucceeded:
				succeeded = run.DeepCopy()
				return true, nil
			case run.Status.Phase.Final():
				ended = run.DeepCopy()
				return true, nil
			}
		}
		return false, nil
	})
	if succeeded == nil {
		if ended == nil {
			t.Fatalf("no CheckRun of NodeTest %s was created on %s", helmTestName, node)
		}
		t.Fatalf("CheckRun %s ended %s (%s) %s; the tail of the plugin output:\n%s",
			ended.Name, ended.Status.Phase, ended.Status.Reason, ended.Status.Message, ended.Status.Log)
	}
	return *succeeded
}

// helmWaitForVerdicts waits until the engine reports the check of the
// scenario as Pass on the node, in the status of the NodeTest and in the
// NodeHealth of the node. The NodeHealth is written after a run, through a
// rule of the ClusterRole that the run itself does not touch.
func helmWaitForVerdicts(t *testing.T, ctx context.Context, node string) {
	t.Helper()
	passing := func(verdict nodehealthv1alpha1.Verdict, failing bool) bool {
		return verdict == nodehealthv1alpha1.VerdictPass && !failing
	}
	desc := fmt.Sprintf("NodeTest %s and NodeHealth %s to report the check as Pass", helmTestName, node)
	waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
		var test nodehealthv1alpha1.NodeTest
		key := types.NamespacedName{Namespace: helmReleaseName, Name: helmTestName}
		if err := k8sClient.Get(ctx, key, &test); err != nil {
			return false, err
		}
		if !slices.ContainsFunc(test.Status.Nodes, func(s nodehealthv1alpha1.NodeState) bool {
			return s.Name == node && passing(s.Verdict, s.Failing)
		}) {
			return false, nil
		}
		var health nodehealthv1alpha1.NodeHealth
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: node}, &health); err != nil {
			return false, err
		}
		return slices.ContainsFunc(health.Status.Checks, func(c nodehealthv1alpha1.NodeCheckState) bool {
			return c.Namespace == helmReleaseName && c.Name == helmTestName && passing(c.Verdict, c.Failing)
		}), nil
	})
}

// helmAssertPodTemplate reads the Deployment of the release from the cluster
// and checks what its Pod runs with: the restricted Pod Security Standard,
// the toleration that keeps the manager on a node it tainted itself (NHE-29),
// leader election and the image of the build under test. helm lint accepted a
// Kubernetes field that does not exist, podSecurityContext, for a day
// (NHE-30): only the live object tells.
func helmAssertPodTemplate(t *testing.T, ctx context.Context, image string) {
	t.Helper()
	key := types.NamespacedName{Namespace: helmReleaseName, Name: helmDeployment}
	var deploy appsv1.Deployment
	if err := k8sClient.Get(ctx, key, &deploy); err != nil {
		t.Fatalf("getting Deployment %s: %v", key, err)
	}
	spec := deploy.Spec.Template.Spec
	// The API server defaults the Pod security context to an empty object,
	// so a chart that renders it under a key the API server does not know
	// shows as empty fields here. helm lint accepts such a key: the Pod
	// security context was rendered as podSecurityContext for a day (NHE-30).
	pod := spec.SecurityContext
	if pod == nil || pod.RunAsNonRoot == nil || !*pod.RunAsNonRoot ||
		pod.SeccompProfile == nil || pod.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("Deployment %s: spec.template.spec.securityContext is %s, want runAsNonRoot true and "+
			"seccompProfile type RuntimeDefault; an empty context means the chart rendered it under another "+
			"key, such as podSecurityContext (NHE-30)", key, podSecurityText(pod))
	}
	i := slices.IndexFunc(spec.Containers, func(c corev1.Container) bool {
		return c.Name == managerContainer
	})
	if i < 0 {
		t.Fatalf("Deployment %s has no container named %q", key, managerContainer)
	}
	container := spec.Containers[i]
	if container.Image != image {
		t.Errorf("Deployment %s runs the image %s, want %s, the image of the build under test", key, container.Image, image)
	}
	if security := container.SecurityContext; security == nil {
		t.Errorf("Deployment %s: the %s container has no securityContext", key, managerContainer)
	} else {
		if security.ReadOnlyRootFilesystem == nil || !*security.ReadOnlyRootFilesystem {
			t.Errorf("Deployment %s: securityContext.readOnlyRootFilesystem of the %s container is %s, want true",
				key, managerContainer, helmBool(security.ReadOnlyRootFilesystem))
		}
		if security.AllowPrivilegeEscalation == nil || *security.AllowPrivilegeEscalation {
			t.Errorf("Deployment %s: securityContext.allowPrivilegeEscalation of the %s container is %s, want false",
				key, managerContainer, helmBool(security.AllowPrivilegeEscalation))
		}
		var dropped []corev1.Capability
		if security.Capabilities != nil {
			dropped = security.Capabilities.Drop
		}
		if !slices.Contains(dropped, "ALL") {
			t.Errorf("Deployment %s: the %s container drops the capabilities %v, want ALL", key, managerContainer, dropped)
		}
	}
	if n := len(spec.Tolerations); n == 0 {
		t.Errorf("Deployment %s has no toleration, want the last one to be the keyless Exists for NoExecute", key)
	} else if last := spec.Tolerations[n-1]; last.Key != "" ||
		last.Operator != corev1.TolerationOpExists || last.Effect != corev1.TaintEffectNoExecute {
		t.Errorf("Deployment %s: the last toleration is %+v, want the keyless Exists for NoExecute "+
			"that keeps the manager on a node it tainted itself", key, last)
	}
	if !helmFlagIsOn(container.Args, "--leader-elect") {
		t.Errorf("Deployment %s: the args of the %s container are %q, want --leader-elect or --leader-elect=true among them",
			key, managerContainer, container.Args)
	}
}

// helmBool is the value a bool pointer carries, or "nil" when it is nil.
func helmBool(value *bool) string {
	if value == nil {
		return "nil"
	}
	return strconv.FormatBool(*value)
}

// podSecurityText describes the fields of the Pod security context the
// scenario checks.
func podSecurityText(pod *corev1.PodSecurityContext) string {
	if pod == nil {
		return "not set"
	}
	profile := "nil"
	if pod.SeccompProfile != nil {
		profile = string(pod.SeccompProfile.Type)
	}
	return fmt.Sprintf("runAsNonRoot %s and seccompProfile %s", helmBool(pod.RunAsNonRoot), profile)
}

// helmPoll is waitUntil for the cleanup of the scenario: the timeout comes
// back as an error instead of failing the test, so that the steps after it
// still run.
func helmPoll(ctx context.Context, timeout time.Duration, desc string, check func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ok, err := check()
		switch {
		case err != nil:
			lastErr = err
		case ok:
			return nil
		}
		time.Sleep(pollInterval)
	}
	if lastErr != nil {
		return fmt.Errorf("timed out after %s waiting for %s: %w", timeout, desc, lastErr)
	}
	return fmt.Errorf("timed out after %s waiting for %s", timeout, desc)
}

// helmDescribe reports the state of the release for the log of a failed
// scenario: the Deployment and its Pods and the CheckRuns, and with
// withLogs the last lines of the manager log as well.
func helmDescribe(ctx context.Context, withLogs bool) string {
	var lines []string
	key := types.NamespacedName{Namespace: helmReleaseName, Name: helmDeployment}
	var deploy appsv1.Deployment
	if err := k8sClient.Get(ctx, key, &deploy); err != nil {
		lines = append(lines, fmt.Sprintf("Deployment %s: %v", key, err))
	} else {
		status := deploy.Status
		lines = append(lines, fmt.Sprintf("Deployment %s: replicas=%d updated=%d ready=%d available=%d unavailable=%d",
			key, status.Replicas, status.UpdatedReplicas, status.ReadyReplicas, status.AvailableReplicas,
			status.UnavailableReplicas))
		for _, condition := range status.Conditions {
			lines = append(lines, fmt.Sprintf("  condition %s=%s (%s): %s",
				condition.Type, condition.Status, condition.Reason, condition.Message))
		}
	}
	var pods corev1.PodList
	if err := k8sClient.List(ctx, &pods, client.InNamespace(helmReleaseName)); err != nil {
		lines = append(lines, fmt.Sprintf("Pods in %s: %v", helmReleaseName, err))
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		lines = append(lines, fmt.Sprintf("Pod %s: %s on %s; %s",
			pod.Name, pod.Status.Phase, pod.Spec.NodeName, helmContainerStates(pod.Status.ContainerStatuses)))
	}
	var runs nodehealthv1alpha1.CheckRunList
	if err := k8sClient.List(ctx, &runs, client.InNamespace(helmReleaseName)); err != nil {
		lines = append(lines, fmt.Sprintf("CheckRuns in %s: %v", helmReleaseName, err))
	}
	for i := range runs.Items {
		run := &runs.Items[i]
		lines = append(lines, fmt.Sprintf("CheckRun %s: %s (%s) %s",
			run.Name, run.Status.Phase, run.Status.Reason, run.Status.Message))
	}
	if !withLogs || len(pods.Items) == 0 {
		return strings.Join(lines, "\n")
	}
	return strings.Join(append(lines, helmManagerLogs(ctx, pods.Items)), "\n")
}

// helmContainerStates describes the containers of a Pod: whether each runs,
// waits or terminated, and why.
func helmContainerStates(statuses []corev1.ContainerStatus) string {
	states := make([]string, 0, len(statuses))
	for _, status := range statuses {
		state := "waiting"
		switch {
		case status.State.Running != nil:
			state = "running"
		case status.State.Terminated != nil:
			state = "terminated (" + status.State.Terminated.Reason + ")"
		case status.State.Waiting != nil:
			state = "waiting (" + status.State.Waiting.Reason + ")"
		}
		states = append(states, fmt.Sprintf("%s %s, restarted %d time(s)", status.Name, state, status.RestartCount))
	}
	if len(states) == 0 {
		return "no container status"
	}
	return strings.Join(states, "; ")
}

// helmManagerLogs returns the last lines of the manager log of every Pod that
// runs the manager.
func helmManagerLogs(ctx context.Context, pods []corev1.Pod) string {
	clientset, err := helmClientset()
	if err != nil {
		return "Logs of the manager: " + err.Error()
	}
	var logs []string
	tail := int64(60)
	for i := range pods {
		pod := &pods[i]
		if slices.ContainsFunc(pod.Spec.Containers, func(c corev1.Container) bool {
			return c.Name == managerContainer
		}) {
			logs = append(logs, helmPodLog(ctx, clientset, pod, tail))
		}
	}
	if len(logs) == 0 {
		return "Logs of the manager: no Pod of the release runs the manager"
	}
	return strings.Join(logs, "\n")
}

// helmPodLog returns the last lines of the log of the manager container of a Pod.
func helmPodLog(ctx context.Context, clientset *kubernetes.Clientset, pod *corev1.Pod, tail int64) string {
	// A hung kubelet must not hang the report.
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	options := &corev1.PodLogOptions{Container: managerContainer, TailLines: &tail}
	stream, err := clientset.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, options).Stream(ctx)
	if err != nil {
		return fmt.Sprintf("Logs of Pod %s: %v", pod.Name, err)
	}
	text, readErr := io.ReadAll(io.LimitReader(stream, 64<<10))
	closeErr := stream.Close()
	lines := []string{fmt.Sprintf("--- Logs of Pod %s (%s) ---", pod.Name, pod.Status.Phase), string(text)}
	if readErr != nil {
		lines = append(lines, fmt.Sprintf("reading the logs failed: %v", readErr))
	}
	if closeErr != nil {
		lines = append(lines, fmt.Sprintf("closing the log stream failed: %v", closeErr))
	}
	return strings.Join(lines, "\n")
}

// helmClientset builds the typed client of client-go from the kubeconfig the
// suite reads. It is the only client of the suite that reads Pod logs.
func helmClientset() (*kubernetes.Clientset, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if explicit := os.Getenv("KUBECONFIG"); explicit != "" {
		loadingRules.ExplicitPath = explicit
	}
	restConfig, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		loadingRules, &clientcmd.ConfigOverrides{},
	).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("loading the kubeconfig: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("building the clientset: %w", err)
	}
	return clientset, nil
}
