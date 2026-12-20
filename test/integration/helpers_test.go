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
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

const (
	defaultNamespace       = "nhe-it"
	defaultTaintsImage     = "nodehealth-engine/plugin-taints:dev"
	defaultParamsImage     = "nodehealth-engine/plugin-params:dev"
	defaultBusyboxImage    = "busybox:1.36"
	defaultSystemNamespace = "node-health-engine-system"
	pollInterval           = 500 * time.Millisecond
	defaultWaitTimeout     = 90 * time.Second
	defaultLoadTestCount   = 300
	// scenarioLabel is the one marker of the suite on cluster-scoped
	// objects: every Node a scenario creates on purpose carries it, whatever
	// the value of the label - the key alone is the marker, so a new
	// scenario only has to set it. The guard of TestMain
	// (removeStaleScenarioNodes) removes whatever a killed run left behind;
	// a Node of a user of the cluster never carries a key under nhe.io/, so
	// the guard cannot touch one.
	scenarioLabel = "nhe.io/scenario"
)

// managerDeploymentName is the name of the Deployment of the engine in the
// system namespace.
const managerDeploymentName = "node-health-engine-controller-manager"

var (
	k8sClient       client.WithWatch
	testNamespace   string
	taintsImage     string
	paramsImage     string
	busyboxImage    string
	systemNamespace string
	clusterRoleName string
	// helmChartDir is the directory of the Helm chart, set by hack/e2e.sh when
	// helm is on the host. The Helm scenario runs only when it is set.
	helmChartDir string
	// loadTestEnabled and loadTestCount are read by the dispatcher load
	// scenario (load_test.go); without LOAD_TEST the scenario logs one line
	// and returns, because it loads the cluster on purpose.
	loadTestEnabled bool
	loadTestCount   = defaultLoadTestCount
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func TestMain(m *testing.M) {
	testNamespace = envOr("INTEGRATION_NAMESPACE", defaultNamespace)
	taintsImage = envOr("TAINTS_PLUGIN_IMAGE", defaultTaintsImage)
	paramsImage = envOr("PARAMS_PLUGIN_IMAGE", defaultParamsImage)
	busyboxImage = envOr("BUSYBOX_IMAGE", defaultBusyboxImage)
	systemNamespace = envOr("SYSTEM_NAMESPACE", defaultSystemNamespace)
	clusterRoleName = testNamespace + "-plugin-taints"
	helmChartDir = envOr("HELM_CHART_DIR", "")
	// The dispatcher load scenario is opt-in: LOAD_TEST=1 (or true) enables
	// it, LOAD_TESTS sets the number of NodeTests it creates. `make e2e`
	// never sets either variable.
	loadTestEnabled, _ = strconv.ParseBool(envOr("LOAD_TEST", "false"))
	if n, err := strconv.Atoi(envOr("LOAD_TESTS", "")); err == nil && n > 0 {
		loadTestCount = n
	}

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(nodehealthv1alpha1.AddToScheme(scheme))

	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if explicit := os.Getenv("KUBECONFIG"); explicit != "" {
		loadingRules.ExplicitPath = explicit
	}
	restCfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		loadingRules, &clientcmd.ConfigOverrides{},
	).ClientConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load kubeconfig: %v\n", err)
		os.Exit(1)
	}

	// One client for everything: the queue scenarios also watch CheckRuns
	// through it, which only a client with Watch can.
	k8sClient, err = client.NewWithWatch(restCfg, client.Options{Scheme: scheme})
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to build k8s client: %v\n", err)
		os.Exit(1)
	}

	ctx := context.Background()
	// The net under the cleanups of the scenarios runs before anything is
	// created: what a killed run of the suite left behind joins the targets
	// of every NodeTest without a nodeSelector, so this run would measure
	// the wrong thing over it (#144).
	if _, err := removeStaleScenarioNodes(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "stale scenario Nodes are left on the cluster: %v\n", err)
		os.Exit(1)
	}
	if err := setupTestNamespace(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "failed to set up integration namespace %q: %v\n", testNamespace, err)
		os.Exit(1)
	}

	code := m.Run()

	if err := teardownTestNamespace(context.Background()); err != nil {
		fmt.Fprintf(os.Stderr, "warning: teardown failed: %v\n", err)
	}
	os.Exit(code)
}

func setupTestNamespace(ctx context.Context) error {
	// A previous run deletes the namespace when it exits, and nothing can be
	// created in a namespace that is terminating. Remove what is left of it
	// and wait until it is gone, so that one run can follow the other at once.
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testNamespace}}
	if err := client.IgnoreNotFound(k8sClient.Delete(ctx, ns)); err != nil {
		return err
	}
	if err := waitForNamespaceGone(ctx); err != nil {
		return err
	}
	if err := k8sClient.Create(ctx, ns); err != nil {
		return err
	}
	sa := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: "plugin-taints", Namespace: testNamespace},
	}
	if err := k8sClient.Create(ctx, sa); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	cr := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: clusterRoleName},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{""},
			Resources: []string{"nodes"},
			Verbs:     []string{"get"},
		}},
	}
	if err := k8sClient.Create(ctx, cr); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	crb := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: clusterRoleName},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     clusterRoleName,
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      "plugin-taints",
			Namespace: testNamespace,
		}},
	}
	if err := k8sClient.Create(ctx, crb); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	return nil
}

// waitForNamespaceGone waits until the integration namespace no longer
// exists. The API server deletes a namespace in the background: it stays in
// phase Terminating until every object in it is gone.
func waitForNamespaceGone(ctx context.Context) error {
	deadline := time.Now().Add(defaultWaitTimeout)
	for {
		err := k8sClient.Get(ctx, types.NamespacedName{Name: testNamespace}, &corev1.Namespace{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("namespace %s is still being deleted after %s", testNamespace, defaultWaitTimeout)
		}
		time.Sleep(pollInterval)
	}
}

// staleScenarioTimeout bounds how long removeStaleScenarioNodes waits for
// the Nodes it deleted to be gone from the API.
const staleScenarioTimeout = 60 * time.Second

// removeStaleScenarioNodes deletes every Node that carries scenarioLabel, the
// marker of the suite, whatever the value of the label, and waits until they
// are gone: the net under the cleanups of the scenarios, which a killed run
// (a timeout, a cancelled job, a Ctrl-C) never runs. A fake Node that leaks
// joins the targets of every NodeTest without a nodeSelector, so a run of
// the suite over the leftovers of the last one measures the wrong thing
// (#144). A Node without the label is never touched. It returns how many
// distinct Nodes it deleted and logs that count, 0 on a clean cluster. An
// error - a delete that failed, Nodes still there at the deadline - names
// what was left, and TestMain ends the suite over it: over leftover targets
// the suite would lie.
func removeStaleScenarioNodes(ctx context.Context) (int, error) {
	deadline := time.Now().Add(staleScenarioTimeout)
	removed := 0
	counted := map[string]bool{}
	for {
		var stale corev1.NodeList
		if err := k8sClient.List(ctx, &stale, client.HasLabels([]string{scenarioLabel})); err != nil {
			return removed, fmt.Errorf("listing stale scenario Nodes: %w", err)
		}
		if len(stale.Items) == 0 {
			fmt.Printf("removed %d stale scenario Node(s)\n", removed)
			return removed, nil
		}
		if time.Now().After(deadline) {
			return removed, fmt.Errorf("%d stale scenario Node(s) still present after %s: %s",
				len(stale.Items), staleScenarioTimeout, staleNodeNames(stale.Items))
		}
		for i := range stale.Items {
			node := &stale.Items[i]
			if err := k8sClient.Delete(ctx, node); err != nil && !apierrors.IsNotFound(err) {
				return removed, fmt.Errorf("deleting stale scenario Node %s: %w", node.Name, err)
			}
			// A Node whose delete hangs on a finalizer is listed again on
			// the next pass: it is counted once, whatever it costs the
			// deadline.
			if !counted[node.Name] {
				counted[node.Name] = true
				removed++
			}
		}
		time.Sleep(pollInterval)
	}
}

// staleNodeNames renders up to five names of the given Nodes and, when there
// are more, how many, so the message of the guard stays bounded even when a
// whole fleet of fake Nodes survived.
func staleNodeNames(nodes []corev1.Node) string {
	const maxNames = 5
	names := make([]string, 0, min(len(nodes), maxNames))
	for i := range nodes {
		if len(names) == maxNames {
			break
		}
		names = append(names, nodes[i].Name)
	}
	if len(nodes) > maxNames {
		return fmt.Sprintf("%s, and %d more", strings.Join(names, ", "), len(nodes)-maxNames)
	}
	return strings.Join(names, ", ")
}

func teardownTestNamespace(ctx context.Context) error {
	binding := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: clusterRoleName}}
	_ = client.IgnoreNotFound(k8sClient.Delete(ctx, binding))
	role := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: clusterRoleName}}
	_ = client.IgnoreNotFound(k8sClient.Delete(ctx, role))
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testNamespace}}
	return client.IgnoreNotFound(k8sClient.Delete(ctx, ns))
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, check func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ok, err := check()
		if err != nil {
			lastErr = err
		} else if ok {
			return
		}
		time.Sleep(pollInterval)
	}
	if lastErr != nil {
		t.Fatalf("timed out after %s waiting for %s (last error: %v)", timeout, desc, lastErr)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, desc)
}

func readyWorkerNodes(t *testing.T) []string {
	t.Helper()
	var nodes corev1.NodeList
	if err := k8sClient.List(context.Background(), &nodes); err != nil {
		t.Fatalf("listing nodes: %v", err)
	}
	var workers []string
	for i := range nodes.Items {
		n := &nodes.Items[i]
		if engine.IsControlPlane(n) {
			continue
		}
		if engine.KubeletState(n).Ready {
			workers = append(workers, n.Name)
		}
	}
	if len(workers) == 0 {
		t.Fatal("no Ready worker nodes found in cluster")
	}
	return workers
}

func controlPlaneNodeName(t *testing.T) string {
	t.Helper()
	var nodes corev1.NodeList
	if err := k8sClient.List(context.Background(), &nodes); err != nil {
		t.Fatalf("listing nodes: %v", err)
	}
	for i := range nodes.Items {
		if engine.IsControlPlane(&nodes.Items[i]) {
			return nodes.Items[i].Name
		}
	}
	t.Fatal("no control-plane node found in cluster")
	return ""
}

// workerWithoutManager returns the first Ready worker that does not run a Pod
// of the controller manager Deployment. The manager tolerates every NoExecute
// taint (not-ready and unreachable for 300 s, then a keyless Exists/NoExecute,
// config/manager/manager.yaml), so an engine taint on its node no longer
// evicts it. The helper still keeps the manager off the node under test: the
// scenario taints that node with NoSchedule, which the manager does not
// tolerate, so a manager Pod that restarts while the taint is on cannot be
// replaced there and the leader lease moves in the middle of the test; its
// restarts and logs also stay out of what the scenario measures. The first
// worker is returned when the Deployment or its Pods cannot be read, or when
// every worker runs a manager Pod.
func workerWithoutManager(t *testing.T, workers []string) string {
	t.Helper()
	ctx := context.Background()
	var deploy appsv1.Deployment
	deployKey := types.NamespacedName{Namespace: systemNamespace, Name: managerDeploymentName}
	if err := k8sClient.Get(ctx, deployKey, &deploy); err != nil || deploy.Spec.Selector == nil {
		return workers[0]
	}
	var pods corev1.PodList
	if err := k8sClient.List(ctx, &pods, client.InNamespace(systemNamespace),
		client.MatchingLabels(deploy.Spec.Selector.MatchLabels)); err != nil {
		return workers[0]
	}
	managed := make(map[string]bool, len(pods.Items))
	for i := range pods.Items {
		managed[pods.Items[i].Spec.NodeName] = true
	}
	for _, worker := range workers {
		if !managed[worker] {
			return worker
		}
	}
	return workers[0]
}

func createPlugin(t *testing.T, plugin *nodehealthv1alpha1.Plugin) {
	t.Helper()
	plugin.Namespace = testNamespace
	if err := k8sClient.Create(context.Background(), plugin); err != nil {
		t.Fatalf("creating Plugin %s: %v", plugin.Name, err)
	}
}

func createNodeTest(t *testing.T, test *nodehealthv1alpha1.NodeTest) {
	t.Helper()
	test.Namespace = testNamespace
	if err := k8sClient.Create(context.Background(), test); err != nil {
		t.Fatalf("creating NodeTest %s: %v", test.Name, err)
	}
}

func createCheckRun(t *testing.T, run *nodehealthv1alpha1.CheckRun) {
	t.Helper()
	run.Namespace = testNamespace
	if err := k8sClient.Create(context.Background(), run); err != nil {
		t.Fatalf("creating CheckRun %s: %v", run.Name, err)
	}
}

// updateNodeTest applies mutate to the NodeTest and returns the stored
// object. The write is repeated on a conflict: the engine writes the status
// of the same object whenever a run of the test changes phase.
func updateNodeTest(t *testing.T, name string, mutate func(*nodehealthv1alpha1.NodeTest)) *nodehealthv1alpha1.NodeTest {
	t.Helper()
	key := types.NamespacedName{Namespace: testNamespace, Name: name}
	var updated *nodehealthv1alpha1.NodeTest
	err := retryOnConflict(context.Background(), func() error {
		updated = &nodehealthv1alpha1.NodeTest{}
		if err := k8sClient.Get(context.Background(), key, updated); err != nil {
			return err
		}
		mutate(updated)
		return k8sClient.Update(context.Background(), updated)
	})
	if err != nil {
		t.Fatalf("updating NodeTest %s: %v", name, err)
	}
	return updated
}

// updatePlugin applies mutate to the Plugin and returns the stored object.
// Like updateNodeTest it repeats the write on a conflict.
func updatePlugin(t *testing.T, name string, mutate func(*nodehealthv1alpha1.Plugin)) *nodehealthv1alpha1.Plugin {
	t.Helper()
	key := types.NamespacedName{Namespace: testNamespace, Name: name}
	var updated *nodehealthv1alpha1.Plugin
	err := retryOnConflict(context.Background(), func() error {
		updated = &nodehealthv1alpha1.Plugin{}
		if err := k8sClient.Get(context.Background(), key, updated); err != nil {
			return err
		}
		mutate(updated)
		return k8sClient.Update(context.Background(), updated)
	})
	if err != nil {
		t.Fatalf("updating Plugin %s: %v", name, err)
	}
	return updated
}

func triggerTest(t *testing.T, name, nonce string) {
	t.Helper()
	ctx := context.Background()
	err := retryOnConflict(ctx, func() error {
		var nt nodehealthv1alpha1.NodeTest
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: name}, &nt); err != nil {
			return err
		}
		if nt.Annotations == nil {
			nt.Annotations = map[string]string{}
		}
		nt.Annotations[nodehealthv1alpha1.AnnotationTrigger] = nonce
		return k8sClient.Update(ctx, &nt)
	})
	if err != nil {
		t.Fatalf("annotating NodeTest %s with trigger %q: %v", name, nonce, err)
	}
}

func waitForRunFinal(t *testing.T, name string, timeout time.Duration) *nodehealthv1alpha1.CheckRun {
	t.Helper()
	var run nodehealthv1alpha1.CheckRun
	key := types.NamespacedName{Namespace: testNamespace, Name: name}
	waitUntil(t, timeout, fmt.Sprintf("CheckRun %s to finish", name), func() (bool, error) {
		if err := k8sClient.Get(context.Background(), key, &run); err != nil {
			return false, err
		}
		return run.Status.Phase.Final(), nil
	})
	return &run
}

// waitForRunOwner waits until the API server serves the CheckRun with its
// NodeTest (the one named by spec.test) as its controller owner, and returns
// the fresh object. The engine writes the refusal of a run first and patches
// the owner in right after, so the object waitForRunFinal returns is a
// snapshot that can fall between the two writes; assertions about ownership
// read the run as it is served once the owner patch is in.
func waitForRunOwner(t *testing.T, run *nodehealthv1alpha1.CheckRun,
	timeout time.Duration) *nodehealthv1alpha1.CheckRun {
	t.Helper()
	key := types.NamespacedName{Namespace: run.Namespace, Name: run.Name}
	desc := fmt.Sprintf("CheckRun %s to be owned by its NodeTest %q (the refusal is written before the owner patch)",
		run.Name, run.Spec.Test)
	var fresh nodehealthv1alpha1.CheckRun
	waitUntil(t, timeout, desc, func() (bool, error) {
		if err := k8sClient.Get(context.Background(), key, &fresh); err != nil {
			return false, err
		}
		controller := metav1.GetControllerOf(&fresh)
		return controller != nil && controller.Name == run.Spec.Test, nil
	})
	return &fresh
}

// waitForQueuedBehind waits for the state a queue scenario starts from: the
// engine has dispatched running (it is in phase Running) and waiting, a run
// of the same NodeTest whose maxConcurrentRuns is used up by running, is
// still queued. The engine writes phase Running and startedTime in one
// status update. When waiting was dispatched anyway the check reports the
// broken limit instead of letting the wait end in a bare timeout; the same
// goes for a running that finished before it was seen.
func waitForQueuedBehind(t *testing.T, running, waiting string) {
	t.Helper()
	key := func(name string) types.NamespacedName {
		return types.NamespacedName{Namespace: testNamespace, Name: name}
	}
	ctx := context.Background()
	desc := fmt.Sprintf("CheckRun %s to run while CheckRun %s is queued", running, waiting)
	waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
		var active, queued nodehealthv1alpha1.CheckRun
		if err := k8sClient.Get(ctx, key(running), &active); err != nil {
			return false, err
		}
		if err := k8sClient.Get(ctx, key(waiting), &queued); err != nil {
			return false, err
		}
		switch {
		case queued.Status.StartedTime != nil:
			return false, fmt.Errorf("CheckRun %s was dispatched (startedTime %s) while CheckRun %s is %s: "+
				"maxConcurrentRuns is not honoured", waiting, queued.Status.StartedTime, running, active.Status.Phase)
		case active.Status.Phase.Final():
			return false, fmt.Errorf("CheckRun %s finished (%s) before it was seen Running", running, active.Status.Phase)
		}
		return active.Status.Phase == nodehealthv1alpha1.CheckRunRunning, nil
	})
}

// waitForReconcileAfter waits until the engine has reconciled the NodeTest
// after this call, and so after everything that was written to it before.
// It is the barrier for facts that leave no trace: the engine skips a
// repeated trigger nonce without writing the status, so "it created no run"
// can only be asserted once a later reconcile is known to have happened.
// The reconcile is made observable by mutate, a spec change that bumps
// metadata.generation, which the engine reports in status.observedGeneration.
func waitForReconcileAfter(t *testing.T, name string, mutate func(*nodehealthv1alpha1.NodeTest)) {
	t.Helper()
	ctx := context.Background()
	key := types.NamespacedName{Namespace: testNamespace, Name: name}
	var before nodehealthv1alpha1.NodeTest
	if err := k8sClient.Get(ctx, key, &before); err != nil {
		t.Fatalf("getting NodeTest %s: %v", name, err)
	}
	changed := updateNodeTest(t, name, mutate)
	if changed.Generation <= before.Generation {
		t.Fatalf("updating NodeTest %s left metadata.generation at %d, so no reconcile can be observed",
			name, changed.Generation)
	}
	desc := fmt.Sprintf("NodeTest %s to be reconciled at generation %d", name, changed.Generation)
	waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
		var nt nodehealthv1alpha1.NodeTest
		if err := k8sClient.Get(ctx, key, &nt); err != nil {
			return false, err
		}
		return nt.Status.ObservedGeneration >= changed.Generation, nil
	})
}

// waitForPluginObserved waits until the NodeTest controller reports that it
// read the Plugin of the NodeTest at the resourceVersion the Plugin has now
// (status.observedPluginResourceVersion). It is the barrier after a Plugin is
// changed: the controller and the dispatcher read Plugins from the same cache
// of the manager, so a CheckRun created afterwards is dispatched with the
// Plugin as of that version or a later one. Nothing on the NodeTest changes by
// itself when a Plugin is updated, which is why the field exists.
//
// The version is read from the Plugin on every pass instead of being taken
// from the update that changed it: the Plugin controller writes the status of
// the Plugin right after such an update, which moves its resourceVersion on.
func waitForPluginObserved(t *testing.T, name string) {
	t.Helper()
	ctx := context.Background()
	key := types.NamespacedName{Namespace: testNamespace, Name: name}
	desc := fmt.Sprintf("NodeTest %s to report the resourceVersion its Plugin has now", name)
	waitUntil(t, defaultWaitTimeout, desc, func() (bool, error) {
		var nt nodehealthv1alpha1.NodeTest
		if err := k8sClient.Get(ctx, key, &nt); err != nil {
			return false, err
		}
		var plugin nodehealthv1alpha1.Plugin
		pluginKey := types.NamespacedName{Namespace: testNamespace, Name: nt.Spec.Plugin}
		if err := k8sClient.Get(ctx, pluginKey, &plugin); err != nil {
			return false, err
		}
		if got := nt.Status.ObservedPluginResourceVersion; got != plugin.ResourceVersion {
			return false, fmt.Errorf("status.observedPluginResourceVersion is %q, want %q: the NodeTest controller did not "+
				"report the Plugin it read", got, plugin.ResourceVersion)
		}
		return true, nil
	})
}

func taintNode(t *testing.T, nodeName string, taint corev1.Taint) {
	t.Helper()
	ctx := context.Background()
	err := retryOnConflict(ctx, func() error {
		var node corev1.Node
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
			return err
		}
		for i := range node.Spec.Taints {
			if node.Spec.Taints[i].Key == taint.Key && node.Spec.Taints[i].Effect == taint.Effect {
				node.Spec.Taints[i].Value = taint.Value
				return k8sClient.Update(ctx, &node)
			}
		}
		node.Spec.Taints = append(node.Spec.Taints, taint)
		return k8sClient.Update(ctx, &node)
	})
	if err != nil {
		t.Fatalf("tainting node %s with %s: %v", nodeName, taint.Key, err)
	}
}

func untaintNode(t *testing.T, nodeName, key string, effect corev1.TaintEffect) {
	t.Helper()
	ctx := context.Background()
	err := retryOnConflict(ctx, func() error {
		var node corev1.Node
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
			return err
		}
		filtered := make([]corev1.Taint, 0, len(node.Spec.Taints))
		for _, existing := range node.Spec.Taints {
			if existing.Key == key && existing.Effect == effect {
				continue
			}
			filtered = append(filtered, existing)
		}
		node.Spec.Taints = filtered
		return k8sClient.Update(ctx, &node)
	})
	if err != nil {
		t.Fatalf("untainting node %s (%s): %v", nodeName, key, err)
	}
}

func labelNode(t *testing.T, nodeName, key, value string) {
	t.Helper()
	ctx := context.Background()
	err := retryOnConflict(ctx, func() error {
		var node corev1.Node
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
			return err
		}
		if node.Labels == nil {
			node.Labels = map[string]string{}
		}
		node.Labels[key] = value
		return k8sClient.Update(ctx, &node)
	})
	if err != nil {
		t.Fatalf("labeling node %s (%s=%s): %v", nodeName, key, value, err)
	}
}

func unlabelNode(t *testing.T, nodeName, key string) {
	t.Helper()
	ctx := context.Background()
	err := retryOnConflict(ctx, func() error {
		var node corev1.Node
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
			return err
		}
		delete(node.Labels, key)
		return k8sClient.Update(ctx, &node)
	})
	if err != nil {
		t.Fatalf("unlabeling node %s (%s): %v", nodeName, key, err)
	}
}

func retryOnConflict(ctx context.Context, fn func() error) error {
	var err error
	for range 8 {
		err = fn()
		if !apierrors.IsConflict(err) {
			return err
		}
		time.Sleep(150 * time.Millisecond)
	}
	return err
}
