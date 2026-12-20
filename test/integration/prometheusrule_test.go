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
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	yamlutil "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/clientcmd"
	sigsyaml "sigs.k8s.io/yaml"
)

// promRuleCRDURL is the PrometheusRule CRD of the prometheus-operator,
// pinned to the release tag v0.96.0 of that repository. The chart needs it
// on the cluster: without the CRD a server-side dry run answers "no matches
// for kind PrometheusRule". The scenario installs the CRD for its own
// duration and removes it again.
const promRuleCRDURL = "https://raw.githubusercontent.com/prometheus-operator/prometheus-operator/" +
	"v0.96.0/example/prometheus-operator-crd/monitoring.coreos.com_prometheusrules.yaml"

const (
	// promRuleNamespace is the namespace of this scenario, its own so that
	// the scenario cannot collide with the rest of the suite.
	promRuleNamespace = "nhe-it-promrule"
	// promRuleRelease is the Helm release name of the render; it names the
	// rendered objects (<release>-node-health-engine-alerts).
	promRuleRelease = "nhe-it-promrule"
	// promRuleCRDName is the name of the CRD manifest.
	promRuleCRDName = "prometheusrules.monitoring.coreos.com"
	// maxCRDBytes bounds the CRD download; the upstream CRD is about 13 KB.
	maxCRDBytes = 1 << 20
	// promRuleExecTimeout bounds one helm or kubectl call of the scenario.
	promRuleExecTimeout = 2 * time.Minute
)

var (
	promRuleCRDGVR = schema.GroupVersionResource{
		Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions",
	}
	promRuleGVR = schema.GroupVersionResource{
		Group: "monitoring.coreos.com", Version: "v1", Resource: "prometheusrules",
	}
)

// alertRule is one alerting rule, reduced to what the scenario compares.
type alertRule struct {
	Alert string `json:"alert"`
	Expr  string `json:"expr"`
}

// alertGroup is one group of rules of a PrometheusRule.
type alertGroup struct {
	Name  string      `json:"name"`
	Rules []alertRule `json:"rules"`
}

// promRuleDoc is the shape of config/prometheus/alerts.yaml: a
// PrometheusRule document whose spec carries the groups.
type promRuleDoc struct {
	Spec struct {
		Groups []alertGroup `json:"groups"`
	} `json:"spec"`
}

// TestPrometheusRuleOfTheChart proves that the PrometheusRule of the chart is
// accepted by the API server and carries every alert of
// config/prometheus/alerts.yaml with the same expr. The chart keeps its own
// copy of the rules in charts/node-health-engine/files/prometheus-rules.yaml;
// comparing what the API server stores with config/prometheus/alerts.yaml is
// what keeps the two copies from drifting. The PrometheusRule CRD of the
// prometheus-operator is installed for the duration of the scenario and
// removed again.
func TestPrometheusRuleOfTheChart(t *testing.T) {
	ctx := context.Background()
	dyn := newDynamicClient(t)

	chartDir, err := filepath.Abs("../../charts/node-health-engine")
	if err != nil {
		t.Fatalf("resolving the chart directory: %v", err)
	}
	alertsPath, err := filepath.Abs("../../config/prometheus/alerts.yaml")
	if err != nil {
		t.Fatalf("resolving config/prometheus/alerts.yaml: %v", err)
	}

	preparePromRuleNamespace(t)
	var ruleName string
	t.Cleanup(func() { cleanupPromRuleScenario(t, dyn, ruleName) })

	// Step 1: the CRD of the Prometheus Operator, pinned to a release tag of
	// its repository. Nothing below can run without it, so a failed download
	// fails the scenario instead of skipping it.
	installPromRuleCRD(t, dyn, downloadPromRuleCRD(t))
	waitForPromRuleCRDServed(t, dyn)

	// Step 2: the rendered chart must be accepted by the API server, with
	// the PrometheusRule enabled.
	rendered := helmTemplateChart(t, chartDir)
	kubectlServerDryRun(t, rendered)

	// Step 3: store the rendered PrometheusRule and compare what the API
	// server kept with config/prometheus/alerts.yaml, alert by alert.
	rule := findRenderedPromRule(t, rendered)
	ruleName = rule.GetName()
	if _, err := dyn.Resource(promRuleGVR).Namespace(promRuleNamespace).Create(
		ctx, rule, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the rendered PrometheusRule %s: %v", ruleName, err)
	}
	stored, err := dyn.Resource(promRuleGVR).Namespace(promRuleNamespace).Get(ctx, ruleName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reading back the PrometheusRule %s: %v", ruleName, err)
	}
	compareAlertRules(t, parseAlertRules(t, alertsPath), rulesOfPromRule(t, stored))
}

// newDynamicClient builds a client for the resources of this scenario that
// no scheme of the suite knows. It resolves the kubeconfig the same way
// TestMain does: the KUBECONFIG variable, or the default chain.
func newDynamicClient(t *testing.T) dynamic.Interface {
	t.Helper()
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if explicit := os.Getenv("KUBECONFIG"); explicit != "" {
		loadingRules.ExplicitPath = explicit
	}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		loadingRules, &clientcmd.ConfigOverrides{},
	).ClientConfig()
	if err != nil {
		t.Fatalf("loading the kubeconfig for the PrometheusRule scenario: %v", err)
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		t.Fatalf("building the dynamic client: %v", err)
	}
	return dyn
}

// preparePromRuleNamespace creates the namespace of the scenario. The
// leftover of a killed earlier run is removed first, so that one run can
// follow the other at once.
func preparePromRuleNamespace(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: promRuleNamespace}}
	err := k8sClient.Create(ctx, ns)
	if apierrors.IsAlreadyExists(err) {
		_ = k8sClient.Delete(ctx, ns)
		waitUntil(t, defaultWaitTimeout,
			fmt.Sprintf("the leftover namespace %s to be gone", promRuleNamespace), func() (bool, error) {
				err := k8sClient.Get(ctx, types.NamespacedName{Name: promRuleNamespace}, &corev1.Namespace{})
				if apierrors.IsNotFound(err) {
					return true, nil
				}
				return false, err
			})
		err = k8sClient.Create(ctx, ns)
	}
	if err != nil {
		t.Fatalf("creating namespace %s: %v", promRuleNamespace, err)
	}
}

// cleanupPromRuleScenario removes what the scenario created, in the order
// PrometheusRule, namespace, CRD, also when the test failed halfway. Errors
// are reported through t.Errorf, so a cleanup that cannot finish fails the
// test instead of leaving the cluster dirty in silence.
func cleanupPromRuleScenario(t *testing.T, dyn dynamic.Interface, ruleName string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), defaultWaitTimeout)
	defer cancel()
	if ruleName != "" {
		err := dyn.Resource(promRuleGVR).Namespace(promRuleNamespace).Delete(ctx, ruleName, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("deleting the PrometheusRule %s: %v", ruleName, err)
		}
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: promRuleNamespace}}
	if err := k8sClient.Delete(ctx, ns); err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("deleting the namespace %s: %v", promRuleNamespace, err)
	}
	err := dyn.Resource(promRuleCRDGVR).Delete(ctx, promRuleCRDName, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("deleting the CustomResourceDefinition %s: %v", promRuleCRDName, err)
	}
}

// downloadPromRuleCRD fetches the pinned CRD manifest. Every failure names
// the URL; the scenario never skips.
func downloadPromRuleCRD(t *testing.T) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), defaultWaitTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, promRuleCRDURL, nil)
	if err != nil {
		t.Fatalf("building the request for %s: %v", promRuleCRDURL, err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("downloading the PrometheusRule CRD from %s failed: %v", promRuleCRDURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("downloading the PrometheusRule CRD from %s failed: HTTP %s", promRuleCRDURL, resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxCRDBytes+1))
	if err != nil {
		t.Fatalf("reading the PrometheusRule CRD from %s failed: %v", promRuleCRDURL, err)
	}
	if len(body) > maxCRDBytes {
		t.Fatalf("the PrometheusRule CRD at %s is larger than %d bytes", promRuleCRDURL, maxCRDBytes)
	}
	return body
}

// installPromRuleCRD creates the CRD. One left behind by a run that was
// killed before its cleanup is kept.
func installPromRuleCRD(t *testing.T, dyn dynamic.Interface, manifest []byte) {
	t.Helper()
	crd, err := decodeUnstructured(manifest, "CustomResourceDefinition", promRuleCRDName)
	if err != nil {
		t.Fatalf("decoding the PrometheusRule CRD manifest from %s: %v", promRuleCRDURL, err)
	}
	_, err = dyn.Resource(promRuleCRDGVR).Create(context.Background(), crd, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("creating the CustomResourceDefinition %s: %v", promRuleCRDName, err)
	}
}

// waitForPromRuleCRDServed waits until the CRD reports Established and the
// API server serves prometheusrules.
func waitForPromRuleCRDServed(t *testing.T, dyn dynamic.Interface) {
	t.Helper()
	ctx := context.Background()
	waitUntil(t, defaultWaitTimeout, "the PrometheusRule CRD to be Established and served", func() (bool, error) {
		crd, err := dyn.Resource(promRuleCRDGVR).Get(ctx, promRuleCRDName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		if !crdEstablished(crd) {
			return false, fmt.Errorf("the CRD %s is not Established yet", promRuleCRDName)
		}
		if _, err := dyn.Resource(promRuleGVR).Namespace(promRuleNamespace).List(ctx, metav1.ListOptions{}); err != nil {
			return false, err
		}
		return true, nil
	})
}

// crdEstablished reports whether the Established condition of the CRD is
// True.
func crdEstablished(crd *unstructured.Unstructured) bool {
	conditions, found, _ := unstructured.NestedSlice(crd.Object, "status", "conditions")
	if !found {
		return false
	}
	for _, c := range conditions {
		cond, ok := c.(map[string]interface{})
		if ok && cond["type"] == "Established" && cond["status"] == "True" {
			return true
		}
	}
	return false
}

// helmTemplateChart renders the chart with the PrometheusRule enabled. The
// release name and the namespace are the ones of this scenario, so the
// rendered objects cannot collide with anything else on the cluster.
func helmTemplateChart(t *testing.T, chartDir string) []byte {
	t.Helper()
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Fatal("helm is not on PATH: the scenario renders the chart with it " +
			"(the e2e job installs helm, run the scenario through make e2e)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), promRuleExecTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, helm, "template", promRuleRelease, chartDir,
		"--namespace", promRuleNamespace,
		"--set", "metrics.prometheusRule.enabled=true")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helm template of %s failed: %v\n%s", chartDir, err, out)
	}
	return out
}

// kubectlServerDryRun applies the rendered chart to the API server with
// --dry-run=server, which validates every object of the stream with full
// field validation; helm lint cannot do that. kubectl resolves the
// kubeconfig the suite uses: the KUBECONFIG variable, or the default chain,
// exactly what TestMain loaded its client from.
func kubectlServerDryRun(t *testing.T, rendered []byte) {
	t.Helper()
	kubectl, err := exec.LookPath("kubectl")
	if err != nil {
		t.Fatal("kubectl is not on PATH: the scenario validates the rendered chart with it " +
			"(run the scenario through make e2e)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), promRuleExecTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, kubectl, "apply", "--dry-run=server", "-f", "-")
	cmd.Stdin = bytes.NewReader(rendered)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("kubectl apply --dry-run=server rejected the rendered chart: %v\n%s", err, out)
	}
}

// findRenderedPromRule extracts the one PrometheusRule of the rendered
// chart.
func findRenderedPromRule(t *testing.T, rendered []byte) *unstructured.Unstructured {
	t.Helper()
	reader := yamlutil.NewYAMLReader(bufio.NewReader(bytes.NewReader(rendered)))
	var found *unstructured.Unstructured
	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("splitting the rendered chart into documents: %v", err)
		}
		var m map[string]interface{}
		if err := sigsyaml.Unmarshal(doc, &m); err != nil {
			t.Fatalf("parsing a document of the rendered chart: %v\n%s", err, doc)
		}
		if len(m) == 0 {
			continue
		}
		kind, _, _ := unstructured.NestedString(m, "kind")
		if kind != "PrometheusRule" {
			continue
		}
		if found != nil {
			t.Fatal("the rendered chart carries more than one PrometheusRule")
		}
		found = &unstructured.Unstructured{Object: m}
	}
	if found == nil {
		t.Fatal("the rendered chart carries no PrometheusRule: " +
			"metrics.prometheusRule.enabled=true produced none")
	}
	if ns, _, _ := unstructured.NestedString(found.Object, "metadata", "namespace"); ns != promRuleNamespace {
		t.Fatalf("the rendered PrometheusRule lives in namespace %q, expected %q", ns, promRuleNamespace)
	}
	return found
}

// decodeUnstructured decodes one YAML document into an unstructured object
// and checks that it is the object of the given kind and name.
func decodeUnstructured(doc []byte, kind, name string) (*unstructured.Unstructured, error) {
	var m map[string]interface{}
	if err := sigsyaml.Unmarshal(doc, &m); err != nil {
		return nil, err
	}
	if len(m) == 0 {
		return nil, errors.New("empty YAML document")
	}
	gotKind, _, _ := unstructured.NestedString(m, "kind")
	gotName, _, _ := unstructured.NestedString(m, "metadata", "name")
	if gotKind != kind || gotName != name {
		return nil, fmt.Errorf("expected a %s named %s, got kind %s name %s", kind, name, gotKind, gotName)
	}
	return &unstructured.Unstructured{Object: m}, nil
}

// parseAlertRules reads config/prometheus/alerts.yaml and returns its groups
// with their alerts and exprs.
func parseAlertRules(t *testing.T, path string) []alertGroup {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	var doc promRuleDoc
	if err := sigsyaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	if len(doc.Spec.Groups) == 0 {
		t.Fatalf("%s carries no groups", path)
	}
	return doc.Spec.Groups
}

// rulesOfPromRule extracts spec.groups of the PrometheusRule the API server
// stores.
func rulesOfPromRule(t *testing.T, rule *unstructured.Unstructured) []alertGroup {
	t.Helper()
	raw, found, err := unstructured.NestedFieldNoCopy(rule.Object, "spec", "groups")
	if err != nil {
		t.Fatalf("reading spec.groups of the stored PrometheusRule %s: %v", rule.GetName(), err)
	}
	if !found {
		t.Fatalf("the stored PrometheusRule %s carries no spec.groups", rule.GetName())
	}
	blob, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("re-encoding spec.groups of the stored PrometheusRule %s: %v", rule.GetName(), err)
	}
	var groups []alertGroup
	if err := json.Unmarshal(blob, &groups); err != nil {
		t.Fatalf("decoding spec.groups of the stored PrometheusRule %s: %v", rule.GetName(), err)
	}
	if len(groups) == 0 {
		t.Fatalf("the stored PrometheusRule %s carries no groups", rule.GetName())
	}
	return groups
}

// compareAlertRules compares the two rule sets group by group and rule by
// rule: the same groups, the same alerts, the same exprs, in the same order.
// A difference is reported with the name of the alert that drifted.
func compareAlertRules(t *testing.T, expected, actual []alertGroup) {
	t.Helper()
	if len(actual) != len(expected) {
		t.Fatalf("the stored PrometheusRule carries %d groups, config/prometheus/alerts.yaml defines %d",
			len(actual), len(expected))
	}
	for i := range expected {
		exp, act := expected[i], actual[i]
		if act.Name != exp.Name {
			t.Fatalf("group %d of the stored PrometheusRule is %q, expected %q", i, act.Name, exp.Name)
		}
		if len(act.Rules) != len(exp.Rules) {
			t.Fatalf("the group %q carries %d rules, config/prometheus/alerts.yaml defines %d",
				exp.Name, len(act.Rules), len(exp.Rules))
		}
		for j := range exp.Rules {
			expRule, actRule := exp.Rules[j], act.Rules[j]
			if actRule.Alert != expRule.Alert {
				t.Fatalf("rule %d of the group %q is the alert %q, expected %q",
					j, exp.Name, actRule.Alert, expRule.Alert)
			}
			if actRule.Expr != expRule.Expr {
				t.Fatalf("the expr of the alert %q drifted from config/prometheus/alerts.yaml:\n"+
					"  chart:  %q\n  config: %q", actRule.Alert, actRule.Expr, expRule.Expr)
			}
		}
	}
}
