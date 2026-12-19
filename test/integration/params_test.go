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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// Issues #9 and #23: a number in NodeTest.spec.params on a real cluster, from
// what is sent to what a plugin Pod receives. Two links of that chain are not
// covered by a unit test, the API server and the plugin Pod, and each one is
// asserted on its own, so that a failure names the link that broke.
const (
	paramsTestName = "params-it"
	paramsRunName  = "params-it-once"
	beyondName     = "params-it-beyond"

	// sentParams is what the scenario writes into spec.params: integers a
	// float64 does not hold exactly, a fraction, and an integer and a fraction
	// in a nested object. Every integer fits an int64, which is as far as the
	// API server keeps one; TestParamsBeyondInt64AreRoundedByTheAPIServer pins
	// that limit.
	sentParams = `{"huge":4611686018427387905,"id":9007199254740993,"max":9223372036854775807,` +
		`"nested":{"id":9007199254740993,"ratio":0.5},"ratio":1.5}`

	// reportedSummary is what the params plugin prints when every digit
	// arrived: every value with the Go type it was read as.
	reportedSummary = "id=json.Number:9007199254740993 id=int64:9007199254740993 max=int64:9223372036854775807 " +
		"huge=uint64:4611686018427387905 ratio=float64:1.5 nested.id=int64:9007199254740993 nested.ratio=float64:0.5"

	// beyondInt64 is the largest uint64. The API server stores it as a float64
	// and serves the shortest decimal of that value.
	beyondInt64       = `{"huge":18446744073709551615}`
	beyondInt64Served = "18446744073709552000"
)

// TestParamsReachThePluginWithEveryDigit is the chain from spec.params to the
// fields of a plugin on a node. Link one is the API server, link two is the
// plugin Pod; the second runs only once the first was shown to hold.
func TestParamsReachThePluginWithEveryDigit(t *testing.T) {
	worker := readyWorkerNodes(t)[0]

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: paramsTestName},
		Spec:       nodehealthv1alpha1.PluginSpec{Pod: nodehealthv1alpha1.PluginPod{Image: paramsImage}},
	})
	createParamsNodeTest(t, paramsTestName, sentParams, map[string]string{"kubernetes.io/hostname": worker})

	// Link one: what the API server serves for the stored NodeTest.
	assertAPIServerServesEveryDigit(t)

	// Link two: what a plugin Pod receives on the node.
	createCheckRun(t, &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: paramsRunName},
		Spec: nodehealthv1alpha1.CheckRunSpec{
			Test:    paramsTestName,
			Node:    worker,
			Trigger: nodehealthv1alpha1.TriggerManual,
		},
	})
	assertPluginReceivedEveryDigit(t)
}

// TestParamsBeyondInt64AreRoundedByTheAPIServer pins the limit of the chain.
// The API server stores an integer beyond int64 as the nearest float64 and
// serves the shortest decimal of that value, before the engine reads the
// NodeTest: no change in the engine or in the SDK brings the digits back. The
// plugin contract documents the limit; this test says so when it moves.
func TestParamsBeyondInt64AreRoundedByTheAPIServer(t *testing.T) {
	createParamsNodeTest(t, beyondName, beyondInt64, map[string]string{"nhe-it/params": "beyond"})

	raw, served := servedParams(t, beyondName)
	if got := served["huge"]; got != json.Number(beyondInt64Served) {
		t.Fatalf("the API server serves an integer beyond int64 other than the plugin contract says, which is "+
			"the nearest float64 (18446744073709551615 as %s): sent %s, served %s. If it keeps every digit "+
			"now, the contract and this test can be tightened", beyondInt64Served, beyondInt64, raw)
	}
	t.Logf("an integer beyond int64 loses its digits in the API server, where no engine change can help: "+
		"sent %s, served %s", beyondInt64, raw)
}

// createParamsNodeTest creates a NodeTest with the given params for the nodes
// of nodeSelector. It runs nothing unless triggered, and it is deleted at the
// end of the test.
func createParamsNodeTest(t *testing.T, name, params string, nodeSelector map[string]string) {
	t.Helper()
	createNodeTest(t, &nodehealthv1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: nodehealthv1alpha1.NodeTestSpec{
			Plugin:        paramsTestName,
			Schedule:      "@every 1h",
			DeferFirstRun: true,
			NodeSelector:  nodeSelector,
			Params:        &runtime.RawExtension{Raw: []byte(params)},
		},
	})
	t.Cleanup(func() {
		orphan := &nodehealthv1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: name}}
		_ = client.IgnoreNotFound(k8sClient.Delete(context.Background(), orphan))
	})
}

// servedParams reads the stored NodeTest back, the way the engine reads it,
// and returns spec.params as the API server serves it: the bytes, and the
// object with every number as it is written.
func servedParams(t *testing.T, name string) (string, map[string]any) {
	t.Helper()
	var stored nodehealthv1alpha1.NodeTest
	key := types.NamespacedName{Namespace: testNamespace, Name: name}
	if err := k8sClient.Get(context.Background(), key, &stored); err != nil {
		t.Fatalf("getting NodeTest %s: %v", name, err)
	}
	if stored.Spec.Params == nil || len(stored.Spec.Params.Raw) == 0 {
		t.Fatalf("the API server serves no spec.params for NodeTest %s", name)
	}
	served, err := numbersOf(stored.Spec.Params.Raw)
	if err != nil {
		t.Fatalf("the API server serves spec.params that are not a JSON object: %s (%v)", stored.Spec.Params.Raw, err)
	}
	t.Logf("the API server serves spec.params of %s as: %s", name, stored.Spec.Params.Raw)
	return string(stored.Spec.Params.Raw), served
}

// assertAPIServerServesEveryDigit fails, naming the link, when the API server
// serves a number with other digits than were sent: nothing downstream of the
// API server can bring them back.
func assertAPIServerServesEveryDigit(t *testing.T) {
	t.Helper()
	raw, served := servedParams(t, paramsTestName)
	sent, _ := numbersOf([]byte(sentParams))
	if lost := digitsLost("", sent, served); len(lost) > 0 {
		t.Fatalf("the API server does not serve spec.params with the digits it was given, so the loss is in the "+
			"API server and no engine change can help:\n  sent:   %s\n  served: %s\n  lost: %s",
			sentParams, raw, strings.Join(lost, "\n        "))
	}
}

// assertPluginReceivedEveryDigit reads the report of the plugin Pod from its
// CheckRun. It fails, naming the link, when the plugin did not report, or
// reported other digits than the NodeTest carries. It runs after the API
// server was shown to serve every digit.
func assertPluginReceivedEveryDigit(t *testing.T) {
	t.Helper()
	run := waitForRunFinal(t, paramsRunName, defaultWaitTimeout)
	if run.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded || run.Status.Result == nil {
		t.Fatalf("the plugin did not report its values, so a number was rounded or lost between the stored "+
			"NodeTest and the plugin Pod, in the engine (BuildInput) or in the plugin's ReadInput: "+
			"CheckRun %s is %s/%s, message %q, log %q",
			paramsRunName, run.Status.Phase, run.Status.Reason, run.Status.Message, run.Status.Log)
	}
	t.Logf("the plugin reported: %s", run.Status.Result.Summary)
	if run.Status.Result.Summary != reportedSummary {
		t.Fatalf("the plugin reported other digits than the NodeTest carries, so a number was rounded between "+
			"the stored NodeTest and the plugin struct, in the engine (BuildInput), in NHE_INPUT, or in "+
			"sdk.ReadInput or DecodeParams:\n  want: %s\n  got:  %s", reportedSummary, run.Status.Result.Summary)
	}
	if want := findingsOf(reportedSummary); !slices.Equal(run.Status.Result.Details, want) {
		t.Fatalf("the plugin reported other details than the summary:\n  want: %+v\n  got:  %+v",
			want, run.Status.Result.Details)
	}
}

// numbersOf decodes a JSON object with every number kept as it is written.
func numbersOf(raw []byte) (map[string]any, error) {
	var tree map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&tree); err != nil {
		return nil, err
	}
	return tree, nil
}

// digitsLost lists the numbers of want that got other digits in got, one line
// per number: "<path>: sent <digits>, got <what came back>".
func digitsLost(path string, want, got any) []string {
	switch want := want.(type) {
	case map[string]any:
		have, _ := got.(map[string]any)
		var lost []string
		for _, key := range slices.Sorted(maps.Keys(want)) {
			if value, ok := have[key]; ok {
				lost = append(lost, digitsLost(joinPath(path, key), want[key], value)...)
			} else {
				lost = append(lost, fmt.Sprintf("%s: sent %s, got nothing", joinPath(path, key), want[key]))
			}
		}
		return lost
	case json.Number:
		if have, ok := got.(json.Number); ok && have == want {
			return nil
		}
		return []string{fmt.Sprintf("%s: sent %s, got %v", path, want, got)}
	}
	return []string{fmt.Sprintf("%s: sent %v, got %v", path, want, got)}
}

func joinPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

// findingsOf is the summary of the params plugin as details: every entry of
// the summary is "name=type:value".
func findingsOf(summary string) []nodehealthv1alpha1.PluginFinding {
	entries := strings.Split(summary, " ")
	findings := make([]nodehealthv1alpha1.PluginFinding, 0, len(entries))
	for _, entry := range entries {
		name, typeAndValue, _ := strings.Cut(entry, "=")
		goType, value, _ := strings.Cut(typeAndValue, ":")
		findings = append(findings, nodehealthv1alpha1.PluginFinding{Name: name, Value: value, Message: goType})
	}
	return findings
}
