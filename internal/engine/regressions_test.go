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

package engine

import (
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)

func TestIsControlPlaneLabelOnly(t *testing.T) {
	// Standard control-plane label has an empty string value; key presence must mark it.
	cp := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:   "cp-label-only",
		Labels: map[string]string{ControlPlaneLabel: ""},
	}}
	if !IsControlPlane(cp) {
		t.Fatal("label-only control-plane node was not recognized by IsControlPlane")
	}
	if Targets(cp, &v1alpha1.NodeTestSpec{IncludeControlPlane: new(false)}) {
		t.Fatal("label-only control-plane node was targeted despite includeControlPlane=false")
	}
	legacy := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:   "legacy-cp",
		Labels: map[string]string{LegacyMasterLabel: ""},
	}}
	if !IsControlPlane(legacy) {
		t.Fatal("legacy master label-only node was not recognized by IsControlPlane")
	}
}

func TestAddActionSkipsInvalidLabelValues(t *testing.T) {
	var plan NodePlan
	plan.AddAction(v1alpha1.Actions{
		Taint: &v1alpha1.TaintAction{Key: "nodehealth.io/bad-t", Value: "has space", Effect: "NoSchedule"},
		Label: &v1alpha1.LabelAction{Key: "nodehealth.io/bad-l", Value: "-leading-dash"},
	}, "ns", "test")
	if len(plan.Taints) != 0 || len(plan.Labels) != 0 {
		t.Fatalf("invalid actions must not be added to plan: taints=%+v labels=%+v", plan.Taints, plan.Labels)
	}
	if len(plan.Invalid) != 2 {
		t.Fatalf("expected 2 invalid action diagnostics, got %+v", plan.Invalid)
	}
}

func TestRetentionLimitPreventsPruningFlip(t *testing.T) {
	// failureThreshold=2, successThreshold=3 -> needs at least 4 runs retained
	// so [F, F, P, P] never gets pruned into [F, P, P] (which would flip Failing to false).
	if got, want := RetentionLimit(2, 2, 3), int32(4); got != want {
		t.Fatalf("RetentionLimit(2, 2, 3) = %d, want %d", got, want)
	}
	if got, want := RetentionLimit(10, 2, 3), int32(10); got != want {
		t.Fatalf("RetentionLimit(10, 2, 3) = %d, want %d", got, want)
	}
}

func TestParseResultBoundsAndErrors(t *testing.T) {
	// Malformed JSON line reports malformed error rather than "no result line".
	if _, err := ParseResult(`{"status":"Pass", "metrics": "not-a-map"}`); err == nil || !strings.Contains(err.Error(), "malformed result JSON") {
		t.Fatalf("expected malformed result JSON error, got: %v", err)
	}
	// Too many metrics rejected.
	var many strings.Builder
	many.WriteString(`{"status":"Pass","metrics":{`)
	for i := range MaxResultMetrics + 1 {
		if i > 0 {
			many.WriteByte(',')
		}
		fmt.Fprintf(&many, `"m%d":1`, i)
	}
	many.WriteString(`}}`)
	if _, err := ParseResult(many.String()); err == nil || !strings.Contains(err.Error(), "limit is") {
		t.Fatalf("expected metrics count limit error, got: %v", err)
	}
	// Metric name too long rejected.
	longName := strings.Repeat("a", MaxMetricNameLength+1)
	if _, err := ParseResult(fmt.Sprintf(`{"status":"Pass","metrics":{%q:1}}`, longName)); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected metric name length error, got: %v", err)
	}
}

func TestJudgePodFailureWithoutReasonOrMessage(t *testing.T) {
	got := Judge(Outcome{Terminated: false}, nil)
	if got.Phase != v1alpha1.CheckRunError || got.Reason != ReasonPodFailed || got.Message == ":" {
		t.Fatalf("unexpected empty PodFailed judgment: %+v", got)
	}
}

func TestTailPreservesUTF8Boundaries(t *testing.T) {
	// Multi-byte runes (2 bytes each) must not be split mid-character.
	text := "γραμμή1\nγραμμή2\n"
	got := Tail(text, len("γραμμή2\n")+1)
	if !utf8.ValidString(got) {
		t.Fatalf("Tail() produced invalid UTF-8: %q", got)
	}
	if got != "γραμμή2\n" {
		t.Fatalf("Tail() = %q, want %q", got, "γραμμή2\n")
	}
}

func TestParseResultKeepsTextWithinBounds(t *testing.T) {
	// A verbose plugin must neither fail its check nor inflate the statuses
	// and Events its text travels into.
	long := strings.Repeat("x", 4*MaxDetailBytes)
	findings := make([]string, 0, 2*MaxResultDetails)
	for range 2 * MaxResultDetails {
		findings = append(findings, fmt.Sprintf(`{"name":%q,"value":%q,"severity":%q,"message":%q}`, long, long, long, long))
	}
	line := fmt.Sprintf(`{"status":"Fail","summary":%q,"details":[%s]}`,
		strings.Repeat("s", 3*MaxSummaryBytes), strings.Join(findings, ","))

	res, err := ParseResult(line + "\n")
	if err != nil {
		t.Fatalf("ParseResult() error = %v", err)
	}
	if res.Status != string(sdk.Fail) {
		t.Errorf("Status = %q, want Fail: long text must not fail the check", res.Status)
	}
	if len(res.Summary) > MaxSummaryBytes+3 || !strings.HasSuffix(res.Summary, "...") {
		t.Errorf("Summary is %d bytes long, want at most %d and an ellipsis", len(res.Summary), MaxSummaryBytes+3)
	}
	if len(res.Details) != MaxResultDetails {
		t.Errorf("got %d details, want the first %d", len(res.Details), MaxResultDetails)
	}
	for i, finding := range res.Details {
		if len(finding.Name) > MaxDetailBytes+3 || len(finding.Value) > MaxDetailBytes+3 || len(finding.Message) > MaxDetailBytes+3 {
			t.Errorf("Details[%d] = %+v, want every text field cut at %d bytes", i, finding, MaxDetailBytes)
		}
	}

	// A rune is never cut in half.
	res, err = ParseResult(`{"status":"Pass","summary":"` + strings.Repeat("ή", MaxSummaryBytes) + `"}`)
	if err != nil || !utf8.ValidString(res.Summary) {
		t.Errorf("ParseResult() = %+v, %v; want a valid UTF-8 summary", res, err)
	}
}

func TestBuildPodEngineEnvWinsOverPluginEnv(t *testing.T) {
	run, test, plugin := fixture()
	plugin.Spec.Pod.Env = []corev1.EnvVar{
		{Name: "NHE_NODE", Value: "spoofed-node"},
		{Name: "CUSTOM", Value: "ok"},
	}
	in, err := BuildInput(run, test, plugin, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	pod, err := BuildPod(run, test, plugin, in, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	for _, e := range pod.Spec.Containers[0].Env {
		env[e.Name] = e.Value
	}
	if env["NHE_NODE"] != "w1" {
		t.Fatalf("plugin overrode NHE_NODE: got %q, want w1", env["NHE_NODE"])
	}
	if env["CUSTOM"] != "ok" {
		t.Fatalf("CUSTOM env lost: %q", env["CUSTOM"])
	}
}

// Issue #9: a number in NodeTest.spec.params became a float64 twice, first in
// the engine (BuildInput) and then again in the plugin (sdk.ReadInput), so an
// integer above 2^53 reached the plugin rounded. Either half alone leaves the
// plugin with the wrong value, so this walks the whole way.
func TestParamsReachThePluginStructUnchanged(t *testing.T) {
	run, test, plugin := fixture()
	test.Spec.Params = &runtime.RawExtension{Raw: []byte(
		`{"id":9007199254740993,"max":9223372036854775807,"huge":18446744073709551615,"ratio":1.5}`)}
	input, err := BuildInput(run, test, plugin, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	pod, err := BuildPod(run, test, plugin, input, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var nheInput string
	for _, e := range pod.Spec.Containers[0].Env {
		if e.Name == sdk.EnvInput {
			nheInput = e.Value
		}
	}
	if nheInput == "" {
		t.Fatal("the plugin Pod carries no NHE_INPUT")
	}

	// The plugin reads exactly what the engine wrote.
	t.Setenv(sdk.EnvInput, nheInput)
	in, err := sdk.ReadInput()
	if err != nil {
		t.Fatal(err)
	}
	var p struct {
		ID    int64   `json:"id"`
		Max   int64   `json:"max"`
		Huge  uint64  `json:"huge"`
		Ratio float64 `json:"ratio"`
	}
	if err := in.DecodeParams(&p); err != nil {
		t.Fatalf("DecodeParams() error = %v", err)
	}
	if p.ID != 9007199254740993 || p.Max != 9223372036854775807 || p.Huge != 18446744073709551615 || p.Ratio != 1.5 {
		t.Errorf("the plugin received %+v, want id 9007199254740993, max 9223372036854775807, huge 18446744073709551615, ratio 1.5", p)
	}
}
