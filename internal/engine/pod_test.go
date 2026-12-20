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
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)

func fixture() (*v1alpha1.CheckRun, *v1alpha1.NodeTest, *v1alpha1.Plugin) {
	run := &v1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: "taints-w1-1", Namespace: "ns", UID: "uid-1"},
		Spec:       v1alpha1.CheckRunSpec{Test: "taints", Node: "w1", Trigger: v1alpha1.TriggerSchedule},
	}
	test := &v1alpha1.NodeTest{
		ObjectMeta: metav1.ObjectMeta{Name: "taints", Namespace: "ns"},
		Spec: v1alpha1.NodeTestSpec{
			Plugin:   "taints",
			Params:   &runtime.RawExtension{Raw: []byte(`{"maxTaints":2}`)},
			Priority: ptrTo(int32(7)),
		},
	}
	plugin := &v1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: "taints", Namespace: "ns"},
		Spec: v1alpha1.PluginSpec{Pod: v1alpha1.PluginPod{
			Image:              "example.com/taints:v1",
			Args:               []string{"--verbose"},
			Env:                []corev1.EnvVar{{Name: "EXTRA", Value: "yes"}},
			ServiceAccountName: "taints",
		}},
	}
	return run, test, plugin
}

func TestSettingsOf(t *testing.T) {
	_, test, _ := fixture()
	got := SettingsOf(test)
	if got.Timeout != 60*time.Second || got.Priority != 7 || got.HistoryLimit != 10 ||
		got.FailureThreshold != 1 || got.SuccessThreshold != 1 || got.MaxConcurrent != 0 {
		t.Errorf("SettingsOf() = %+v", got)
	}
	empty := SettingsOf(&v1alpha1.NodeTest{})
	if empty.Timeout != time.Duration(v1alpha1.DefaultTimeoutSeconds)*time.Second || empty.Priority != 0 ||
		empty.HistoryLimit != v1alpha1.DefaultHistoryLimit {
		t.Errorf("SettingsOf() of a test without optional fields = %+v", empty)
	}
}

func TestBuildInput(t *testing.T) {
	run, test, plugin := fixture()
	deadline := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

	in, err := BuildInput(run, test, plugin, deadline)
	if err != nil {
		t.Fatal(err)
	}
	if in.APIVersion != sdk.APIVersion || in.Node != "w1" || in.Run.Name != "taints-w1-1" || in.Run.Test != "taints" ||
		in.Run.Plugin != "taints" || in.Run.UID != "uid-1" || in.Run.Trigger != sdk.TriggerSchedule || *in.Deadline != deadline {
		t.Errorf("BuildInput() = %+v", in)
	}
	p := struct {
		MaxTaints int `json:"maxTaints"`
	}{}
	if err := in.DecodeParams(&p); err != nil || p.MaxTaints != 2 {
		t.Errorf("params did not survive the Input: %+v, %v", p, err)
	}

	// The Input must decode with the SDK types, that is the contract.
	raw, err := in.JSON()
	if err != nil {
		t.Fatal(err)
	}
	var decoded sdk.Input
	if err := json.Unmarshal(raw, &decoded); err != nil || decoded.Node != "w1" || decoded.Params["maxTaints"] != float64(2) {
		t.Errorf("the Input does not round trip through the SDK: %+v, %v", decoded, err)
	}
}

// TestBuildInputRefusesAnInputOverTheLimit pins the size cap of the Input:
// one environment string of a Linux process is at most MAX_ARG_STRLEN
// (128 KiB), so an Input over engine.MaxParamsBytes can never start the
// container of the plugin and BuildInput refuses it, which is what turns the
// run into Error/InvalidParams at dispatch.
func TestBuildInputRefusesAnInputOverTheLimit(t *testing.T) {
	run, test, plugin := fixture()
	// A deadline with a full nanosecond part, so both marshals of a case have
	// the same length and the boundary case lands exactly on the limit.
	deadline := time.Date(2027, 1, 1, 0, 0, 0, 123456789, time.UTC)

	// The frame of the boundary params: the Input with an empty value is
	// marshaled once, and the pad fills it up to the limit exactly. Every a
	// of the pad adds exactly one byte to the marshaled Input.
	test.Spec.Params = &runtime.RawExtension{Raw: []byte(`{"pad":""}`)}
	base, err := BuildInput(run, test, plugin, deadline)
	if err != nil {
		t.Fatal(err)
	}
	baseJSON, err := base.JSON()
	if err != nil {
		t.Fatal(err)
	}
	pad := MaxParamsBytes - len(baseJSON)
	if pad < 0 {
		t.Fatalf("the Input without params is already %d bytes, over the limit of %d", len(baseJSON), MaxParamsBytes)
	}
	paramsOfPad := func(n int) *runtime.RawExtension {
		return &runtime.RawExtension{Raw: []byte(`{"pad":"` + strings.Repeat("a", n) + `"}`)}
	}

	for _, tc := range []struct {
		name    string
		params  *runtime.RawExtension
		exact   int // when set, the marshaled Input must be exactly this long
		wantErr bool
	}{
		{name: "nil params", params: nil},
		{name: "a params of one byte", params: paramsOfPad(1)},
		{name: "an input exactly at the limit", params: paramsOfPad(pad), exact: MaxParamsBytes},
		{name: "an input one byte over the limit", params: paramsOfPad(pad + 1), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test.Spec.Params = tc.params
			in, err := BuildInput(run, test, plugin, deadline)
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("BuildInput() error = %v", err)
				}
				raw, err := in.JSON()
				if err != nil {
					t.Fatal(err)
				}
				if len(raw) > MaxParamsBytes {
					t.Errorf("BuildInput() accepted an Input of %d bytes, over the limit of %d", len(raw), MaxParamsBytes)
				}
				if tc.exact != 0 && len(raw) != tc.exact {
					t.Errorf("the boundary case is an Input of %d bytes, want exactly %d", len(raw), tc.exact)
				}
				return
			}
			want := fmt.Sprintf("the input of the plugin is %d bytes as JSON, at most %d reach it (engine.MaxParamsBytes): the params of the NodeTest are too large", MaxParamsBytes+1, MaxParamsBytes)
			if err == nil {
				t.Fatalf("BuildInput() accepted an Input of %d bytes, want the error %q", MaxParamsBytes+1, want)
			}
			if err.Error() != want {
				t.Errorf("BuildInput() error = %q, want %q", err.Error(), want)
			}
		})
	}
}

func TestBuildInputRejectsParamsThatAreNotAnObject(t *testing.T) {
	run, test, plugin := fixture()
	for _, raw := range []string{`[1,2]`, `"text"`, `not json`, `{"a":1} trailing`} {
		test.Spec.Params = &runtime.RawExtension{Raw: []byte(raw)}
		if _, err := BuildInput(run, test, plugin, time.Now()); err == nil || !strings.Contains(err.Error(), ReasonInvalidParams) {
			t.Errorf("params %q: BuildInput() error = %v, want %s", raw, err, ReasonInvalidParams)
		}
	}
	// null params are the same as no params.
	test.Spec.Params = &runtime.RawExtension{Raw: []byte(`null`)}
	if _, err := BuildInput(run, test, plugin, time.Now()); err != nil {
		t.Errorf("null params: BuildInput() unexpected error %v", err)
	}
}

func TestBuildInputRejectsNumbersNoFloat64CanHold(t *testing.T) {
	// Older than json.Number and kept on purpose: plugin metrics are float64,
	// such a number is a typo, and it must fail at dispatch instead of inside
	// the plugin. internal/controller pins the same input on the dispatch path.
	run, test, plugin := fixture()
	for _, raw := range []string{`{"n":1e999}`, `{"n":-1e999}`, `{"n":[1e999]}`, `{"n":{"deep":1e999}}`} {
		test.Spec.Params = &runtime.RawExtension{Raw: []byte(raw)}
		if _, err := BuildInput(run, test, plugin, time.Now()); err == nil || !strings.Contains(err.Error(), ReasonInvalidParams) {
			t.Errorf("params %q: BuildInput() error = %v, want %s", raw, err, ReasonInvalidParams)
		}
	}
}

func TestParseParams(t *testing.T) {
	cases := []struct {
		name    string
		raw     []byte
		want    map[string]any
		wantErr string
	}{
		{name: "nil", raw: nil, wantErr: "unexpected end of JSON input"},
		{name: "empty", raw: []byte{}, wantErr: "unexpected end of JSON input"},
		{name: "whitespace only", raw: []byte(" \n\t"), wantErr: "unexpected end of JSON input"},
		{name: "not JSON", raw: []byte(`not json`), wantErr: "invalid character"},
		{name: "an array", raw: []byte(`[1,2]`), wantErr: "cannot unmarshal array"},
		{name: "a string", raw: []byte(`"text"`), wantErr: "cannot unmarshal string"},
		{name: "a number", raw: []byte(`42`), wantErr: "cannot unmarshal number"},
		{name: "data after the object", raw: []byte(`{"a":1} trailing`), wantErr: "after top-level value"},
		{name: "a second object", raw: []byte(`{"a":1}{"b":2}`), wantErr: "after top-level value"},
		{name: "a number beyond float64", raw: []byte(`{"n":1e999}`), wantErr: "1e999"},
		{name: "null", raw: []byte(`null`)},
		{name: "an empty object", raw: []byte(`{}`), want: map[string]any{}},
		{name: "numbers as written", raw: []byte(`{"a":9007199254740993,"b":[1.5,{"c":18446744073709551615}]}`),
			want: map[string]any{
				"a": json.Number("9007199254740993"),
				"b": []any{json.Number("1.5"), map[string]any{"c": json.Number("18446744073709551615")}},
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseParams(tc.raw)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("parseParams(%q) error = %v, want it to mention %q", tc.raw, err, tc.wantErr)
				}
				return
			}
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Errorf("parseParams(%q) = %#v, %v; want %#v", tc.raw, got, err, tc.want)
			}
		})
	}
}

// numberAt returns the number at path inside a decoded JSON tree, where a
// string step is a key of an object and an int step is the index of an array.
func numberAt(t *testing.T, tree any, path ...any) json.Number {
	t.Helper()
	for _, step := range path {
		switch step := step.(type) {
		case string:
			object, ok := tree.(map[string]any)
			if !ok {
				t.Fatalf("%v: %v is not an object (%T)", path, tree, tree)
			}
			tree = object[step]
		case int:
			array, ok := tree.([]any)
			if !ok || step >= len(array) {
				t.Fatalf("%v: %v is not an array that long (%T)", path, tree, tree)
			}
			tree = array[step]
		}
	}
	number, ok := tree.(json.Number)
	if !ok {
		t.Fatalf("%v: value = %v (%T), want a json.Number", path, tree, tree)
	}
	return number
}

func TestBuildInputKeepsNumbersExact(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		path []any
		want string
	}{
		{"integer above 2^53", `{"id":9007199254740993}`, []any{"id"}, "9007199254740993"},
		{"largest int64", `{"max":9223372036854775807}`, []any{"max"}, "9223372036854775807"},
		{"largest uint64", `{"huge":18446744073709551615}`, []any{"huge"}, "18446744073709551615"},
		{"negative integer", `{"n":-9007199254740993}`, []any{"n"}, "-9007199254740993"},
		{"fraction", `{"ratio":1.5}`, []any{"ratio"}, "1.5"},
		{"exponent notation", `{"e":1.5e3}`, []any{"e"}, "1.5e3"},
		{"nested object", `{"limits":{"min":9007199254740993,"ratio":0.5}}`, []any{"limits", "min"}, "9007199254740993"},
		{"array of objects", `{"items":[{"id":9223372036854775807},{"id":18446744073709551615}]}`, []any{"items", 1, "id"},
			"18446744073709551615"},
		{"array of numbers", `{"ids":[9007199254740993,1.5]}`, []any{"ids", 0}, "9007199254740993"},
		{"zero", `{"n":0}`, []any{"n"}, "0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run, test, plugin := fixture()
			test.Spec.Params = &runtime.RawExtension{Raw: []byte(tc.raw)}
			in, err := BuildInput(run, test, plugin, time.Now())
			if err != nil {
				t.Fatalf("BuildInput() error = %v", err)
			}
			raw, err := in.JSON()
			if err != nil {
				t.Fatalf("Input.JSON() error = %v", err)
			}
			var travelled struct {
				Params map[string]any `json:"params"`
			}
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			if err := dec.Decode(&travelled); err != nil {
				t.Fatalf("Input.JSON() = %s, which does not decode: %v", raw, err)
			}
			// On the engine side the number is a json.Number; after the trip
			// through NHE_INPUT it still is, with the same digits.
			for _, tree := range []struct {
				name string
				root any
			}{{"in.Params", in.Params}, {"Input.JSON()", travelled.Params}} {
				if got := numberAt(t, tree.root, tc.path...); got != json.Number(tc.want) {
					t.Errorf("%s: %v = %s, want %s", tree.name, tc.path, got, tc.want)
				}
			}
		})
	}
}

func TestBuildPod(t *testing.T) {
	run, test, plugin := fixture()
	deadline := time.Now().Add(time.Minute)
	input, err := BuildInput(run, test, plugin, deadline)
	if err != nil {
		t.Fatal(err)
	}

	pod, err := BuildPod(run, test, plugin, input, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	if pod.Name != "nhe-uid-1" || pod.Namespace != "ns" {
		t.Errorf("pod identity = %s/%s", pod.Namespace, pod.Name)
	}
	if pod.Spec.NodeName != "w1" || pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("pod must be pinned to the node and never restart: %+v", pod.Spec)
	}
	if pod.Spec.ActiveDeadlineSeconds == nil || *pod.Spec.ActiveDeadlineSeconds != 30 {
		t.Errorf("activeDeadlineSeconds = %v, want 30", pod.Spec.ActiveDeadlineSeconds)
	}
	// Checks must reach tainted nodes when the plugin says nothing about tolerations.
	if len(pod.Spec.Tolerations) != 1 || pod.Spec.Tolerations[0].Operator != corev1.TolerationOpExists || pod.Spec.Tolerations[0].Key != "" {
		t.Errorf("default tolerations = %+v, want tolerate everything", pod.Spec.Tolerations)
	}
	if pod.Spec.ServiceAccountName != "taints" || pod.Spec.AutomountServiceAccountToken == nil || !*pod.Spec.AutomountServiceAccountToken {
		t.Errorf("a plugin with a ServiceAccount must get a token: %q %v", pod.Spec.ServiceAccountName, pod.Spec.AutomountServiceAccountToken)
	}
	if pod.Labels[v1alpha1.LabelManaged] != "true" || pod.Labels[v1alpha1.LabelTest] != "taints" ||
		pod.Labels[v1alpha1.LabelNode] != "w1" || pod.Labels[v1alpha1.LabelPlugin] != "taints" || pod.Labels[v1alpha1.LabelCheckRun] != "taints-w1-1" {
		t.Errorf("labels = %v", pod.Labels)
	}

	if len(pod.Spec.Containers) != 1 {
		t.Fatalf("got %d containers, want 1", len(pod.Spec.Containers))
	}
	c := pod.Spec.Containers[0]
	if c.Name != ContainerName || c.Image != "example.com/taints:v1" || len(c.Args) != 1 || c.Args[0] != "--verbose" {
		t.Errorf("container = %+v", c)
	}
	if c.Resources.Requests.Cpu().Equal(resource.MustParse("10m")) == false || c.Resources.Limits.Memory().Equal(resource.MustParse("256Mi")) == false {
		t.Errorf("default resources not applied: %+v", c.Resources)
	}
	sc := c.SecurityContext
	if sc == nil || sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation || sc.Capabilities == nil || len(sc.Capabilities.Drop) != 1 {
		t.Errorf("default security context not applied: %+v", sc)
	}

	// Environment: the engine variables first, then the ones of the plugin.
	varnames := make([]string, 0, len(c.Env))
	env := map[string]corev1.EnvVar{}
	for _, v := range c.Env {
		env[v.Name] = v
		varnames = append(varnames, v.Name)
	}
	if strings.Join(varnames, ",") != "EXTRA,NHE_INPUT,NHE_NODE,NHE_RUN,NHE_TEST,NHE_PLUGIN,NHE_TRIGGER" {
		t.Errorf("env order = %v", varnames)
	}
	if env["NHE_NODE"].Value != "w1" || env["NHE_TEST"].Value != "taints" || env["NHE_TRIGGER"].Value != "Schedule" || env["EXTRA"].Value != "yes" {
		t.Errorf("env = %+v", env)
	}
	var decoded sdk.Input
	if err := json.Unmarshal([]byte(env["NHE_INPUT"].Value), &decoded); err != nil || decoded.Node != "w1" || decoded.Params["maxTaints"] != float64(2) {
		t.Errorf("NHE_INPUT = %q (%v)", env["NHE_INPUT"].Value, err)
	}
	if decoded.Deadline == nil {
		t.Error("NHE_INPUT carries no deadline")
	}
}

func TestBuildPodHonoursThePluginPod(t *testing.T) {
	run, test, plugin := fixture()
	input, err := BuildInput(run, test, plugin, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	plugin.Spec.Pod.Tolerations = []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "gpu", Effect: corev1.TaintEffectNoSchedule}}
	plugin.Spec.Pod.ServiceAccountName = ""
	automount := false
	plugin.Spec.Pod.AutomountServiceAccountToken = &automount
	plugin.Spec.Pod.Resources = corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}}
	plugin.Spec.Pod.Volumes = []corev1.Volume{{Name: "proc"}}
	plugin.Spec.Pod.VolumeMounts = []corev1.VolumeMount{{Name: "proc", MountPath: "/host/proc"}}
	plugin.Spec.Pod.HostNetwork = true

	pod, err := BuildPod(run, test, plugin, input, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	c := pod.Spec.Containers[0]
	if len(pod.Spec.Tolerations) != 1 && pod.Spec.Tolerations[0].Key == "" {
		t.Errorf("plugin tolerations were replaced: %+v", pod.Spec.Tolerations)
	}
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Error("the plugin asked for no token")
	}
	if c.Resources.Requests.Cpu().Equal(resource.MustParse("2")) == false || c.Resources.Limits.Cpu().Equal(resource.MustParse("1")) == false {
		t.Errorf("plugin resources must be kept and only missing ones defaulted: %+v", c.Resources)
	}
	if len(pod.Spec.Volumes) != 1 || len(c.VolumeMounts) != 1 || !pod.Spec.HostNetwork {
		t.Errorf("volumes and hostNetwork not applied: %+v", pod.Spec)
	}
}

func TestBuildPodWithoutAServiceAccountGetsNoToken(t *testing.T) {
	run, test, plugin := fixture()
	plugin.Spec.Pod.ServiceAccountName = ""
	input, err := BuildInput(run, test, plugin, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	pod, err := BuildPod(run, test, plugin, input, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Error("a plugin without a ServiceAccount must not get an API token")
	}
}
