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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)

// The CRD defaults concurrencyPolicy to Forbid and trigger to Manual on
// write. An object that reaches the engine without defaulting - the fake
// client of the unit tests, or a write around the API server - carries the
// empty string, and the engine applies the same defaults in Go.

func TestSettingsOfDefaultsTheConcurrencyPolicy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy v1alpha1.ConcurrencyPolicy
		want   v1alpha1.ConcurrencyPolicy
	}{
		{name: "an empty policy is Forbid", policy: "", want: v1alpha1.ConcurrencyForbid},
		{name: "Forbid stays Forbid", policy: v1alpha1.ConcurrencyForbid, want: v1alpha1.ConcurrencyForbid},
		{name: "Allow stays Allow", policy: v1alpha1.ConcurrencyAllow, want: v1alpha1.ConcurrencyAllow},
		{name: "Replace stays Replace", policy: v1alpha1.ConcurrencyReplace, want: v1alpha1.ConcurrencyReplace},
		{name: "an unknown value passes as it is", policy: "Sometimes", want: "Sometimes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := &v1alpha1.NodeTest{}
			test.Spec.ConcurrencyPolicy = tc.policy
			if got := SettingsOf(test).Concurrency; got != tc.want {
				t.Errorf("SettingsOf().Concurrency = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestTriggerOfDefaultsToManual(t *testing.T) {
	for _, tc := range []struct {
		name    string
		trigger v1alpha1.Trigger
		want    v1alpha1.Trigger
	}{
		{name: "an empty trigger is Manual", trigger: "", want: v1alpha1.TriggerManual},
		{name: "Manual stays Manual", trigger: v1alpha1.TriggerManual, want: v1alpha1.TriggerManual},
		{name: "Schedule stays Schedule", trigger: v1alpha1.TriggerSchedule, want: v1alpha1.TriggerSchedule},
		{name: "Trigger stays Trigger", trigger: v1alpha1.TriggerByEvent, want: v1alpha1.TriggerByEvent},
		{name: "an unknown value passes as it is", trigger: "Eventually", want: "Eventually"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := &v1alpha1.CheckRun{}
			run.Spec.Trigger = tc.trigger
			if got := TriggerOf(run); got != tc.want {
				t.Errorf("TriggerOf() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestThePluginSeesTheDefaultedTrigger pins the three places a run's trigger
// reaches a plugin or a label through: the Input, the trigger label of the
// plugin Pod and the NHE_TRIGGER variable.
func TestThePluginSeesTheDefaultedTrigger(t *testing.T) {
	for _, tc := range []struct {
		name    string
		trigger v1alpha1.Trigger
		want    string
	}{
		{name: "an empty trigger reaches the plugin as Manual", trigger: "", want: "Manual"},
		{name: "a set trigger reaches the plugin as it is", trigger: v1alpha1.TriggerSchedule, want: "Schedule"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := &v1alpha1.CheckRun{
				ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: "ns", UID: types.UID("uid-probe")},
				Spec:       v1alpha1.CheckRunSpec{Test: "t", Node: "w1", Trigger: tc.trigger},
			}
			test := &v1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{Name: "t", Namespace: "ns"}}
			plugin := &v1alpha1.Plugin{
				ObjectMeta: metav1.ObjectMeta{Name: "echo", Namespace: "ns"},
				Spec: v1alpha1.PluginSpec{Pod: v1alpha1.PluginPod{
					Image:   "busybox:1.36",
					Command: []string{"sh", "-c"},
					Args:    []string{"true"},
				}},
			}
			in, err := BuildInput(run, test, plugin, time.Now().Add(time.Minute))
			if err != nil {
				t.Fatalf("BuildInput() error = %v", err)
			}
			if got := string(in.Run.Trigger); got != tc.want {
				t.Errorf("Input.Run.Trigger = %q, want %q", got, tc.want)
			}
			pod, err := BuildPod(run, test, plugin, in, time.Minute)
			if err != nil {
				t.Fatalf("BuildPod() error = %v", err)
			}
			if got := pod.Labels[v1alpha1.LabelTrigger]; got != tc.want {
				t.Errorf("the trigger label of the Pod = %q, want %q", got, tc.want)
			}
			var env *corev1.EnvVar
			for i := range pod.Spec.Containers[0].Env {
				if pod.Spec.Containers[0].Env[i].Name == sdk.EnvTrigger {
					env = &pod.Spec.Containers[0].Env[i]
				}
			}
			if env == nil {
				t.Fatalf("the plugin container has no %s variable", sdk.EnvTrigger)
			}
			if env.Value != tc.want {
				t.Errorf("%s = %q, want %q", sdk.EnvTrigger, env.Value, tc.want)
			}
		})
	}
}
