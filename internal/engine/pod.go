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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)

// Default resources of the plugin container when the Plugin does not set
// any.
var (
	defaultRequests = corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("10m"),
		corev1.ResourceMemory: resource.MustParse("16Mi"),
	}
	defaultLimits = corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("1"),
		corev1.ResourceMemory: resource.MustParse("256Mi"),
	}
)

// Settings of a NodeTest with its defaults applied.
type Settings struct {
	Timeout          time.Duration
	Priority         int32
	FailureThreshold int32
	SuccessThreshold int32
	HistoryLimit     int32
	MaxConcurrent    int32
	Concurrency      v1alpha1.ConcurrencyPolicy
}

// SettingsOf returns the effective settings of a NodeTest.
func SettingsOf(test *v1alpha1.NodeTest) Settings {
	spec := test.Spec
	// The CRD defaults concurrencyPolicy to Forbid on write; the engine
	// applies the same default to an object that reached it without
	// defaulting, so the Go side and the markers agree.
	concurrency := spec.ConcurrencyPolicy
	if concurrency == "" {
		concurrency = v1alpha1.ConcurrencyForbid
	}
	return Settings{
		Timeout:          time.Duration(valueOr(spec.TimeoutSeconds, v1alpha1.DefaultTimeoutSeconds)) * time.Second,
		Priority:         valueOr(spec.Priority, 0),
		FailureThreshold: valueOr(spec.FailureThreshold, v1alpha1.DefaultFailureThreshold),
		SuccessThreshold: valueOr(spec.SuccessThreshold, v1alpha1.DefaultSuccessThreshold),
		HistoryLimit:     valueOr(spec.HistoryLimit, v1alpha1.DefaultHistoryLimit),
		MaxConcurrent:    valueOr(spec.MaxConcurrentRuns, 0),
		Concurrency:      concurrency,
	}
}

func valueOr[T int32 | int64](v *T, fallback T) T {
	if v != nil {
		return *v
	}
	return fallback
}

// MaxParamsBytes bounds the Input of a plugin as JSON. One environment
// string of a Linux process is at most MAX_ARG_STRLEN (128 KiB), the Input
// carries more than the params (the run, the node, the deadline), and every
// Pod of every target carries the whole JSON, so params beyond 64 KiB could
// never start a container and are refused at dispatch instead.
const MaxParamsBytes = 64 << 10

// BuildInput returns the Input the plugin receives for a run.
func BuildInput(run *v1alpha1.CheckRun, test *v1alpha1.NodeTest, plugin *v1alpha1.Plugin, deadline time.Time) (*sdk.Input, error) {
	in := &sdk.Input{
		APIVersion: sdk.APIVersion,
		Run: sdk.Run{
			Name:      run.Name,
			Namespace: run.Namespace,
			UID:       string(run.UID),
			Test:      test.Name,
			Plugin:    plugin.Name,
			Trigger:   sdk.Trigger(TriggerOf(run)),
		},
		Node:     run.Spec.Node,
		Deadline: &deadline,
	}
	if test.Spec.Params != nil && len(test.Spec.Params.Raw) > 0 {
		params, err := parseParams(test.Spec.Params.Raw)
		if err != nil {
			return nil, fmt.Errorf("%s: params must be a JSON object: %w", ReasonInvalidParams, err)
		}
		in.Params = params
	}
	n, err := in.JSON()
	if err != nil {
		return nil, fmt.Errorf("encoding plugin input: %w", err)
	}
	if len(n) > MaxParamsBytes {
		return nil, fmt.Errorf("the input of the plugin is %d bytes as JSON, at most %d reach it (engine.MaxParamsBytes): the params of the NodeTest are too large", len(n), MaxParamsBytes)
	}
	return in, nil
}

// parseParams decodes the params of a NodeTest as a generic JSON object in
// which every number is a json.Number, that is the digits it was written with:
// an integer above 2^53 must reach the plugin as it is, and no float64 holds
// it. json.Unmarshal makes a float64 of every number, so it only validates
// (one object, nothing after it, no number outside the range of a float64,
// exactly what it rejected before) and a decoder with UseNumber reads the same
// bytes a second time for the values.
func parseParams(raw []byte) (map[string]any, error) {
	var probe map[string]any
	if err := json.Unmarshal(raw, &probe); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var params map[string]any
	if err := dec.Decode(&params); err != nil {
		return nil, err
	}
	return params, nil
}

// BuildPod returns the plugin Pod of a run, pinned to the node under test.
// The caller sets the owner reference.
func BuildPod(run *v1alpha1.CheckRun, test *v1alpha1.NodeTest, plugin *v1alpha1.Plugin, input *sdk.Input, timeout time.Duration) (*corev1.Pod, error) {
	podSpec := plugin.Spec.Pod
	inputJSON, err := input.JSON()
	if err != nil {
		return nil, fmt.Errorf("encoding plugin input: %w", err)
	}
	deadline := max(int64(timeout/time.Second), 1)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      PodName(run.UID, run.Namespace, run.Name),
			Namespace: run.Namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "node-health-engine",
				v1alpha1.LabelManaged:          "true",
				v1alpha1.LabelTrigger:          string(TriggerOf(run)),
			},
		},
		Spec: corev1.PodSpec{
			NodeName:              run.Spec.Node,
			RestartPolicy:         corev1.RestartPolicyNever,
			ServiceAccountName:    podSpec.ServiceAccountName,
			HostNetwork:           podSpec.HostNetwork,
			PriorityClassName:     podSpec.PriorityClassName,
			ImagePullSecrets:      podSpec.ImagePullSecrets,
			Volumes:               podSpec.Volumes,
			Tolerations:           podSpec.Tolerations,
			ActiveDeadlineSeconds: &deadline,
		},
	}
	// The Pod needs a token exactly when the plugin asked for an identity.
	automount := podSpec.AutomountServiceAccountToken != nil && *podSpec.AutomountServiceAccountToken ||
		podSpec.AutomountServiceAccountToken == nil && podSpec.ServiceAccountName != ""
	pod.Spec.AutomountServiceAccountToken = &automount
	// Checks are most useful on tainted nodes, so tolerate everything unless told otherwise.
	if len(pod.Spec.Tolerations) == 0 {
		pod.Spec.Tolerations = []corev1.Toleration{{Operator: corev1.TolerationOpExists}}
	}
	for key, value := range map[string]string{
		v1alpha1.LabelCheckRun: run.Name,
		v1alpha1.LabelTest:     test.Name,
		v1alpha1.LabelNode:     run.Spec.Node,
		v1alpha1.LabelPlugin:   plugin.Name,
	} {
		if len(value) <= 63 && len(validation.IsValidLabelValue(value)) == 0 {
			pod.Labels[key] = value
		}
	}

	// Put plugin Env before engineEnv so a plugin cannot override NHE_* variables
	// (kubelet resolves duplicate env names last-wins).
	env := make([]corev1.EnvVar, 0, len(podSpec.Env)+6)
	env = append(env, podSpec.Env...)
	env = append(env, engineEnv(run, test, plugin, string(inputJSON))...)

	container := corev1.Container{
		Name:         ContainerName,
		Image:        podSpec.Image,
		Command:      podSpec.Command,
		Args:         podSpec.Args,
		Env:          env,
		Resources:    podSpec.Resources,
		VolumeMounts: podSpec.VolumeMounts,
	}
	if container.Resources.Requests == nil {
		container.Resources.Requests = defaultRequests
	}
	if container.Resources.Limits == nil {
		container.Resources.Limits = defaultLimits
	}
	container.SecurityContext = podSpec.SecurityContext
	if container.SecurityContext == nil {
		container.SecurityContext = &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
			SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		}
	}
	pod.Spec.Containers = []corev1.Container{container}
	return pod, nil
}

// engineEnv returns the NHE_* variables of the plugin container.
func engineEnv(run *v1alpha1.CheckRun, test *v1alpha1.NodeTest, plugin *v1alpha1.Plugin, inputJSON string) []corev1.EnvVar {
	return []corev1.EnvVar{
		{Name: sdk.EnvInput, Value: inputJSON},
		{Name: sdk.EnvNode, Value: run.Spec.Node},
		{Name: sdk.EnvRun, Value: run.Name},
		{Name: sdk.EnvTest, Value: test.Name},
		{Name: sdk.EnvPlugin, Value: plugin.Name},
		{Name: sdk.EnvTrigger, Value: string(TriggerOf(run))},
	}
}
