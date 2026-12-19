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

// Command taints is a node-health-engine plugin that counts the taints of
// the node it runs on.
//
// The plugin only reports. Whether a number of taints is acceptable is up to
// the NodeTest: either through maxTaints or through an expectation on the
// taints metric.
package main

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubernetes "k8s.io/client-go/kubernetes"

	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)

// params are the NodeTest params of the plugin.
type params struct {
	// IgnoreKeys are taint keys that are not counted. Empty means nothing is ignored.
	IgnoreKeys []string `json:"ignoreKeys,omitempty"`
	// IgnoreWellKnown skips taints owned by Kubernetes itself (key prefix
	// "node.kubernetes.io/"). Default false.
	IgnoreWellKnown bool `json:"ignoreWellKnown,omitempty"`
	// CountEffects restricts counting to these taint effects: NoSchedule,
	// NoExecute, PreferNoSchedule. Empty means all effects.
	CountEffects []string `json:"countEffects,omitempty"`
	// MaxTaints, when set, makes the result Fail if the counted taints exceed
	// it. When unset the result is always Pass and taints are only reported.
	MaxTaints *int `json:"maxTaints,omitempty"`
}

// wellKnownPrefix marks the taints Kubernetes itself puts on nodes.
const wellKnownPrefix = "node.kubernetes.io/"

var validEffects = []string{
	string(corev1.TaintEffectNoSchedule),
	string(corev1.TaintEffectNoExecute),
	string(corev1.TaintEffectPreferNoSchedule),
}

func main() {
	sdk.Main(check)
}

// check builds the clientset and runs the check against it.
func check(ctx context.Context, in *sdk.Input) (*sdk.Result, error) {
	clientset, err := sdk.KubernetesClient()
	if err != nil {
		return nil, err
	}
	return checkNode(ctx, clientset, in)
}

// checkNode counts the taints of the node of the input.
func checkNode(ctx context.Context, clientset kubernetes.Interface, in *sdk.Input) (*sdk.Result, error) {
	p := params{}
	if err := in.DecodeParams(&p); err != nil {
		return nil, err
	}
	if p.MaxTaints != nil && *p.MaxTaints < 0 {
		return nil, fmt.Errorf("maxTaints must not be negative")
	}
	for _, effect := range p.CountEffects {
		if !slices.Contains(validEffects, effect) {
			return nil, fmt.Errorf("unknown effect %q in countEffects", effect)
		}
	}

	node, err := clientset.CoreV1().Nodes().Get(ctx, in.Node, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("getting node %q: %w", in.Node, err)
	}

	metrics := map[string]float64{
		"taints":                    0,
		"taints_total":              float64(len(node.Spec.Taints)),
		"taints_no_schedule":        0,
		"taints_no_execute":         0,
		"taints_prefer_no_schedule": 0,
	}
	var details []sdk.Detail
	for _, taint := range node.Spec.Taints {
		if slices.Contains(p.IgnoreKeys, taint.Key) {
			continue
		}
		if p.IgnoreWellKnown && strings.HasPrefix(taint.Key, wellKnownPrefix) {
			continue
		}
		if len(p.CountEffects) > 0 && !slices.Contains(p.CountEffects, string(taint.Effect)) {
			continue
		}
		metrics["taints"]++
		switch taint.Effect {
		case corev1.TaintEffectNoSchedule:
			metrics["taints_no_schedule"]++
		case corev1.TaintEffectNoExecute:
			metrics["taints_no_execute"]++
		case corev1.TaintEffectPreferNoSchedule:
			metrics["taints_prefer_no_schedule"]++
		}
		details = append(details, sdk.Detail{
			Name:     taint.Key,
			Value:    string(taint.Effect),
			Message:  taint.Value,
			Severity: severityOf(taint.Effect),
		})
	}

	count := int(metrics["taints"])
	result := sdk.Passf("node %s has %d taint(s)", in.Node, count)
	if p.MaxTaints != nil && count > *p.MaxTaints {
		result = sdk.Failf("node %s has %d taint(s), more than the allowed %d", in.Node, count, *p.MaxTaints)
	}
	return result.WithMetrics(metrics).WithDetails(details), nil
}

// severityOf grades a taint by how much it disturbs the node's workloads.
func severityOf(effect corev1.TaintEffect) string {
	switch effect {
	case corev1.TaintEffectNoExecute:
		return "error"
	case corev1.TaintEffectNoSchedule:
		return "warning"
	default:
		return "info"
	}
}
