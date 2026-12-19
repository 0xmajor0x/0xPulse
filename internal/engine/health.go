/*
Copyright 2026.

Licensed under Apache License, Version 2.0 (the "License");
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
	"cmp"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// Reasons of a node health value.
const (
	ReasonNodeNotReady = "NodeNotReady"
	ReasonFailingTests = "FailingTests"
	ReasonTestErrors   = "TestErrors"
	ReasonNotEvaluated = "NotEvaluated"
	ReasonNoTests      = "NoTests"
	ReasonAllPassing   = "AllTestsPassing"
)

// AssessHealth returns the overall health of a node from what its tests say.
//
//	Unhealthy  the kubelet is not ready, or tests fail and none passes
//	Degraded   some tests pass and some fail or error
//	Unknown    nothing was evaluated, or only errors were seen
//	Healthy    everything that was evaluated passes
func AssessHealth(kubeletReady bool, passing, failing, errored, tests int32) (v1alpha1.Health, string, string) {
	switch {
	case !kubeletReady:
		return v1alpha1.HealthUnhealthy, ReasonNodeNotReady, "the kubelet reports Ready=False"
	case failing > 0 && passing == 0:
		return v1alpha1.HealthUnhealthy, ReasonFailingTests, fmt.Sprintf("%d of %d tests failing, none passing", failing, tests)
	case failing > 0 || errored > 0:
		if passing == 0 {
			// Nothing was evaluated: errors say nothing about the node.
			return v1alpha1.HealthUnknown, ReasonTestErrors, fmt.Sprintf("%d of %d tests erroring, none evaluated", errored, tests)
		}
		reason := ReasonFailingTests
		if failing == 0 {
			reason = ReasonTestErrors
		}
		return v1alpha1.HealthDegraded, reason, fmt.Sprintf("%d passing, %d failing, %d erroring of %d tests", passing, failing, errored, tests)
	case passing > 0:
		return v1alpha1.HealthHealthy, ReasonAllPassing, fmt.Sprintf("all %d evaluated tests passing", passing)
	case tests == 0:
		return v1alpha1.HealthUnknown, ReasonNoTests, "no NodeTest targets the node"
	default:
		return v1alpha1.HealthUnknown, ReasonNotEvaluated, "no test has finished on the node yet"
	}
}

// negativePolarity lists the node conditions whose healthy value is False.
var negativePolarity = map[corev1.NodeConditionType]bool{
	corev1.NodeMemoryPressure:     true,
	corev1.NodeDiskPressure:       true,
	corev1.NodePIDPressure:        true,
	corev1.NodeNetworkUnavailable: true,
}

// KubeletState summarises what the Node object says about itself.
func KubeletState(node *corev1.Node) v1alpha1.NodeKubeletState {
	state := v1alpha1.NodeKubeletState{
		Unschedulable: node.Spec.Unschedulable,
		Taints:        int32(len(node.Spec.Taints)),
	}
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			state.Ready = condition.Status == corev1.ConditionTrue
		}
		healthy := condition.Status == corev1.ConditionTrue
		if negativePolarity[condition.Type] {
			healthy = condition.Status == corev1.ConditionFalse
		}
		if !healthy {
			state.Conditions = append(state.Conditions, fmt.Sprintf("%s=%s", condition.Type, condition.Status))
		}
	}
	return state
}

// DefaultLabelValue is the value of a label action that sets none.
const DefaultLabelValue = "failing"

// NodePlan is the set of taints and labels the engine wants on a node,
// collected from the actions of the tests the node is failing.
type NodePlan struct {
	Taints []corev1.Taint
	Labels map[string]string
	// Invalid collects human-readable reasons for actions that were skipped
	// because Kubernetes would reject their label/taint value.
	Invalid []string
}

// AddAction adds the taint and label actions of a failing test to the plan.
// namespace and name name the test and give the actions their default value.
// Two tests that declare the same taint key and effect collapse into the
// first one added. Actions with values Kubernetes rejects as label values are
// skipped and recorded in Invalid so they never block NodeHealth updates.
func (p *NodePlan) AddAction(actions v1alpha1.Actions, namespace, name string) {
	if taint := actions.Taint; taint != nil {
		value := taint.Value
		if value == "" {
			value = actionValue(namespace, name)
		}
		effect := taint.Effect
		if effect == "" {
			effect = string(corev1.TaintEffectNoSchedule)
		}
		if errs := validation.IsValidLabelValue(value); len(errs) > 0 {
			p.Invalid = append(p.Invalid, fmt.Sprintf("taint %s has invalid value %q: %s", taint.Key, value, strings.Join(errs, "; ")))
		} else if !p.hasTaint(taint.Key, effect) {
			p.Taints = append(p.Taints, corev1.Taint{Key: taint.Key, Value: value, Effect: corev1.TaintEffect(effect)})
		}
	}
	if label := actions.Label; label != nil {
		value := label.Value
		if value == "" {
			value = DefaultLabelValue
		}
		if errs := validation.IsValidLabelValue(value); len(errs) > 0 {
			p.Invalid = append(p.Invalid, fmt.Sprintf("label %s has invalid value %q: %s", label.Key, value, strings.Join(errs, "; ")))
			return
		}
		if p.Labels == nil {
			p.Labels = map[string]string{}
		}
		if _, exists := p.Labels[label.Key]; !exists {
			p.Labels[label.Key] = value
		}
	}
}

func (p *NodePlan) hasTaint(key, effect string) bool {
	for _, taint := range p.Taints {
		if taint.Key == key && string(taint.Effect) == effect {
			return true
		}
	}
	return false
}

// actionValue is the default taint value of a test: "<namespace>.<name>",
// shortened to the 63 characters a label value allows.
func actionValue(namespace, name string) string {
	value := namespace + "." + name
	if len(value) <= 63 {
		return value
	}
	return value[:54] + "." + shortHash(value)
}

// PlanNode returns the taints and labels the node should carry: everything
// the engine does not own is kept as is, and its own taints and labels are
// replaced by the plan. changed reports whether the node differs.
func PlanNode(node *corev1.Node, plan NodePlan) (taints []corev1.Taint, labels map[string]string, changed bool) {
	for _, taint := range node.Spec.Taints {
		if !IsOwnedKey(taint.Key) {
			taints = append(taints, taint)
		}
	}
	for key, value := range node.Labels {
		if !IsOwnedKey(key) {
			if labels == nil {
				labels = map[string]string{}
			}
			labels[key] = value
		}
	}
	taints = append(taints, plan.Taints...)
	for key, value := range plan.Labels {
		if labels == nil {
			labels = map[string]string{}
		}
		labels[key] = value
	}
	slices.SortFunc(taints, func(a, b corev1.Taint) int {
		return cmp.Or(cmp.Compare(a.Key, b.Key), cmp.Compare(a.Effect, b.Effect))
	})
	changed = !equalTaints(node.Spec.Taints, taints) || !equalLabels(ownedLabels(node.Labels), ownedLabels(labels))
	return taints, labels, changed
}

// ownedLabels keeps only the labels of a map that the engine owns.
func ownedLabels(labels map[string]string) map[string]string {
	owned := map[string]string{}
	for key, value := range labels {
		if IsOwnedKey(key) {
			owned[key] = value
		}
	}
	return owned
}

// equalTaints compares taint sets regardless of order. A taint is its key,
// effect and value; timeAdded is set by the API server and not compared.
func equalTaints(a, b []corev1.Taint) bool {
	if len(a) != len(b) {
		return false
	}
	key := func(t corev1.Taint) string {
		return strings.Join([]string{t.Key, string(t.Effect), t.Value}, "\x00")
	}
	counts := map[string]int{}
	for _, taint := range a {
		counts[key(taint)]++
	}
	for _, taint := range b {
		counts[key(taint)]--
		if counts[key(taint)] < 0 {
			return false
		}
	}
	return true
}

func equalLabels(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for key, value := range a {
		if b[key] != value {
			return false
		}
	}
	return true
}
