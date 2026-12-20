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
	"slices"

	corev1 "k8s.io/api/core/v1"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// Control-plane markers of a node.
const (
	ControlPlaneTaint = "node-role.kubernetes.io/control-plane"
	ControlPlaneLabel = "node-role.kubernetes.io/control-plane"
	LegacyMasterLabel = "node-role.kubernetes.io/master"
)

// Targets reports whether a node is targeted by the NodeTest spec. A selector
// key the node does not carry never matches, whatever the value; a key present
// with an empty value matches the empty value, as the label selectors of
// Kubernetes do.
func Targets(node *corev1.Node, spec *v1alpha1.NodeTestSpec) bool {
	if spec.IncludeControlPlane != nil && !*spec.IncludeControlPlane && IsControlPlane(node) {
		return false
	}
	if slices.Contains(spec.ExcludeNodes, node.Name) {
		return false
	}
	for key, value := range spec.NodeSelector {
		got, ok := node.Labels[key]
		if !ok || got != value {
			return false
		}
	}
	return true
}

// IsControlPlane reports whether the node carries a control-plane role marker.
// The standard control-plane label has an empty value, so key presence matters.
func IsControlPlane(node *corev1.Node) bool {
	if _, ok := node.Labels[ControlPlaneLabel]; ok {
		return true
	}
	if _, ok := node.Labels[LegacyMasterLabel]; ok {
		return true
	}
	for _, taint := range node.Spec.Taints {
		if taint.Key == ControlPlaneTaint {
			return true
		}
	}
	return false
}

// SelectNodes returns the names of the nodes targeted by the NodeTest spec,
// sorted by name.
func SelectNodes(nodes []corev1.Node, spec *v1alpha1.NodeTestSpec) []string {
	names := make([]string, 0, len(nodes))
	for i := range nodes {
		if Targets(&nodes[i], spec) {
			names = append(names, nodes[i].Name)
		}
	}
	slices.Sort(names)
	return names
}
