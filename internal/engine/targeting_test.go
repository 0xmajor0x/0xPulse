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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// Issue #96: a selector key that the node does not carry never matches,
// whatever the value; a key present with an empty value matches the empty
// value, as the label selectors of Kubernetes do. Before the fix a missing
// key read as the empty string, so an empty selector value matched every
// node that does not carry the label.
func TestTargetsSelectorValues(t *testing.T) {
	labeled := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:   "labeled",
		Labels: map[string]string{"role": "worker", "tier": ""},
	}}
	unlabeled := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "unlabeled"}}

	cases := map[string]struct {
		node     *corev1.Node
		selector map[string]string
		want     bool
	}{
		"absent key with an empty value":    {labeled, map[string]string{"gone": ""}, false},
		"present key with an empty value":   {labeled, map[string]string{"tier": ""}, true},
		"present key with another value":    {labeled, map[string]string{"role": "gpu"}, false},
		"present key with an equal value":   {labeled, map[string]string{"role": "worker"}, true},
		"absent key with a non-empty value": {labeled, map[string]string{"gone": "x"}, false},
		"two keys where one is absent":      {labeled, map[string]string{"role": "worker", "gone": ""}, false},
		"nil labels with an empty value":    {unlabeled, map[string]string{"role": ""}, false},
		"empty selector":                    {labeled, map[string]string{}, true},
	}
	for name, tc := range cases {
		spec := v1alpha1.NodeTestSpec{NodeSelector: tc.selector}
		if got := Targets(tc.node, &spec); got != tc.want {
			t.Errorf("%s: Targets() = %t, want %t", name, got, tc.want)
		}
	}
}

// Issue #96 through SelectNodes: only the node that carries the label with
// the empty value is a target; a node without labels and a node that carries
// the key with another value are not.
func TestSelectNodesEmptySelectorValue(t *testing.T) {
	cp := corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:   "cp",
		Labels: map[string]string{ControlPlaneLabel: ""},
	}}
	worker := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker"}}
	other := corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:   "other",
		Labels: map[string]string{ControlPlaneLabel: "spot"},
	}}
	spec := v1alpha1.NodeTestSpec{NodeSelector: map[string]string{ControlPlaneLabel: ""}}
	if got := strings.Join(SelectNodes([]corev1.Node{cp, worker, other}, &spec), " "); got != "cp" {
		t.Errorf("SelectNodes() = %q, want %q", got, "cp")
	}
}
