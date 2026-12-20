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

package controller

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// The Expectations condition counts only outputs of kind metric as declared
// metrics: an output declared as a detail never satisfies an expectation,
// and without the distinction the run would be scheduled and then always
// fail with MetricMissing.
func TestSetConditionsCountsOnlyMetricOutputsAsDeclared(t *testing.T) {
	for _, tc := range []struct {
		name        string
		outputs     []v1alpha1.PluginOutput
		expects     []string
		wantStatus  metav1.ConditionStatus
		wantReason  string
		wantMessage string
	}{
		{
			name:        "an expectation on an output declared as a detail is undeclared",
			outputs:     []v1alpha1.PluginOutput{{Name: "scores", Kind: "detail"}},
			expects:     []string{"scores"},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  ReasonUndeclaredMetric,
			wantMessage: "metrics not declared as metrics by Plugin echo: scores (declared as details: scores)",
		},
		{
			name:        "an expectation on an output declared as a metric is declared",
			outputs:     []v1alpha1.PluginOutput{{Name: "scores", Kind: "metric"}},
			expects:     []string{"scores"},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  ReasonMetricsDeclared,
			wantMessage: "every expectation uses a declared metric",
		},
		{
			name:        "an empty kind is the default of the CRD and counts",
			outputs:     []v1alpha1.PluginOutput{{Name: "scores"}},
			expects:     []string{"scores"},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  ReasonMetricsDeclared,
			wantMessage: "every expectation uses a declared metric",
		},
		{
			name:        "a Plugin that declares nothing contradicts no expectation",
			expects:     []string{"scores"},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  ReasonMetricsDeclared,
			wantMessage: "every expectation uses a declared metric",
		},
		{
			name:        "a detail among the missing outputs is named in the message",
			outputs:     []v1alpha1.PluginOutput{{Name: "m", Kind: "metric"}, {Name: "d", Kind: "detail"}},
			expects:     []string{"absent", "d"},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  ReasonUndeclaredMetric,
			wantMessage: "metrics not declared as metrics by Plugin echo: absent, d (declared as details: d)",
		},
		{
			name:        "a kind the CRD rejects counts as nothing and is named as absent",
			outputs:     []v1alpha1.PluginOutput{{Name: "scores", Kind: "gauge"}},
			expects:     []string{"scores"},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  ReasonUndeclaredMetric,
			wantMessage: "metrics not declared by Plugin echo: scores",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newTest("ns", "t", nil)
			test.Generation = 4
			for _, name := range tc.expects {
				test.Spec.Expect = append(test.Spec.Expect, v1alpha1.Expectation{Metric: name, Op: v1alpha1.CompareEq, Value: enginePtr(1.0)})
			}
			plugin := echoPlugin("ns")
			plugin.Spec.Outputs = tc.outputs

			var status v1alpha1.NodeTestStatus
			setConditions(&status, test, true, plugin, []string{"w1"}, nil, nil)

			got := findCondition(t, status.Conditions, ConditionExpectations)
			if got.Status != tc.wantStatus || got.Reason != tc.wantReason || got.Message != tc.wantMessage {
				t.Errorf("Expectations condition = %s/%s %q, want %s/%s %q",
					got.Status, got.Reason, got.Message, tc.wantStatus, tc.wantReason, tc.wantMessage)
			}
		})
	}
}
