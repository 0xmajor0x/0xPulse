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

package main

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)

func taint(key, value string, effect corev1.TaintEffect) corev1.Taint {
	return corev1.Taint{Key: key, Value: value, Effect: effect}
}

func node(name string, taints ...corev1.Taint) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: corev1.NodeSpec{Taints: taints}}
}

func TestCheckNode(t *testing.T) {
	three := []corev1.Taint{
		taint("example.com/a", "", corev1.TaintEffectNoSchedule),
		taint("example.com/b", "x", corev1.TaintEffectNoExecute),
		taint("example.com/c", "", corev1.TaintEffectPreferNoSchedule),
	}
	two := []corev1.Taint{
		taint("example.com/a", "", corev1.TaintEffectNoSchedule),
		taint("node.kubernetes.io/not-ready", "", corev1.TaintEffectNoSchedule),
	}

	tests := []struct {
		name     string
		nodes    []*corev1.Node
		params   map[string]any
		wantFail bool
		// wantMetrics are the metrics the result must have.
		wantMetrics map[string]float64
		// wantDetails is the number of details the result must have.
		wantDetails int
		// wantErr is a substring of the error, if one is expected.
		wantErr string
	}{
		{
			name:  "node without taints",
			nodes: []*corev1.Node{node("n1")},
			wantMetrics: map[string]float64{
				"taints": 0, "taints_total": 0,
				"taints_no_schedule": 0, "taints_no_execute": 0, "taints_prefer_no_schedule": 0,
			},
			wantDetails: 0,
		},
		{
			name:  "three taints without params are only reported",
			nodes: []*corev1.Node{node("n1", three...)},
			wantMetrics: map[string]float64{
				"taints": 3, "taints_total": 3,
				"taints_no_schedule": 1, "taints_no_execute": 1, "taints_prefer_no_schedule": 1,
			},
			wantDetails: 3,
		},
		{
			name:        "maxTaints exceeded fails",
			nodes:       []*corev1.Node{node("n1", two...)},
			params:      map[string]any{"maxTaints": float64(1)},
			wantFail:    true,
			wantMetrics: map[string]float64{"taints": 2},
			wantDetails: 2,
		},
		{
			name:        "maxTaints not exceeded passes",
			nodes:       []*corev1.Node{node("n1", two...)},
			params:      map[string]any{"maxTaints": float64(2)},
			wantMetrics: map[string]float64{"taints": 2},
			wantDetails: 2,
		},
		{
			name:        "ignoreKeys drops the listed key only",
			nodes:       []*corev1.Node{node("n1", two...)},
			params:      map[string]any{"ignoreKeys": []any{"example.com/a"}},
			wantMetrics: map[string]float64{"taints": 1, "taints_total": 2, "taints_no_schedule": 1},
			wantDetails: 1,
		},
		{
			name:        "ignoreWellKnown drops kubernetes taints",
			nodes:       []*corev1.Node{node("n1", two...)},
			params:      map[string]any{"ignoreWellKnown": true},
			wantMetrics: map[string]float64{"taints": 1, "taints_total": 2},
			wantDetails: 1,
		},
		{
			name:        "countEffects counts only the listed effects",
			nodes:       []*corev1.Node{node("n1", three...)},
			params:      map[string]any{"countEffects": []any{"NoExecute"}},
			wantMetrics: map[string]float64{"taints": 1, "taints_total": 3, "taints_no_execute": 1},
			wantDetails: 1,
		},
		{
			name:    "node not found",
			nodes:   []*corev1.Node{node("other")},
			wantErr: `getting node "n1"`,
		},
		{
			name:    "unknown param field",
			nodes:   []*corev1.Node{node("n1")},
			params:  map[string]any{"nope": float64(1)},
			wantErr: "decoding params",
		},
		{
			name:    "negative maxTaints",
			nodes:   []*corev1.Node{node("n1")},
			params:  map[string]any{"maxTaints": float64(-1)},
			wantErr: "maxTaints must not be negative",
		},
		{
			name:    "unknown effect",
			nodes:   []*corev1.Node{node("n1")},
			params:  map[string]any{"countEffects": []any{"Maybe"}},
			wantErr: `unknown effect "Maybe"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clientset := fake.NewSimpleClientset()
			for _, n := range tt.nodes {
				if _, err := clientset.CoreV1().Nodes().Create(context.Background(), n, metav1.CreateOptions{}); err != nil {
					t.Fatalf("creating node: %v", err)
				}
			}
			in := &sdk.Input{Node: "n1", Params: tt.params}

			result, err := checkNode(context.Background(), clientset, in)

			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("checkNode() error = %v, want an error containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("checkNode() unexpected error: %v", err)
			}
			if gotFail := result.Status == sdk.Fail; gotFail != tt.wantFail {
				t.Errorf("Status = %s (fail=%t), want fail=%t; summary %q", result.Status, gotFail, tt.wantFail, result.Summary)
			}
			if tt.wantFail && !strings.Contains(result.Summary, "more than the allowed") {
				t.Errorf("Summary = %q, want it to mention the allowed maximum", result.Summary)
			}
			for metric, want := range tt.wantMetrics {
				if got, ok := result.Metrics[metric]; !ok || got != want {
					t.Errorf("Metrics[%q] = %v (present=%t), want %v", metric, got, ok, want)
				}
			}
			if len(result.Details) != tt.wantDetails {
				t.Errorf("got %d details, want %d: %+v", len(result.Details), tt.wantDetails, result.Details)
			}
		})
	}
}

func TestCheckNodeDetailSeverities(t *testing.T) {
	clientset := fake.NewSimpleClientset(node("n1",
		taint("example.com/a", "va", corev1.TaintEffectNoSchedule),
		taint("example.com/b", "", corev1.TaintEffectNoExecute),
		taint("example.com/c", "", corev1.TaintEffectPreferNoSchedule),
	))
	in := &sdk.Input{Node: "n1"}

	result, err := checkNode(context.Background(), clientset, in)
	if err != nil {
		t.Fatalf("checkNode() unexpected error: %v", err)
	}

	want := []sdk.Detail{
		{Name: "example.com/a", Value: "NoSchedule", Message: "va", Severity: "warning"},
		{Name: "example.com/b", Value: "NoExecute", Severity: "error"},
		{Name: "example.com/c", Value: "PreferNoSchedule", Severity: "info"},
	}
	if len(result.Details) != len(want) {
		t.Fatalf("got %d details, want %d", len(result.Details), len(want))
	}
	for i := range want {
		if result.Details[i] != want[i] {
			t.Errorf("Details[%d] = %+v, want %+v", i, result.Details[i], want[i])
		}
	}
}
