//go:build integration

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

package integration

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// TestSuiteRemovesStaleScenarioNodes pins the guard that TestMain runs
// before the scenarios (#144): one Node with the marker of the suite, of the
// kind a killed run leaves behind, is gone once removeStaleScenarioNodes has
// run, and the helper reports one; on the clean cluster a second call
// reports zero. The call itself in TestMain is one line and is read, not
// tested; the incident behind the guard - a killed run that left 999 fake
// Nodes on the cluster, which the next run of the suite took for targets -
// is recorded on the issue and is not reproduced on purpose.
func TestSuiteRemovesStaleScenarioNodes(t *testing.T) {
	ctx := context.Background()
	stale := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "nhe-stale-guard",
			Labels: map[string]string{scenarioLabel: "stale-guard"},
		},
	}
	if err := k8sClient.Create(ctx, stale); err != nil {
		t.Fatalf("creating the stale scenario Node: %v", err)
	}

	removed, err := removeStaleScenarioNodes(ctx)
	if err != nil {
		t.Fatalf("removing stale scenario Nodes: %v", err)
	}
	if removed != 1 {
		t.Fatalf("the guard removed %d stale scenario Node(s), want 1", removed)
	}
	waitUntil(t, defaultWaitTimeout, "the stale scenario Node to be gone", func() (bool, error) {
		var node corev1.Node
		err := k8sClient.Get(ctx, types.NamespacedName{Name: stale.Name}, &node)
		if err == nil {
			return false, nil
		}
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	})

	// On a clean cluster nothing is removed and nothing fails.
	removed, err = removeStaleScenarioNodes(ctx)
	if err != nil {
		t.Fatalf("the second call of the guard failed: %v", err)
	}
	if removed != 0 {
		t.Fatalf("the second call of the guard removed %d stale scenario Node(s), want 0", removed)
	}
}
