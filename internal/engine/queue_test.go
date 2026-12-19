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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

func pending(name, node, test string, priority int32, created time.Time) Candidate {
	return Candidate{
		Run: &v1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", CreationTimestamp: metav1.Time{Time: created}},
			Spec:       v1alpha1.CheckRunSpec{Test: test, Node: node},
		},
		Priority: priority,
	}
}

func TestSortPending(t *testing.T) {
	now := time.Now()
	older := now.Add(-time.Minute)
	candidates := []Candidate{
		pending("low-old", "a", "t1", 0, older),
		pending("high-new", "b", "t1", 10, now),
		pending("low-new", "c", "t1", 0, now),
		pending("high-old", "d", "t1", 10, older),
		pending("newer", "e", "t1", 0, now.Add(time.Second)),
	}
	SortPending(candidates)
	want := []string{"high-old", "high-new", "low-old", "low-new", "newer"}
	for i, name := range want {
		if candidates[i].Run.Name != name {
			t.Fatalf("position %d is %q, want %q; order is %v", i, candidates[i].Run.Name, name, names(candidates))
		}
	}
}

func names(candidates []Candidate) []string {
	out := make([]string, len(candidates))
	for i, c := range candidates {
		out[i] = c.Run.Name
	}
	return out
}

func TestBudget(t *testing.T) {
	// Two runs in total, one per node.
	budget := NewBudget(2, 1)
	first := pending("r1", "node-a", "t1", 0, time.Now()).Run
	second := pending("r2", "node-b", "t1", 0, time.Now()).Run
	sameNode := pending("r3", "node-a", "t2", 0, time.Now()).Run
	third := pending("r4", "node-c", "t2", 0, time.Now()).Run

	if !budget.Fits(first, 0) || !budget.Fits(second, 0) {
		t.Fatal("an empty budget must have room")
	}
	budget.Reserve(first, 0)
	budget.Reserve(second, 0)

	if budget.Fits(sameNode, 0) {
		t.Error("a second run on node-a must not fit with maxConcurrentPerNode=1")
	}
	if budget.Fits(third, 0) {
		t.Error("a third run must not fit with maxConcurrentRuns=2")
	}

	// The per test limit counts running runs of the same test.
	narrow := NewBudget(0, 0)
	narrow.Add(pending("x1", "n1", "t1", 0, time.Now()).Run, 2)
	narrow.Add(pending("x2", "n2", "t1", 0, time.Now()).Run, 2)
	thirdOfTest := pending("x3", "n3", "t1", 0, time.Now()).Run
	if narrow.Fits(thirdOfTest, 2) {
		t.Error("a third run of t1 must not fit with maxConcurrentRuns=2 on the NodeTest")
	}
	if !narrow.Fits(pending("y1", "n3", "t2", 0, time.Now()).Run, 2) {
		t.Error("a run of another test must fit")
	}
	// Zero means unlimited.
	if !narrow.Fits(thirdOfTest, 0) {
		t.Error("with no per test limit the run must fit")
	}
}
