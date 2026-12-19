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
	"cmp"
	"slices"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// Candidate is a pending CheckRun together with the queue settings of its
// NodeTest.
type Candidate struct {
	Run *v1alpha1.CheckRun
	// Priority of the NodeTest; higher is dispatched first.
	Priority int32
	// MaxConcurrentRuns of the NodeTest; zero means unlimited.
	MaxConcurrent int32
}

// SortPending orders candidates the way the dispatcher admits them: higher
// priority first, then the oldest run, then namespace and name.
func SortPending(candidates []Candidate) {
	slices.SortStableFunc(candidates, func(a, b Candidate) int {
		if c := cmp.Compare(b.Priority, a.Priority); c != 0 {
			return c
		}
		if c := a.Run.CreationTimestamp.Compare(b.Run.CreationTimestamp.Time); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Run.Namespace, b.Run.Namespace); c != 0 {
			return c
		}
		return cmp.Compare(a.Run.Name, b.Run.Name)
	})
}

// Budget tracks the capacity of the queue dispatcher while it walks the
// pending runs. A limit of zero means unlimited.
type Budget struct {
	global  int
	perNode int

	running  int
	perNodes map[string]int
	perTests map[string]int
}

// NewBudget returns an empty budget with the engine wide limits.
func NewBudget(global, perNode int) *Budget {
	return &Budget{
		global:   global,
		perNode:  perNode,
		perNodes: map[string]int{},
		perTests: map[string]int{},
	}
}

// Add accounts for a run that is already running.
func (b *Budget) Add(run *v1alpha1.CheckRun, testLimit int32) {
	b.Reserve(run, testLimit)
}

// Fits reports whether admitting run would keep every limit.
func (b *Budget) Fits(run *v1alpha1.CheckRun, testLimit int32) bool {
	if b.global > 0 && b.running >= b.global {
		return false
	}
	if b.perNode > 0 && b.perNodes[run.Spec.Node] >= b.perNode {
		return false
	}
	if testLimit > 0 && b.perTests[run.Namespace+"/"+run.Spec.Test] >= int(testLimit) {
		return false
	}
	return true
}

// Reserve accounts for a run that is about to be dispatched.
func (b *Budget) Reserve(run *v1alpha1.CheckRun, testLimit int32) {
	b.running++
	b.perNodes[run.Spec.Node]++
	b.perTests[run.Namespace+"/"+run.Spec.Test]++
}
