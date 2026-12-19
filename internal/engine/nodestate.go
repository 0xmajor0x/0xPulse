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
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// RunView is the projection of a finished CheckRun the node state is derived
// from.
type RunView struct {
	Name       string
	Verdict    v1alpha1.Verdict
	FinishedAt time.Time
	Reason     string
	Summary    string
	Metrics    map[string]float64
}

// SortRuns orders runs oldest first: by finish time, then by name.
func SortRuns(runs []RunView) {
	slices.SortStableFunc(runs, func(a, b RunView) int {
		if c := a.FinishedAt.Compare(b.FinishedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
}

// RetentionLimit returns how many finished CheckRuns per node must be kept so
// that history pruning can never flip a still-failing node back to recovered:
// it must retain enough slots for a full failure streak followed by
// successThreshold-1 passes.
func RetentionLimit(historyLimit, failureThreshold, successThreshold int32) int32 {
	return max(historyLimit, failureThreshold+successThreshold-1)
}

// DeriveNodeState replays the finished runs of one node, oldest first, and
// returns the state they add up to. Because the state is a pure function of
// the retained history, recomputing it after an engine restart or a retry
// gives the same answer.
//
// A failed run extends the failure streak and a passed run the success
// streak; an error says nothing about the node and changes neither. The node
// is failing once the failure streak reaches failureThreshold and stays so
// until the success streak reaches successThreshold.
func DeriveNodeState(runs []RunView, failureThreshold, successThreshold int32) v1alpha1.NodeState {
	state := v1alpha1.NodeState{}
	for _, run := range runs {
		previous := state.Verdict
		switch run.Verdict {
		case v1alpha1.VerdictPass:
			state.ConsecutiveSuccesses++
			state.ConsecutiveFailures = 0
			if state.Failing && state.ConsecutiveSuccesses >= successThreshold {
				state.Failing = false
			}
		case v1alpha1.VerdictFail:
			state.ConsecutiveFailures++
			state.ConsecutiveSuccesses = 0
			if !state.Failing && state.ConsecutiveFailures >= failureThreshold {
				state.Failing = true
			}
		case v1alpha1.VerdictError:
			// Neutral: keep both streaks and the failing flag.
		}
		state.Verdict = run.Verdict
		state.LastRun = run.Name
		state.Reason = run.Reason
		state.Summary = run.Summary
		if run.Verdict != v1alpha1.VerdictError || len(run.Metrics) > 0 {
			state.Metrics = run.Metrics
		}
		finished := run.FinishedAt
		state.LastRunTime = &metav1.Time{Time: finished}
		if previous != run.Verdict {
			state.Since = &metav1.Time{Time: finished}
		}
	}
	return state
}

// Summarize counts the node states of a NodeTest.
func Summarize(states []v1alpha1.NodeState) v1alpha1.NodeTestSummary {
	var summary v1alpha1.NodeTestSummary
	for _, state := range states {
		summary.Total++
		if state.Failing {
			summary.Failing++
		}
		switch state.Verdict {
		case v1alpha1.VerdictPass:
			summary.Pass++
		case v1alpha1.VerdictFail:
			summary.Fail++
		case v1alpha1.VerdictError:
			summary.Error++
		default:
			summary.Unknown++
		}
	}
	return summary
}
