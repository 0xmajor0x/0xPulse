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
	"encoding/json"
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

// MaxStatusNodes caps how many entries the status of a NodeTest carries in
// status.nodes[]. An entry is about 220 bytes of JSON with a short summary
// and no metrics, and about 19 KB at its worst: a 512-byte summary (the cap
// of ParseResult) and 128 metrics whose names are 128 bytes each (the same
// caps). At that worst size the count cap alone leaves room for about
// 19 MB, and the API server refuses a request above 1.5 MiB
// (--max-request-bytes): the write fails with "Request entity too large" -
// an error, not a conflict - so the status of the test is retried with
// backoff forever and never moves again (issue #80; metric-heavy plugins
// reopened it as issue #114, which is what MaxStatusNodesBytes is for).
const MaxStatusNodes = 1000

// MaxStatusNodesBytes is the byte budget of status.nodes[] as JSON: the sum
// of the marshaled entries may not exceed it. The API server refuses an
// object above 1.5 MiB, and the spec and the metadata take the rest. The
// budget applies below MaxStatusNodes as well, because about 80 worst-case
// entries are already past 1.5 MiB.
const MaxStatusNodesBytes = 1 << 20

// TrimNodeStates caps a derived node-state slice at MaxStatusNodes entries
// and at MaxStatusNodesBytes of JSON, whichever is reached first. The
// failing nodes are kept first and the rest follow by name, so a node is
// left out only when the test targets more nodes than fit or its report is
// too large: failing nodes beyond the limits are omitted too, by name,
// because the caps are absolute. Within each group the order is by name, so
// two reconciles over the same history produce the same bytes and the
// status write stays idempotent. A slice that fits both caps comes back as
// it was derived, in the target order, with omitted zero. The first entry
// is kept even when it alone busts the byte budget: the status must say
// something about the test.
func TrimNodeStates(states []v1alpha1.NodeState) (kept []v1alpha1.NodeState, omitted int) {
	if len(states) <= MaxStatusNodes && sizeOfStates(states) <= MaxStatusNodesBytes {
		return states, 0
	}
	failing := make([]v1alpha1.NodeState, 0, len(states))
	passing := make([]v1alpha1.NodeState, 0, len(states))
	for _, state := range states {
		if state.Failing {
			failing = append(failing, state)
		} else {
			passing = append(passing, state)
		}
	}
	byName := func(a, b v1alpha1.NodeState) int { return cmp.Compare(a.Name, b.Name) }
	// Stable: the names are unique (listMapKey=name), so the result does not
	// depend on the input order.
	slices.SortStableFunc(failing, byName)
	slices.SortStableFunc(passing, byName)
	kept = make([]v1alpha1.NodeState, 0, min(len(states), MaxStatusNodes))
	budget := MaxStatusNodesBytes
	for _, group := range [][]v1alpha1.NodeState{failing, passing} {
		for _, state := range group {
			if len(kept) == MaxStatusNodes {
				return kept, len(states) - len(kept)
			}
			size := sizeOfState(&state)
			if len(kept) == 0 {
				// The first entry is always kept, even when it alone busts the
				// budget: the budget goes negative and nothing else fits.
				kept = append(kept, state)
				budget -= size
				continue
			}
			if size > budget {
				continue
			}
			budget -= size
			kept = append(kept, state)
		}
	}
	return kept, len(states) - len(kept)
}

// sizeOfStates is the size of a whole slice as it is stored.
func sizeOfStates(states []v1alpha1.NodeState) int {
	total := 0
	for i := range states {
		total += sizeOfState(&states[i])
	}
	return total
}

// sizeOfState is the size of an entry as it is stored: the length of its
// JSON. A marshal error counts as zero: the type cannot fail to marshal.
func sizeOfState(state *v1alpha1.NodeState) int {
	wire, err := json.Marshal(state)
	if err != nil {
		return 0
	}
	return len(wire)
}

// MaxStatusNodesBytes is the byte budget of a status list: a status that
// carries more than about 1.5 MiB is refused by the API server with "Request
// entity too large" - an error, not a conflict - and the status of the object
// is retried with backoff forever and never moves again (issue #80 for
// status.nodes[], issue #115 for status.checks[]). The budget stays well
// under that limit. It is the budget issue #114 puts status.nodes[] under as
// well; TrimCheckStates introduces it here because the checks need it first.
const MaxStatusNodesBytes = 1 << 20

// MaxStatusChecks caps how many checks the status of a NodeHealth carries in
// status.checks[]. An ordinary entry is a few hundred bytes of JSON (a short
// summary, a handful of metrics), but an entry can carry 128 metrics of
// 128-byte names each, about 19 KiB of JSON, so count alone is not enough:
// TrimCheckStates keeps the list under MaxStatusNodesBytes as well. At 1000
// entries the status of a node stays writable, and the summary fields, the
// action plan and the metrics registry are computed from the full set
// (issue #115).
const MaxStatusChecks = 1000

// TrimCheckStates caps a derived check-state slice at MaxStatusChecks entries
// and at MaxStatusNodesBytes of marshaled JSON. The failing checks are kept
// first and the rest follows by namespace and name, so the order of the
// listed checks does not depend on the order the cache answered the list in,
// and a check is left out only when more checks target the node than fit:
// failing checks beyond the limit are omitted too, by namespace and name,
// because the cap is absolute. The first entry is always kept, so a single
// oversized entry is listed alone rather than lost. It returns the kept
// entries and how many were omitted.
func TrimCheckStates(checks []v1alpha1.NodeCheckState) (kept []v1alpha1.NodeCheckState, omitted int) {
	if len(checks) == 0 {
		return checks, 0
	}
	ordered := checks
	if len(checks) > 1 {
		failing := make([]v1alpha1.NodeCheckState, 0, len(checks))
		passing := make([]v1alpha1.NodeCheckState, 0, len(checks))
		for _, check := range checks {
			if check.Failing {
				failing = append(failing, check)
			} else {
				passing = append(passing, check)
			}
		}
		byKey := func(a, b v1alpha1.NodeCheckState) int {
			return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
		}
		// Stable: the namespace and name pair is unique (one entry per
		// NodeTest), so the result does not depend on the input order.
		slices.SortStableFunc(failing, byKey)
		slices.SortStableFunc(passing, byKey)
		ordered = append(failing, passing...)
	}
	kept = make([]v1alpha1.NodeCheckState, 0, min(len(ordered), MaxStatusChecks))
	size := 0
	for _, check := range ordered {
		if len(kept) == MaxStatusChecks {
			break
		}
		entry, err := json.Marshal(check)
		if err != nil {
			// A NodeCheckState carries only strings, times and float64
			// numbers, so Marshal cannot fail on it; an entry that did
			// anyway is omitted rather than freezing the status.
			continue
		}
		if len(kept) > 0 && size+len(entry) > MaxStatusNodesBytes {
			break
		}
		size += len(entry)
		kept = append(kept, check)
	}
	return kept, len(ordered) - len(kept)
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
