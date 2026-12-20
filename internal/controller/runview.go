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
	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// runViewOf converts a finished CheckRun into the RunView the state of a node
// is derived from, and reports whether the run says anything: a run that is
// not final, or that is final without a finishedTime, is not history yet and
// is left out. It is the one conversion the NodeTest controller and the
// NodeHealth controller share; the nil Result of a run that did not come out
// of a plugin is read through the nil check (T11).
func runViewOf(run *v1alpha1.CheckRun) (engine.RunView, bool) {
	if !run.Status.Phase.Final() || run.Status.FinishedTime == nil {
		return engine.RunView{}, false
	}
	var metrics map[string]float64
	if run.Status.Result != nil {
		metrics = run.Status.Result.Metrics
	}
	return engine.RunView{
		Name:       run.Name,
		Verdict:    run.Status.Phase.Verdict(),
		FinishedAt: run.Status.FinishedTime.Time,
		Reason:     run.Status.Reason,
		Summary:    summaryOf(run),
		Metrics:    metrics,
	}, true
}

// summaryOf is the one line description of a finished run.
func summaryOf(run *v1alpha1.CheckRun) string {
	if run.Status.Result != nil && run.Status.Result.Summary != "" {
		return run.Status.Result.Summary
	}
	return run.Status.Message
}
