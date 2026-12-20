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

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// checkRunPhaseChanged lets the phase transitions through and drops the
// status writes that leave the phase alone.
func TestCheckRunPhaseChanged(t *testing.T) {
	pred := checkRunPhaseChanged()
	runAt := func(phase v1alpha1.CheckRunPhase, mutate func(*v1alpha1.CheckRun)) *v1alpha1.CheckRun {
		run := &v1alpha1.CheckRun{}
		if phase != "" {
			run.Status.Phase = phase
		}
		if mutate != nil {
			mutate(run)
		}
		return run
	}
	for _, tc := range []struct {
		name string
		old  *v1alpha1.CheckRun
		next *v1alpha1.CheckRun
		want bool
	}{
		{"a run left Pending", runAt(v1alpha1.CheckRunPending, nil), runAt(v1alpha1.CheckRunRunning, nil), true},
		{"a run reached a final phase", runAt(v1alpha1.CheckRunRunning, nil), runAt(v1alpha1.CheckRunSucceeded, nil), true},
		{"a run without a status became Pending", runAt("", nil), runAt(v1alpha1.CheckRunPending, nil), true},
		{"a final run only changed its message", runAt(v1alpha1.CheckRunFailed, func(run *v1alpha1.CheckRun) {
			run.Status.Message = "before"
		}), runAt(v1alpha1.CheckRunFailed, func(run *v1alpha1.CheckRun) {
			run.Status.Message = "after"
		}), false},
		{"a running run recreated its Pod", runAt(v1alpha1.CheckRunRunning, func(run *v1alpha1.CheckRun) {
			run.Status.Attempts = 1
		}), runAt(v1alpha1.CheckRunRunning, func(run *v1alpha1.CheckRun) {
			run.Status.Attempts = 2
		}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			update := event.TypedUpdateEvent[client.Object]{ObjectOld: tc.old, ObjectNew: tc.next}
			if got := pred.Update(update); got != tc.want {
				t.Errorf("Update() = %t, want %t", got, tc.want)
			}
		})
	}

	// Updates of anything that is not a pair of CheckRuns pass.
	other := &corev1.ConfigMap{}
	for _, pair := range [][2]client.Object{
		{other, other},
		{other, runAt(v1alpha1.CheckRunPending, nil)},
		{runAt(v1alpha1.CheckRunPending, nil), other},
	} {
		update := event.TypedUpdateEvent[client.Object]{ObjectOld: pair[0], ObjectNew: pair[1]}
		if !pred.Update(update) {
			t.Errorf("Update() = false for %T -> %T, want true", pair[0], pair[1])
		}
	}

	// Only updates are filtered: creations, deletions and the rest pass.
	if !pred.Create(event.TypedCreateEvent[client.Object]{Object: runAt(v1alpha1.CheckRunPending, nil)}) ||
		!pred.Delete(event.TypedDeleteEvent[client.Object]{Object: runAt(v1alpha1.CheckRunSucceeded, nil)}) ||
		!pred.Generic(event.TypedGenericEvent[client.Object]{Object: runAt(v1alpha1.CheckRunPending, nil)}) {
		t.Error("create, delete and generic events must not be filtered")
	}
}
