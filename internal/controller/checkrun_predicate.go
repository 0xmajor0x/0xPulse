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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// checkRunPhaseChanged lets through the CheckRun events that can change what
// a controller derives from its runs, and drops the rest. Everything a
// derivation takes from a run moves with its phase or with the run itself:
//
//   - the node state of a test (NodeTest and NodeHealth controllers) is
//     replayed from finished runs, whose phase, verdict, summary and metrics
//     are written in the same status update that gave them their final phase;
//     the engine never touches a final run again, so a run that leaves no
//     phase change behind changes nothing here;
//   - the active runs (phase "", Pending, Running) are only counted by
//     controllers that watch every phase change already;
//   - deletions pass, because UpdateFunc is the only function set: a pruned
//     history re-derives the same state and writes nothing.
//
// A status write that leaves the phase alone happens inside the engine (the
// attempts counter of a running run grows when its Pod is recreated) and
// changes none of these. Under load this is the difference between every
// dispatch-related write of a queue of waiting runs reconciling every test
// and NodeHealth, and only the real transitions doing it.
func checkRunPhaseChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.TypedUpdateEvent[client.Object]) bool {
			oldRun, oldOK := e.ObjectOld.(*v1alpha1.CheckRun)
			newRun, newOK := e.ObjectNew.(*v1alpha1.CheckRun)
			if !oldOK || !newOK {
				return true
			}
			return oldRun.Status.Phase != newRun.Status.Phase
		},
	}
}
