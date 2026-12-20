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
	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// TriggerOf returns the trigger of a run: spec.trigger, or Manual when the
// field is empty. The API server defaults the field to Manual on write (the
// +kubebuilder:default marker), so an empty value reaches the engine only
// through a writer that applies no defaulting - the fake client of the unit
// tests, or an object written around the API server. Every read of
// spec.trigger in the engine goes through here, so such a run is judged like
// the manual run the API server would have made of it: it lands in the
// metric label, the Pod label and NHE_TRIGGER as Manual, and the checks of
// dispatch treat it as a manual run.
func TriggerOf(run *v1alpha1.CheckRun) v1alpha1.Trigger {
	if run.Spec.Trigger == "" {
		return v1alpha1.TriggerManual
	}
	return run.Spec.Trigger
}
