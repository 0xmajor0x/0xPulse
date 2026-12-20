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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// CheckRunPhase is the lifecycle phase of a CheckRun.
// +kubebuilder:validation:Enum=Pending;Running;Succeeded;Failed;Error;TimedOut
type CheckRunPhase string

// List of CheckRun phases. Pending and Running are active, the rest final.
const (
	// CheckRunPending waits in the queue for free capacity.
	CheckRunPending CheckRunPhase = "Pending"
	// CheckRunRunning has its plugin Pod created or finished but not yet evaluated.
	CheckRunRunning CheckRunPhase = "Running"
	// CheckRunSucceeded means the plugin reported Pass and all expectations held.
	CheckRunSucceeded CheckRunPhase = "Succeeded"
	// CheckRunFailed means the plugin reported Fail or an expectation was violated.
	CheckRunFailed CheckRunPhase = "Failed"
	// CheckRunError means the plugin could not be executed or produced no usable result.
	CheckRunError CheckRunPhase = "Error"
	// CheckRunTimedOut means the plugin did not finish within timeoutSeconds.
	CheckRunTimedOut CheckRunPhase = "TimedOut"
)

// Final reports whether runs in this phase no longer change.
func (p CheckRunPhase) Final() bool {
	switch p {
	case CheckRunSucceeded, CheckRunFailed, CheckRunError, CheckRunTimedOut:
		return true
	}
	return false
}

// Verdict maps the phase to the verdict the NodeTest derives from it.
func (p CheckRunPhase) Verdict() Verdict {
	switch p {
	case CheckRunSucceeded:
		return VerdictPass
	case CheckRunFailed:
		return VerdictFail
	case CheckRunError, CheckRunTimedOut:
		return VerdictError
	}
	return ""
}

// CheckRunSpec defines the desired state of CheckRun.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
type CheckRunSpec struct {
	// Test is the name of the NodeTest, in the same namespace, whose plugin
	// and settings are used.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Test string `json:"test"`

	// Node is the name of the node to run on. It does not have to be a target
	// of the NodeTest, which makes a manually created CheckRun a way to probe
	// any node on demand. With the manager flag --manual-runs-targets-only a
	// manual run on a node that is not a target ends as Error/NodeNotTargeted.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Node string `json:"node"`

	// Trigger tells how the run was created.
	// +kubebuilder:default=Manual
	// +optional
	Trigger Trigger `json:"trigger,omitempty"`

	// ScheduledTime is the cron slot the run belongs to. Empty for manual runs.
	// +optional
	ScheduledTime *metav1.Time `json:"scheduledTime,omitempty"`
}

// CheckRunStatus defines the observed state of CheckRun.
type CheckRunStatus struct {
	// Phase of the run. Empty until the engine picks the run up, which counts
	// as Pending.
	// +optional
	Phase CheckRunPhase `json:"phase,omitempty"`

	// Plugin is the name of the plugin that was resolved for the run.
	// +optional
	Plugin string `json:"plugin,omitempty"`

	// Image is the plugin image the run used.
	// +optional
	Image string `json:"image,omitempty"`

	// Priority the run was queued with, copied from the NodeTest.
	// +optional
	Priority *int32 `json:"priority,omitempty"`

	// StartedTime is when the run left the queue.
	// +optional
	StartedTime *metav1.Time `json:"startedTime,omitempty"`

	// FinishedTime is when the run reached its final phase.
	// +optional
	FinishedTime *metav1.Time `json:"finishedTime,omitempty"`

	// QueueDuration is how long the run waited before it was dispatched.
	// +optional
	QueueDuration *metav1.Duration `json:"queueDuration,omitempty"`

	// Duration is how long the run took from dispatch to its final phase.
	// +optional
	Duration *metav1.Duration `json:"duration,omitempty"`

	// Attempts is how many plugin Pods were created for the run. It grows
	// when the engine restarts and has to recreate a Pod.
	// +optional
	Attempts int32 `json:"attempts,omitempty"`

	// ExitCode of the plugin container.
	// +optional
	ExitCode *int32 `json:"exitCode,omitempty"`

	// Reason qualifies a non successful phase, e.g. PluginExited,
	// InvalidOutput, ImagePullBackOff or the violated expectation.
	// +optional
	Reason string `json:"reason,omitempty"`

	// Message explains the reason.
	// +optional
	Message string `json:"message,omitempty"`

	// Result the plugin printed.
	// +optional
	Result *PluginResult `json:"result,omitempty"`

	// Expectations evaluated against the result.
	// +optional
	Expectations []ExpectationStatus `json:"expectations,omitempty"`

	// Log is the tail of the plugin Pod output. Only kept for runs that did
	// not succeed.
	// +optional
	Log string `json:"log,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=nhrun,categories=nodehealth
// +kubebuilder:printcolumn:name="Test",type="string",JSONPath=".spec.test"
// +kubebuilder:printcolumn:name="Node",type="string",JSONPath=".spec.node"
// +kubebuilder:printcolumn:name="Priority",type="integer",JSONPath=".status.priority",priority=1
// +kubebuilder:printcolumn:name="Phase",type="string",JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Reason",type="string",JSONPath=".status.reason",priority=1
// +kubebuilder:printcolumn:name="Wait",type="string",JSONPath=".status.queueDuration",priority=1
// +kubebuilder:printcolumn:name="Duration",type="string",JSONPath=".status.duration",priority=1
// +kubebuilder:printcolumn:name="Summary",type="string",JSONPath=".status.result.summary"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// CheckRun is the Schema for the checkruns API. It is one execution of a
// NodeTest plugin on one node and the unit the engine queues: a Pending
// CheckRun waits for capacity, a Running one has a plugin Pod on the node.
type CheckRun struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of CheckRun
	// +required
	Spec CheckRunSpec `json:"spec"`

	// status defines the observed state of CheckRun
	// +optional
	Status CheckRunStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// CheckRunList contains a list of CheckRun.
type CheckRunList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []CheckRun `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &CheckRun{}, &CheckRunList{})
		return nil
	})
}
