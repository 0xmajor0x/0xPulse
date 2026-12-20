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

// Health is the overall health of a node.
// +kubebuilder:validation:Enum=Healthy;Degraded;Unhealthy;Unknown
type Health string

// List of node health values.
const (
	// HealthHealthy means every evaluated test passes.
	HealthHealthy Health = "Healthy"
	// HealthDegraded means at least one test passes and at least one fails or errors.
	HealthDegraded Health = "Degraded"
	// HealthUnhealthy means no test passes and at least one is failing.
	HealthUnhealthy Health = "Unhealthy"
	// HealthUnknown means nothing was evaluated yet, or only errors were seen.
	HealthUnknown Health = "Unknown"
)

// NodeHealthSpec defines the desired state of NodeHealth. NodeHealth objects
// are created and written by the engine, one per node; the spec is reserved.
type NodeHealthSpec struct{}

// NodeKubeletState is what the node reports about itself, read from the Node
// object without running any plugin.
type NodeKubeletState struct {
	// Ready is true when the Ready condition of the node is True.
	Ready bool `json:"ready,omitempty"`
	// Unschedulable mirrors spec.unschedulable of the node.
	Unschedulable bool `json:"unschedulable,omitempty"`
	// Taints is the number of taints on the node.
	Taints int32 `json:"taints,omitempty"`
	// Conditions are the node conditions that report a problem, as
	// "Name=Status": Ready when it is not True, and MemoryPressure,
	// DiskPressure, PIDPressure and NetworkUnavailable when they are not
	// False.
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Conditions []string `json:"conditions,omitempty"`
}

// NodeCheckState is the state of one NodeTest on the node.
type NodeCheckState struct {
	// Namespace of the NodeTest.
	Namespace string `json:"namespace"`
	// Name of the NodeTest.
	Name string `json:"name"`
	// Verdict of the latest finished run of the test on the node.
	// +optional
	Verdict Verdict `json:"verdict,omitempty"`
	// Failing is true while the node fails the test, after its failureThreshold.
	Failing bool `json:"failing,omitempty"`
	// Since is when the current verdict streak of the test on the node began.
	// +optional
	Since *metav1.Time `json:"since,omitempty"`
	// LastRunTime is when the latest finished run of the test on the node finished.
	// +optional
	LastRunTime *metav1.Time `json:"lastRunTime,omitempty"`
	// Summary the plugin reported in the latest run.
	// +optional
	Summary string `json:"summary,omitempty"`
	// Metrics the plugin reported in the latest run.
	// +optional
	Metrics map[string]float64 `json:"metrics,omitempty"`
}

// NodeHealthStatus defines the observed state of NodeHealth.
type NodeHealthStatus struct {
	// Health is the overall health of the node.
	// +optional
	Health Health `json:"health,omitempty"`

	// Reason qualifies the health, e.g. NodeNotReady or FailingTests.
	// +optional
	Reason string `json:"reason,omitempty"`

	// Message is a short human readable explanation.
	// +optional
	Message string `json:"message,omitempty"`

	// Kubelet is what the node reports about itself.
	// +optional
	Kubelet NodeKubeletState `json:"kubelet,omitempty"`

	// Tests is the number of NodeTests that target the node.
	Tests int32 `json:"tests,omitempty"`
	// Passing counts tests whose latest verdict on the node is Pass while the
	// node is not failing them.
	Passing int32 `json:"passing,omitempty"`
	// Failing counts tests the node is failing.
	Failing int32 `json:"failing,omitempty"`
	// Errored counts tests whose latest verdict on the node is Error while the
	// node is not failing them.
	Errored int32 `json:"errored,omitempty"`

	// LastEvaluatedTime is when the latest run this status is based on
	// finished.
	// +optional
	LastEvaluatedTime *metav1.Time `json:"lastEvaluatedTime,omitempty"`

	// checks hold the state of every NodeTest that targets the node, capped
	// by count and by bytes (engine.MaxStatusChecks and
	// engine.MaxStatusNodesBytes): the failing checks come first, then the
	// rest by namespace and name. Tests, passing, failing, errored and
	// lastEvaluatedTime always count or cover the full set, whether or not
	// every check fits in this list.
	// +optional
	Checks []NodeCheckState `json:"checks,omitempty"`

	// ChecksListed is how many entries checks holds. It is lower than Tests
	// when more checks target the node than the status can carry.
	// +optional
	ChecksListed int32 `json:"checksListed,omitempty"`

	// ChecksOmitted is how many NodeTests that target the node have no entry
	// in checks. The failing checks are kept first, then the rest by
	// namespace and name, so a check is left out only when more checks
	// target the node than the count and the byte budget of the status
	// allow. The state of an omitted check is not recorded here: its runs
	// are the CheckRuns of the test on this node.
	// +optional
	ChecksOmitted int32 `json:"checksOmitted,omitempty"`

	// conditions represent the current state of the NodeHealth resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=nhnode,categories=nodehealth
// +kubebuilder:printcolumn:name="Health",type="string",JSONPath=".status.health"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.kubelet.ready"
// +kubebuilder:printcolumn:name="Pass",type="integer",JSONPath=".status.passing"
// +kubebuilder:printcolumn:name="Fail",type="integer",JSONPath=".status.failing"
// +kubebuilder:printcolumn:name="Error",type="integer",JSONPath=".status.errored"
// +kubebuilder:printcolumn:name="Tests",type="integer",JSONPath=".status.tests"
// +kubebuilder:printcolumn:name="Taints",type="integer",JSONPath=".status.kubelet.taints",priority=1
// +kubebuilder:printcolumn:name="Reason",type="string",JSONPath=".status.reason",priority=1
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// NodeHealth is the Schema for the nodehealths API. The engine keeps one
// NodeHealth per node, named after the node, that aggregates every NodeTest
// targeting it. `kubectl get nodehealths` is the short answer to "are my
// nodes okay".
type NodeHealth struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of NodeHealth
	// +required
	Spec NodeHealthSpec `json:"spec"`

	// status defines the observed state of NodeHealth
	// +optional
	Status NodeHealthStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// NodeHealthList contains a list of NodeHealth.
type NodeHealthList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []NodeHealth `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &NodeHealth{}, &NodeHealthList{})
		return nil
	})
}
