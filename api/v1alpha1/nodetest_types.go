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

// Defaults of the optional NodeTest spec fields. They are repeated in the
// kubebuilder:default markers below; keep both places in sync.
const (
	DefaultTimeoutSeconds   = 60
	DefaultHistoryLimit     = 10
	DefaultFailureThreshold = 1
	DefaultSuccessThreshold = 1
)

// NodeTestSpec defines the desired state of NodeTest.
// +kubebuilder:validation:XValidation:rule="!has(self.excludeNodes) || self.excludeNodes.all(n, n.size() > 0)",message="excludeNodes entries must not be empty"
type NodeTestSpec struct {
	// Plugin is the name of the Plugin, in the same namespace, that implements
	// the check.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Plugin string `json:"plugin"`

	// Params are passed to the plugin as-is; their shape is defined by the
	// plugin.
	// +kubebuilder:validation:Type=object
	// +kubebuilder:pruning:PreserveUnknownFields
	// +optional
	Params *runtime.RawExtension `json:"params,omitempty"`

	// NodeSelector selects the nodes the test runs on by label.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// ExcludeNodes lists node names the test must not run on, even when the
	// selector matches.
	// +kubebuilder:validation:MaxItems=128
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=253
	// +optional
	ExcludeNodes []string `json:"excludeNodes,omitempty"`

	// IncludeControlPlane runs the test on nodes that carry the
	// node-role.kubernetes.io/control-plane taint. Defaults to true.
	// +optional
	IncludeControlPlane *bool `json:"includeControlPlane,omitempty"`

	// Schedule is a 5 field cron expression ("*/5 * * * *"), a descriptor
	// ("@hourly") or "@every 1m". A time zone may be given as a "CRON_TZ="
	// prefix.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Schedule string `json:"schedule"`

	// DeferFirstRun waits for the first cron slot instead of running right
	// after the NodeTest is created.
	// +optional
	DeferFirstRun bool `json:"deferFirstRun,omitempty"`

	// Suspend stops scheduling new runs. Active runs are left alone.
	// +optional
	Suspend bool `json:"suspend,omitempty"`

	// StartingDeadlineSeconds limits how long after a cron slot a missed run
	// may still start. Zero (the default) disables the limit: when the engine
	// was down or the test suspended, the most recent missed slot is run once.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=0
	// +optional
	StartingDeadlineSeconds *int64 `json:"startingDeadlineSeconds,omitempty"`

	// ConcurrencyPolicy applies when a run of this test on the same node is
	// still pending or running.
	// +kubebuilder:default=Forbid
	// +optional
	ConcurrencyPolicy ConcurrencyPolicy `json:"concurrencyPolicy,omitempty"`

	// MaxConcurrentRuns limits the runs of this test that may be Running at
	// the same time. Zero (the default) means no limit.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10000
	// +optional
	MaxConcurrentRuns *int32 `json:"maxConcurrentRuns,omitempty"`

	// Priority orders the runs of this test against other runs in the queue;
	// higher values are dispatched first. Defaults to 0.
	// +kubebuilder:validation:Minimum=-100
	// +kubebuilder:validation:Maximum=100
	// +optional
	Priority *int32 `json:"priority,omitempty"`

	// TimeoutSeconds bounds one run. Its Pod is killed timeoutSeconds after it
	// started, and a run that is still not finished timeoutSeconds plus a
	// grace period of 15 seconds after it was dispatched is recorded as
	// TimedOut.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=3600
	// +kubebuilder:default=60
	// +optional
	TimeoutSeconds *int32 `json:"timeoutSeconds,omitempty"`

	// Expect compares metrics of the plugin result with fixed values. All of
	// them must hold for a run to be a Pass.
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Expect []Expectation `json:"expect,omitempty"`

	// FailureThreshold is how many consecutive failed runs it takes before a
	// node counts as failing.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +kubebuilder:default=1
	// +optional
	FailureThreshold *int32 `json:"failureThreshold,omitempty"`

	// SuccessThreshold is how many consecutive passed runs it takes before a
	// failing node counts as recovered.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +kubebuilder:default=1
	// +optional
	SuccessThreshold *int32 `json:"successThreshold,omitempty"`

	// Actions are taken on a node when it starts or stops failing this test.
	// +optional
	Actions Actions `json:"actions,omitempty"`

	// HistoryLimit is how many finished CheckRuns are kept per node.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1000
	// +kubebuilder:default=10
	// +optional
	HistoryLimit *int32 `json:"historyLimit,omitempty"`
}

// NodeTestSummary counts the target nodes by their state.
type NodeTestSummary struct {
	// Total number of target nodes.
	Total int32 `json:"total,omitempty"`
	// Pass counts nodes whose latest verdict is Pass, including the ones that
	// are still failing while they recover.
	Pass int32 `json:"pass,omitempty"`
	// Fail counts nodes whose latest verdict is Fail.
	Fail int32 `json:"fail,omitempty"`
	// Error counts nodes whose latest verdict is Error.
	Error int32 `json:"error,omitempty"`
	// Unknown counts nodes without a finished run.
	Unknown int32 `json:"unknown,omitempty"`
	// Failing counts nodes that reached failureThreshold.
	Failing int32 `json:"failing,omitempty"`
}

// NodeState is the state of a NodeTest on one node. It is derived from the
// retained history of finished CheckRuns and is therefore consistent after
// engine restarts.
type NodeState struct {
	// Name of the node.
	Name string `json:"name"`

	// Verdict of the latest finished run. Empty when no run finished yet.
	// +optional
	Verdict Verdict `json:"verdict,omitempty"`

	// Failing is true once failureThreshold consecutive runs failed. It stays
	// true until successThreshold consecutive runs pass.
	// +optional
	Failing bool `json:"failing,omitempty"`

	// ConsecutiveFailures counts the failed runs at the end of the history.
	// Capped by historyLimit.
	// +optional
	ConsecutiveFailures int32 `json:"consecutiveFailures,omitempty"`

	// ConsecutiveSuccesses counts the passed runs at the end of the history.
	// Capped by historyLimit.
	// +optional
	ConsecutiveSuccesses int32 `json:"consecutiveSuccesses,omitempty"`

	// Since is when the first run of the current verdict streak finished.
	// +optional
	Since *metav1.Time `json:"since,omitempty"`

	// LastRunTime is when the latest finished run finished.
	// +optional
	LastRunTime *metav1.Time `json:"lastRunTime,omitempty"`

	// LastRun is the name of the latest finished CheckRun.
	// +optional
	LastRun string `json:"lastRun,omitempty"`

	// Reason of the latest run when its verdict is not Pass, e.g. the
	// expectation that was violated.
	// +optional
	Reason string `json:"reason,omitempty"`

	// Summary reported by the plugin in the latest run.
	// +optional
	Summary string `json:"summary,omitempty"`

	// Metrics reported by the plugin in the latest run.
	// +optional
	Metrics map[string]float64 `json:"metrics,omitempty"`
}

// NodeTestStatus defines the observed state of NodeTest.
type NodeTestStatus struct {
	// ObservedGeneration is the most recent metadata.generation the controller
	// has processed.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// ObservedPluginResourceVersion is the resourceVersion of the Plugin the
	// controller read last. The dispatcher reads Plugins from the same cache,
	// so once this equals the resourceVersion of the Plugin, every CheckRun
	// created from then on runs the Plugin as of that version or a later one.
	// Empty until a Plugin was seen. A missing Plugin leaves the last value
	// in place.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	// +optional
	ObservedPluginResourceVersion string `json:"observedPluginResourceVersion,omitempty"`

	// Active is the number of Pending and Running CheckRuns of this test.
	Active int32 `json:"active,omitempty"`

	// LastScheduleTime is the cron slot that was scheduled last.
	// +optional
	LastScheduleTime *metav1.Time `json:"lastScheduleTime,omitempty"`

	// NextScheduleTime is when the next cron slot is due. Empty while the test
	// is suspended or the schedule is invalid.
	// +optional
	NextScheduleTime *metav1.Time `json:"nextScheduleTime,omitempty"`

	// LastTrigger is the value of the nodehealth.io/trigger annotation that
	// was handled last.
	// +optional
	LastTrigger string `json:"lastTrigger,omitempty"`

	// Summary counts the target nodes by their state.
	// +optional
	Summary NodeTestSummary `json:"summary,omitempty"`

	// nodes holds the state of every target node.
	// +listType=map
	// +listMapKey=name
	// +patchStrategy=merge
	// +patchMergeKey=name
	// +optional
	Nodes []NodeState `json:"nodes,omitempty"`

	// NodesListed is how many entries nodes holds. It is lower than
	// summary.total when the test targets more nodes than the status can
	// carry.
	// +optional
	NodesListed int32 `json:"nodesListed,omitempty"`

	// NodesOmitted is how many target nodes have no entry in nodes. The
	// failing nodes are kept first, then the rest by name, so a node is left
	// out only when the test targets more nodes than fit. The state of an
	// omitted node is not recorded here: its runs are the CheckRuns labelled
	// nodehealth.io/node=<name>, and the NodeHealth of the node reports the
	// tests that list it.
	// +optional
	NodesOmitted int32 `json:"nodesOmitted,omitempty"`

	// conditions represent the current state of the NodeTest resource. The
	// Ready condition is False while the schedule is invalid, the plugin is
	// missing or no node matches.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=nhtest,categories=nodehealth
// +kubebuilder:printcolumn:name="Schedule",type="string",JSONPath=".spec.schedule"
// +kubebuilder:printcolumn:name="Plugin",type="string",JSONPath=".spec.plugin"
// +kubebuilder:printcolumn:name="Nodes",type="integer",JSONPath=".status.summary.total"
// +kubebuilder:printcolumn:name="Pass",type="integer",JSONPath=".status.summary.pass"
// +kubebuilder:printcolumn:name="Fail",type="integer",JSONPath=".status.summary.fail"
// +kubebuilder:printcolumn:name="Error",type="integer",JSONPath=".status.summary.error"
// +kubebuilder:printcolumn:name="Active",type="integer",JSONPath=".status.active"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// NodeTest is the Schema for the nodetests API. It binds a Plugin to a set of
// nodes and a schedule; every slot produces one CheckRun per target node.
type NodeTest struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of NodeTest
	// +required
	Spec NodeTestSpec `json:"spec"`

	// status defines the observed state of NodeTest
	// +optional
	Status NodeTestStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// NodeTestList contains a list of NodeTest.
type NodeTestList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []NodeTest `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &NodeTest{}, &NodeTestList{})
		return nil
	})
}
