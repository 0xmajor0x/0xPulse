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

// Group of labels and annotations shared by the engine's resources.
const (
	// LabelManaged marks every object the engine creates.
	LabelManaged = "nodehealth.io/managed"
	// LabelTest holds the NodeTest name a CheckRun belongs to.
	LabelTest = "nodehealth.io/test"
	// LabelNode holds the node name a CheckRun or plugin Pod belongs to.
	LabelNode = "nodehealth.io/node"
	// LabelPlugin holds the Plugin name a CheckRun or plugin Pod belongs to.
	LabelPlugin = "nodehealth.io/plugin"
	// LabelCheckRun holds the CheckRun name a plugin Pod belongs to.
	LabelCheckRun = "nodehealth.io/check-run"
	// LabelTrigger holds the trigger of a CheckRun.
	LabelTrigger = "nodehealth.io/trigger"

	// AnnotationTrigger fires a run of a NodeTest on all its target nodes when
	// set to a value that differs from status.lastTrigger.
	AnnotationTrigger = "nodehealth.io/trigger"
)

// Verdict classifies the latest finished run of a NodeTest on a node.
// +kubebuilder:validation:Enum=Pass;Fail;Error
type Verdict string

const (
	// VerdictPass means the plugin reported Pass and all expectations held.
	VerdictPass Verdict = "Pass"
	// VerdictFail means the plugin reported Fail or an expectation was violated.
	VerdictFail Verdict = "Fail"
	// VerdictError means the check could not be executed or produced no usable result.
	VerdictError Verdict = "Error"
)

// Comparison is the operator of an Expectation.
// +kubebuilder:validation:Enum=Eq;Ne;Gt;Ge;Lt;Le
type Comparison string

// List of expectation operators.
const (
	CompareEq Comparison = "Eq"
	CompareNe Comparison = "Ne"
	CompareGt Comparison = "Gt"
	CompareGe Comparison = "Ge"
	CompareLt Comparison = "Lt"
	CompareLe Comparison = "Le"
)

// Expectation asserts a condition on a metric the plugin reports. All
// expectations of a NodeTest must hold for a run to be a Pass.
type Expectation struct {
	// Metric is the key of the metric in the plugin result, e.g. "taints".
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:Pattern=`^[a-zA-Z_][a-zA-Z0-9_.-]*$`
	Metric string `json:"metric"`

	// Op is the comparison applied to the metric and value.
	// +kubebuilder:validation:Required
	Op Comparison `json:"op"`

	// Value the metric is compared with.
	// +kubebuilder:validation:Required
	Value *float64 `json:"value"`
}

// ExpectationStatus records how one Expectation evaluated for a run.
type ExpectationStatus struct {
	Metric string     `json:"metric"`
	Op     Comparison `json:"op"`
	Value  float64    `json:"value"`
	// Actual is the value the plugin reported. Nil when the plugin reported no
	// such metric, which is an Error for the run.
	Actual *float64 `json:"actual,omitempty"`
	// Satisfied reports whether the comparison held.
	Satisfied bool `json:"satisfied"`
}

// TaintAction describes the taint the engine puts on a node while a NodeTest
// is failing on it.
type TaintAction struct {
	// Key of the taint. Must be under the nodehealth.io/ prefix, the namespace
	// the engine owns on nodes.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^nodehealth\.io/[a-zA-Z0-9]([-a-zA-Z0-9_.]*[a-zA-Z0-9])?$`
	Key string `json:"key"`

	// Value of the taint. Defaults to "<namespace>.<NodeTest name>", shortened
	// to 63 characters when needed.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?$`
	Value string `json:"value,omitempty"`

	// Effect of the taint.
	// +kubebuilder:validation:Enum=NoSchedule;NoExecute;PreferNoSchedule
	// +kubebuilder:default=NoSchedule
	Effect string `json:"effect,omitempty"`
}

// LabelAction describes the label the engine puts on a node while a NodeTest
// is failing on it.
type LabelAction struct {
	// Key of the label. Must be under the nodehealth.io/ prefix, the namespace
	// the engine owns on nodes.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^nodehealth\.io/[a-zA-Z0-9]([-a-zA-Z0-9_.]*[a-zA-Z0-9])?$`
	Key string `json:"key"`

	// Value of the label. Defaults to "failing".
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?$`
	Value string `json:"value,omitempty"`
}

// Actions are what the engine does on a node when a NodeTest starts or stops
// failing on it.
type Actions struct {
	// Taint is added to the node while the NodeTest is failing on it and
	// removed once the node recovers.
	Taint *TaintAction `json:"taint,omitempty"`

	// Label is set on the node while the NodeTest is failing on it and removed
	// once the node recovers.
	Label *LabelAction `json:"label,omitempty"`

	// DisableEvents stops the Warning event on a new failure and the Normal
	// event on recovery.
	DisableEvents bool `json:"disableEvents,omitempty"`
}

// ConcurrencyPolicy says what the scheduler does with active runs of the same
// NodeTest on the same node.
// +kubebuilder:validation:Enum=Allow;Forbid;Replace
type ConcurrencyPolicy string

// List of concurrency policies.
const (
	// ConcurrencyAllow schedules the run anyway.
	ConcurrencyAllow ConcurrencyPolicy = "Allow"
	// ConcurrencyForbid skips the run while another one is pending or running.
	ConcurrencyForbid ConcurrencyPolicy = "Forbid"
	// ConcurrencyReplace deletes the pending or running run and schedules a new one.
	ConcurrencyReplace ConcurrencyPolicy = "Replace"
)

// Trigger tells how a CheckRun was created.
// +kubebuilder:validation:Enum=Schedule;Trigger;Manual
type Trigger string

// List of CheckRun triggers.
const (
	// TriggerSchedule marks runs created by the cron schedule.
	TriggerSchedule Trigger = "Schedule"
	// TriggerByEvent marks runs created by the nodehealth.io/trigger annotation.
	TriggerByEvent Trigger = "Trigger"
	// TriggerManual marks runs created by hand.
	TriggerManual Trigger = "Manual"
)

// PluginResult is the result a plugin printed, as recorded on a CheckRun.
type PluginResult struct {
	// Status is the verdict the plugin reported.
	// +kubebuilder:validation:Enum=Pass;Fail
	Status string `json:"status"`
	// Summary is the one line explanation the plugin reported.
	Summary string `json:"summary,omitempty"`
	// Metrics are the numeric values the plugin reported.
	// +kubebuilder:validation:MaxProperties=128
	Metrics map[string]float64 `json:"metrics,omitempty"`
	// Details are the findings the plugin reported.
	Details []PluginFinding `json:"details,omitempty"`
}

// PluginFinding is one Detail of a PluginResult.
type PluginFinding struct {
	Name     string `json:"name"`
	Value    string `json:"value,omitempty"`
	Severity string `json:"severity,omitempty"`
	Message  string `json:"message,omitempty"`
}
