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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// PluginPod describes the container that implements a plugin.
type PluginPod struct {
	// Image is the OCI image of the plugin. Its entrypoint (or command) must
	// follow the plugin contract: read NHE_INPUT, print one JSON Result on
	// stdout, exit 0.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image"`

	// Command overrides the image entrypoint.
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Command []string `json:"command,omitempty"`

	// Args overrides the arguments of the image.
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Args []string `json:"args,omitempty"`

	// Env sets extra environment variables for the plugin container, on top of
	// the NHE_* variables the engine injects.
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`

	// Resources of the plugin container. When empty the engine applies
	// requests of 10m CPU and 16Mi memory and limits of 1 CPU and 256Mi memory.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// SecurityContext of the plugin container. When empty the engine drops all
	// capabilities, forbids privilege escalation and uses the runtime seccomp
	// profile.
	// +optional
	SecurityContext *corev1.SecurityContext `json:"securityContext,omitempty"`

	// ServiceAccountName the plugin Pod runs as. Defaults to the default
	// ServiceAccount of the namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`

	// AutomountServiceAccountToken mounts an API token for ServiceAccountName
	// into the Pod. Defaults to true when ServiceAccountName is set and to
	// false otherwise.
	// +optional
	AutomountServiceAccountToken *bool `json:"automountServiceAccountToken,omitempty"`

	// Tolerations of the plugin Pod. When empty the Pod tolerates every taint,
	// so that checks also reach tainted nodes.
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// HostNetwork runs the plugin Pod in the network namespace of the node.
	// +optional
	HostNetwork bool `json:"hostNetwork,omitempty"`

	// PriorityClass of the plugin Pod.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	PriorityClassName string `json:"priorityClassName,omitempty"`

	// Volumes made available to the plugin Pod, e.g. hostPath volumes for
	// checks that need to look at the node itself.
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Volumes []corev1.Volume `json:"volumes,omitempty"`

	// VolumeMounts mounted into the plugin container.
	// +kubebuilder:validation:MaxItems=32
	// +optional
	VolumeMounts []corev1.VolumeMount `json:"volumeMounts,omitempty"`

	// ImagePullSecrets used to pull the image.
	// +kubebuilder:validation:MaxItems=16
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
}

// PluginOutput documents one value a plugin reports in its Result.
type PluginOutput struct {
	// Name is the key under result.metrics, or the name of a detail.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	Name string `json:"name"`

	// Kind tells whether the output is a metric or a detail.
	// +kubebuilder:validation:Enum=metric;detail
	// +kubebuilder:default=metric
	// +optional
	Kind string `json:"kind,omitempty"`

	// Unit of a metric, e.g. "seconds".
	// +kubebuilder:validation:MaxLength=32
	// +optional
	Unit string `json:"unit,omitempty"`

	// Description of the output.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Description string `json:"description,omitempty"`
}

// PluginSpec defines the desired state of Plugin.
type PluginSpec struct {
	// DisplayName is a short human readable name of the plugin.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	// +optional
	DisplayName string `json:"displayName,omitempty"`

	// Description explains what the plugin checks.
	// +kubebuilder:validation:MaxLength=4096
	// +optional
	Description string `json:"description,omitempty"`

	// Pod describes the container that implements the plugin. The engine
	// launches it on every node a NodeTest targets.
	// +kubebuilder:validation:Required
	Pod PluginPod `json:"pod"`

	// Outputs document the metrics and details the plugin reports. The engine
	// warns about NodeTest expectations on metrics a plugin does not declare.
	// +kubebuilder:validation:MaxItems=128
	// +optional
	Outputs []PluginOutput `json:"outputs,omitempty"`
}

// PluginStatus defines the observed state of Plugin.
type PluginStatus struct {
	// ObservedGeneration is the most recent metadata.generation the controller
	// has processed.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Image is the image the controller last observed. It changes when the
	// plugin is updated, which is reported as an event.
	// +optional
	Image string `json:"image,omitempty"`

	// Tests is the number of NodeTests in the same namespace using the plugin.
	// +optional
	Tests int32 `json:"tests,omitempty"`

	// conditions represent the current state of the Plugin resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=nhplug,categories=nodehealth
// +kubebuilder:printcolumn:name="Display",type="string",JSONPath=".spec.displayName"
// +kubebuilder:printcolumn:name="Image",type="string",JSONPath=".spec.pod.image"
// +kubebuilder:printcolumn:name="Tests",type="integer",JSONPath=".status.tests"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// Plugin is the Schema for the plugins API. A Plugin tells node-health-engine
// how to run a check; it can be added or changed at any time and takes effect
// on the next CheckRun without restarting the engine.
type Plugin struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of Plugin
	// +required
	Spec PluginSpec `json:"spec"`

	// status defines the observed state of Plugin
	// +optional
	Status PluginStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// PluginList contains a list of Plugin.
type PluginList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Plugin `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &Plugin{}, &PluginList{})
		return nil
	})
}
