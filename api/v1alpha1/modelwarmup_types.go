/*
Copyright 2026 Taizeng Wu.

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

// WarmupMode selects how files are pre-read on target nodes.
// +kubebuilder:validation:Enum=PageCache;CustomCommand
type WarmupMode string

const (
	WarmupModePageCache     WarmupMode = "PageCache"
	WarmupModeCustomCommand WarmupMode = "CustomCommand"
)

// WarmupPhase describes the lifecycle phase of a ModelWarmup.
// +kubebuilder:validation:Enum=Pending;Running;Completed;Failed
type WarmupPhase string

const (
	WarmupPhasePending   WarmupPhase = "Pending"
	WarmupPhaseRunning   WarmupPhase = "Running"
	WarmupPhaseCompleted WarmupPhase = "Completed"
	WarmupPhaseFailed    WarmupPhase = "Failed"
)

// ModelWarmupSpec requests pre-reading a ClusterModel version onto matching nodes.
type ModelWarmupSpec struct {
	// modelRef pins the ClusterModel and version to warm up.
	// +required
	ModelRef ModelReference `json:"modelRef"`

	// nodeSelector limits which Ready nodes are warmed up. Empty selects all Ready nodes.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// mode selects PageCache (default, sequential read via modeldock-publish warmup) or CustomCommand.
	// +kubebuilder:default=PageCache
	// +optional
	Mode WarmupMode `json:"mode,omitempty"`

	// command overrides the warmup container command when mode=CustomCommand.
	// +optional
	Command []string `json:"command,omitempty"`

	// image overrides the container image used for warmup Jobs.
	// +optional
	Image string `json:"image,omitempty"`

	// namespace is where warmup Jobs are created (must have the pool's shadow PVC projected).
	// +kubebuilder:validation:MinLength=1
	// +required
	Namespace string `json:"namespace"`

	// ttlSecondsAfterFinished cleans up warmup Jobs after completion.
	// +kubebuilder:validation:Minimum=0
	// +optional
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`
}

// Condition types reported on ModelWarmup.
const (
	WarmupConditionReady = "Ready"
)

// ModelWarmupStatus is the observed state of ModelWarmup.
type ModelWarmupStatus struct {
	// observedGeneration is the generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// phase is Pending, Running, Completed or Failed.
	// +optional
	Phase WarmupPhase `json:"phase,omitempty"`

	// desiredNodes is the number of target nodes matching nodeSelector.
	// +optional
	DesiredNodes int32 `json:"desiredNodes"`

	// warmedNodes is the number of nodes successfully warmed and labelled.
	// +optional
	WarmedNodes int32 `json:"warmedNodes"`

	// nodeLabelKey is the node label applied to warmed nodes (modeldock.scclabs.dev/warmed-<hash>).
	// +optional
	NodeLabelKey string `json:"nodeLabelKey,omitempty"`

	// conditions report Ready and diagnostic details.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=mwarmup
// +kubebuilder:printcolumn:name="Model",type=string,JSONPath=`.spec.modelRef.name`
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.spec.modelRef.version`
// +kubebuilder:printcolumn:name="Warmed",type=integer,JSONPath=`.status.warmedNodes`
// +kubebuilder:printcolumn:name="Desired",type=integer,JSONPath=`.status.desiredNodes`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ModelWarmup pre-reads a ClusterModel version into node page cache or CSI client cache
// and labels warmed nodes so the Pod webhook can inject soft scheduling affinity.
type ModelWarmup struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec ModelWarmupSpec `json:"spec"`

	// +optional
	Status ModelWarmupStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ModelWarmupList contains a list of ModelWarmup.
type ModelWarmupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ModelWarmup `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ModelWarmup{}, &ModelWarmupList{})
		return nil
	})
}
