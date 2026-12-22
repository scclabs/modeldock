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

// ReservedVersionCurrent names the symlink to the default version and
// cannot be used as a version.
const ReservedVersionCurrent = "current"

// ClusterModelSpec describes a public model and its immutable versions.
// The directory of a version is always <metadata.name>/<version> under the
// pool root.
// +kubebuilder:validation:XValidation:rule="!has(self.defaultVersion) || size(self.defaultVersion) == 0 || self.versions.exists(v, v.version == self.defaultVersion && (has(v.state) ? v.state : 'Preparing') != 'Preparing')",message="defaultVersion must reference a version that is not Preparing"
// +kubebuilder:validation:XValidation:rule="(has(self.artifactType) ? self.artifactType : 'FullWeight') == 'FullWeight' ? !has(self.baseModelRef) : has(self.baseModelRef)",message="baseModelRef must be set if and only if artifactType is LoRAAdapter or DraftModel"
// +kubebuilder:validation:XValidation:rule="has(oldSelf.baseModelRef) == has(self.baseModelRef) && (!has(self.baseModelRef) || self.baseModelRef == oldSelf.baseModelRef)",message="baseModelRef is immutable"
type ClusterModelSpec struct {
	// displayName shown in consoles.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +required
	DisplayName string `json:"displayName"`

	// description of the source, license and intended use.
	// +kubebuilder:validation:MaxLength=4096
	// +optional
	Description string `json:"description,omitempty"`

	// category of the model.
	// +kubebuilder:default=LLM
	// +optional
	Category ModelCategory `json:"category,omitempty"`

	// tags for search.
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=63
	// +listType=set
	// +optional
	Tags []string `json:"tags,omitempty"`

	// poolRef names the ClusterModelPool holding the weights. Immutable.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=48
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="poolRef is immutable"
	// +required
	PoolRef string `json:"poolRef"`

	// artifactType distinguishes full weights from LoRA adapters and draft
	// models. Immutable.
	// +kubebuilder:default=FullWeight
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="artifactType is immutable"
	// +optional
	ArtifactType ArtifactType `json:"artifactType,omitempty"`

	// baseModelRef pins the FullWeight ClusterModel version a LoRAAdapter or
	// DraftModel was built for. Required for those types, forbidden for
	// FullWeight, and immutable.
	// +optional
	BaseModelRef *ModelReference `json:"baseModelRef,omitempty"`

	// defaultVersion is used when a mount request omits the version.
	// modeldock-publish --set-default keeps the current symlink in sync.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	DefaultVersion string `json:"defaultVersion,omitempty"`

	// versions of the model, keyed by version.
	// +listType=map
	// +listMapKey=version
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	// +required
	Versions []ModelVersion `json:"versions"`

	// accessPolicy optionally restricts which namespaces or pods may mount this model.
	// +optional
	AccessPolicy *ModelAccessPolicy `json:"accessPolicy,omitempty"`
}

// ModelVersionState is the lifecycle state of a version.
// +kubebuilder:validation:Enum=Preparing;Ready;Deprecated
type ModelVersionState string

const (
	// VersionStatePreparing is registered but not published; mounts are refused.
	VersionStatePreparing ModelVersionState = "Preparing"
	// VersionStateReady is published, passed the safety checks and is mountable.
	VersionStateReady ModelVersionState = "Ready"
	// VersionStateDeprecated is still mountable with a warning.
	VersionStateDeprecated ModelVersionState = "Deprecated"
)

// ModelVersion is one immutable directory of a model.
type ModelVersion struct {
	// version, e.g. v1 or r32-v1. "current" is reserved.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="self != 'current'",message="'current' is reserved"
	// +required
	Version string `json:"version"`

	// state of the version. Set to Ready by modeldock-publish after the
	// directory is published.
	// +kubebuilder:default=Preparing
	// +optional
	State ModelVersionState `json:"state,omitempty"`

	// digest is a deterministic sha256 over the version directory, written
	// by modeldock-publish.
	// +kubebuilder:validation:Pattern=`^sha256:[a-f0-9]{64}$`
	// +optional
	Digest string `json:"digest,omitempty"`

	// size for display, e.g. 61.4GiB.
	// +kubebuilder:validation:MaxLength=32
	// +optional
	Size string `json:"size,omitempty"`

	// fileCount for display.
	// +kubebuilder:validation:Minimum=0
	// +optional
	FileCount int64 `json:"fileCount,omitempty"`

	// shardCount is the number of weight files.
	// +kubebuilder:validation:Minimum=0
	// +optional
	ShardCount int32 `json:"shardCount,omitempty"`

	// unsafeSerialization is true when the version contains pickle-based
	// weights (.bin, .pt, .pth, .ckpt, .pkl).
	// +optional
	UnsafeSerialization bool `json:"unsafeSerialization,omitempty"`

	// servingProfile is the inference runtime contract, detected by
	// modeldock-publish and adjustable by hand.
	// +optional
	ServingProfile *ServingProfile `json:"servingProfile,omitempty"`

	// loraSpec is parsed from adapter_config.json for LoRAAdapter models.
	// +optional
	LoRASpec *LoRASpec `json:"loraSpec,omitempty"`

	// lineage records the source, parent model and evaluations.
	// +optional
	Lineage *LineageSpec `json:"lineage,omitempty"`
}

// Mountable reports whether pods may mount the version.
func (v ModelVersion) Mountable() bool {
	return v.State == VersionStateReady || v.State == VersionStateDeprecated
}

// Condition types reported on ClusterModel.
const (
	ModelConditionPoolResolved      = "PoolResolved"
	ModelConditionBaseModelResolved = "BaseModelResolved"
	ModelConditionReady             = "Ready"
)

// ClusterModelStatus is the observed state of ClusterModel.
type ClusterModelStatus struct {
	// observedGeneration is the generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// readyVersions counts Ready and Deprecated versions.
	// +optional
	ReadyVersions int32 `json:"readyVersions"`

	// versionUsage reports active pod mounts per version.
	// +listType=map
	// +listMapKey=version
	// +optional
	VersionUsage []VersionUsage `json:"versionUsage,omitempty"`

	// conditions: PoolResolved, BaseModelResolved, Ready.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=cmodel
// +kubebuilder:printcolumn:name="Pool",type=string,JSONPath=`.spec.poolRef`
// +kubebuilder:printcolumn:name="Type",type=string,JSONPath=`.spec.artifactType`
// +kubebuilder:printcolumn:name="Default-Version",type=string,JSONPath=`.spec.defaultVersion`
// +kubebuilder:printcolumn:name="Ready-Versions",type=integer,JSONPath=`.status.readyVersions`
// +kubebuilder:printcolumn:name="Category",type=string,JSONPath=`.spec.category`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="model name must be a DNS label"

// ClusterModel registers a public model stored in a ClusterModelPool.
type ClusterModel struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec ClusterModelSpec `json:"spec"`

	// +optional
	Status ClusterModelStatus `json:"status,omitzero"`
}

// EffectiveArtifactType returns the artifact type, defaulting to FullWeight.
func (m *ClusterModel) EffectiveArtifactType() ArtifactType {
	if m.Spec.ArtifactType == "" {
		return ArtifactTypeFullWeight
	}
	return m.Spec.ArtifactType
}

// FindVersion returns the named version.
func (m *ClusterModel) FindVersion(version string) (ModelVersion, bool) {
	for i := range m.Spec.Versions {
		if m.Spec.Versions[i].Version == version {
			return m.Spec.Versions[i], true
		}
	}
	return ModelVersion{}, false
}

// SubPath returns the directory of a version relative to the pool root.
func (m *ClusterModel) SubPath(version string) string {
	return m.Name + "/" + version
}

// +kubebuilder:object:root=true

// ClusterModelList contains a list of ClusterModel.
type ClusterModelList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ClusterModel `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ClusterModel{}, &ClusterModelList{})
		return nil
	})
}
