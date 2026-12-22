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

// ModelSpec describes a namespace-scoped, tenant-managed model and its immutable versions.
// The directory of a version is always <metadata.name>/<version> under the tenant's isolated pool root.
// +kubebuilder:validation:XValidation:rule="!has(self.defaultVersion) || size(self.defaultVersion) == 0 || self.versions.exists(v, v.version == self.defaultVersion && (has(v.state) ? v.state : 'Preparing') != 'Preparing')",message="defaultVersion must reference a version that is not Preparing"
// +kubebuilder:validation:XValidation:rule="(has(self.artifactType) ? self.artifactType : 'FullWeight') == 'FullWeight' ? !has(self.baseModelRef) : has(self.baseModelRef)",message="baseModelRef must be set if and only if artifactType is LoRAAdapter or DraftModel"
// +kubebuilder:validation:XValidation:rule="has(oldSelf.baseModelRef) == has(self.baseModelRef) && (!has(self.baseModelRef) || self.baseModelRef == oldSelf.baseModelRef)",message="baseModelRef is immutable"
type ModelSpec struct {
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

	// poolRef names the TenantManaged ClusterModelPool holding this tenant's weights. Immutable.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=48
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="poolRef is immutable"
	// +required
	PoolRef string `json:"poolRef"`

	// artifactType distinguishes full weights from LoRA adapters and draft models. Immutable.
	// +kubebuilder:default=FullWeight
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="artifactType is immutable"
	// +optional
	ArtifactType ArtifactType `json:"artifactType,omitempty"`

	// baseModelRef pins the FullWeight ClusterModel or same-namespace Model version
	// a LoRAAdapter or DraftModel was built for. Required for those types, forbidden for FullWeight.
	// +optional
	BaseModelRef *ModelReference `json:"baseModelRef,omitempty"`

	// defaultVersion is used when a mount request omits the version.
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
}

// ModelStatus is the observed state of a namespaced Model.
type ModelStatus struct {
	// observedGeneration is the generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// readyVersions counts Ready and Deprecated versions.
	// +optional
	ReadyVersions int32 `json:"readyVersions"`

	// versionUsage reports active pod mounts per version in this namespace.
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
// +kubebuilder:resource:scope=Namespaced,shortName=model
// +kubebuilder:printcolumn:name="Pool",type=string,JSONPath=`.spec.poolRef`
// +kubebuilder:printcolumn:name="Type",type=string,JSONPath=`.spec.artifactType`
// +kubebuilder:printcolumn:name="Default-Version",type=string,JSONPath=`.spec.defaultVersion`
// +kubebuilder:printcolumn:name="Ready-Versions",type=integer,JSONPath=`.status.readyVersions`
// +kubebuilder:printcolumn:name="Category",type=string,JSONPath=`.spec.category`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="model name must be a DNS label"

// Model registers a tenant-managed private model in a namespace.
type Model struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec ModelSpec `json:"spec"`

	// +optional
	Status ModelStatus `json:"status,omitzero"`
}

// EffectiveArtifactType returns the artifact type, defaulting to FullWeight.
func (m *Model) EffectiveArtifactType() ArtifactType {
	if m.Spec.ArtifactType == "" {
		return ArtifactTypeFullWeight
	}
	return m.Spec.ArtifactType
}

// FindVersion returns the named version.
func (m *Model) FindVersion(version string) (ModelVersion, bool) {
	for i := range m.Spec.Versions {
		if m.Spec.Versions[i].Version == version {
			return m.Spec.Versions[i], true
		}
	}
	return ModelVersion{}, false
}

// SubPath returns the directory of a version relative to the tenant's pool root.
func (m *Model) SubPath(version string) string {
	return m.Name + "/" + version
}

// +kubebuilder:object:root=true

// ModelList contains a list of Model.
type ModelList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Model `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &Model{}, &ModelList{})
		return nil
	})
}
