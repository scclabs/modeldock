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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// PoolPurpose describes who owns the data behind a pool.
// +kubebuilder:validation:Enum=Public;TenantManaged
type PoolPurpose string

const (
	// PoolPurposePublic pools hold data every selected namespace may read.
	PoolPurposePublic PoolPurpose = "Public"
	// PoolPurposeTenantManaged is reserved for tenant-managed models (phase 2).
	PoolPurposeTenantManaged PoolPurpose = "TenantManaged"
)

// DefaultStorageClassName isolates shadow volumes from dynamic provisioners.
// No StorageClass object with this name needs to exist.
const DefaultStorageClassName = "modeldock-static"

// DefaultVolumeHandleTemplate renders a per-namespace CSI volume handle.
const DefaultVolumeHandleTemplate = "modeldock-{pool}-{namespace}"

// ClusterModelPoolSpec defines a shared read-only storage root that is
// projected into tenant namespaces as one shadow PV/PVC pair per namespace.
type ClusterModelPoolSpec struct {
	// purpose of the pool. Only Public is accepted in v1alpha1.
	// +kubebuilder:default=Public
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="purpose is immutable"
	// +optional
	Purpose PoolPurpose `json:"purpose,omitempty"`

	// displayName is a human readable name.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	DisplayName string `json:"displayName,omitempty"`

	// namespaceSelector selects the namespaces the pool is projected into.
	// An empty selector ({}) selects every namespace; the controller's
	// excluded namespaces are always skipped.
	// +required
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector"`

	// capacity is the nominal size written to the shadow PV and PVC. It does
	// not allocate storage.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="capacity is immutable"
	// +required
	Capacity resource.Quantity `json:"capacity"`

	// storageClassName written to the shadow PV and PVC. It only needs to keep
	// default dynamic provisioners away; the StorageClass need not exist.
	// +kubebuilder:default=modeldock-static
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storageClassName is immutable"
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`

	// mountOptions are added to the shadow PV. "ro" is always appended unless
	// disableROMountOption is set. Changes apply to new mounts only.
	// +kubebuilder:validation:MaxItems=32
	// +listType=atomic
	// +optional
	MountOptions []string `json:"mountOptions,omitempty"`

	// disableROMountOption stops the controller from appending "ro" for
	// drivers that reject it.
	// +optional
	DisableROMountOption bool `json:"disableROMountOption,omitempty"`

	// source is the storage backend. It is immutable because the source of a
	// PersistentVolume cannot change; create a new pool to migrate.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="source is immutable"
	// +required
	Source PoolVolumeSource `json:"source"`
}

// PoolVolumeSource holds exactly one backend.
// +kubebuilder:validation:XValidation:rule="has(self.csi) != has(self.nfs)",message="exactly one of csi or nfs must be set"
type PoolVolumeSource struct {
	// csi backend.
	// +optional
	CSI *CSIPoolSource `json:"csi,omitempty"`

	// nfs backend (in-tree NFS volume).
	// +optional
	NFS *NFSPoolSource `json:"nfs,omitempty"`
}

// CSIPoolSource is the template for CSI shadow volumes.
type CSIPoolSource struct {
	// driver is the CSI driver name, e.g. csi.juicefs.com or nfs.csi.k8s.io.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +required
	Driver string `json:"driver"`

	// volumeHandleTemplate renders the PV volumeHandle. It supports {pool} and
	// {namespace} and must contain {namespace} so every namespace gets a
	// unique handle (kubelet keys global mounts by handle).
	// +kubebuilder:default="modeldock-{pool}-{namespace}"
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:XValidation:rule="self.contains('{namespace}')",message="volumeHandleTemplate must contain {namespace}"
	// +optional
	VolumeHandleTemplate string `json:"volumeHandleTemplate,omitempty"`

	// fsType passed to the driver.
	// +optional
	FSType string `json:"fsType,omitempty"`

	// volumeAttributes are copied verbatim to the PV.
	// +optional
	VolumeAttributes map[string]string `json:"volumeAttributes,omitempty"`

	// nodePublishSecretRef must point to read-only credentials in an
	// operator namespace. kubelet reads it; tenants need no access.
	// +optional
	NodePublishSecretRef *corev1.SecretReference `json:"nodePublishSecretRef,omitempty"`

	// nodeStageSecretRef must point to read-only credentials.
	// +optional
	NodeStageSecretRef *corev1.SecretReference `json:"nodeStageSecretRef,omitempty"`
}

// NFSPoolSource is an in-tree NFS export.
type NFSPoolSource struct {
	// server hostname or IP.
	// +kubebuilder:validation:MinLength=1
	// +required
	Server string `json:"server"`

	// path of the published/ directory on the export.
	// +kubebuilder:validation:Pattern=`^/`
	// +required
	Path string `json:"path"`
}

// Condition types reported on ClusterModelPool.
const (
	PoolConditionReady           = "Ready"
	PoolConditionDegraded        = "Degraded"
	PoolConditionDeletionBlocked = "DeletionBlocked"
)

// ClusterModelPoolStatus is the observed state of ClusterModelPool.
type ClusterModelPoolStatus struct {
	// observedGeneration is the generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// projectedNamespaces counts namespaces whose shadow PVC is Bound.
	// +optional
	ProjectedNamespaces int32 `json:"projectedNamespaces"`

	// failedNamespaces lists up to 20 namespaces the pool could not be
	// projected into. Events carry the reasons.
	// +listType=atomic
	// +optional
	FailedNamespaces []string `json:"failedNamespaces,omitempty"`

	// conditions: Ready, Degraded, DeletionBlocked.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=cmpool
// +kubebuilder:printcolumn:name="Purpose",type=string,JSONPath=`.spec.purpose`
// +kubebuilder:printcolumn:name="Projected",type=integer,JSONPath=`.status.projectedNamespaces`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 48",message="pool name must be a DNS label of at most 48 characters"

// ClusterModelPool declares a shared read-only storage root for models.
type ClusterModelPool struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec ClusterModelPoolSpec `json:"spec"`

	// +optional
	Status ClusterModelPoolStatus `json:"status,omitzero"`
}

// EffectivePurpose returns the purpose, defaulting to Public.
func (p *ClusterModelPool) EffectivePurpose() PoolPurpose {
	if p.Spec.Purpose == "" {
		return PoolPurposePublic
	}
	return p.Spec.Purpose
}

// EffectiveStorageClassName returns the storage class, defaulting to modeldock-static.
func (p *ClusterModelPool) EffectiveStorageClassName() string {
	if p.Spec.StorageClassName == nil {
		return DefaultStorageClassName
	}
	return *p.Spec.StorageClassName
}

// +kubebuilder:object:root=true

// ClusterModelPoolList contains a list of ClusterModelPool.
type ClusterModelPoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ClusterModelPool `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ClusterModelPool{}, &ClusterModelPoolList{})
		return nil
	})
}
