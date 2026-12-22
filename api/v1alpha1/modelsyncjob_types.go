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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// SyncProvider identifies the upstream model source.
// +kubebuilder:validation:Enum=HuggingFace;ModelScope;S3;OCI
type SyncProvider string

const (
	SyncProviderHuggingFace SyncProvider = "HuggingFace"
	SyncProviderModelScope  SyncProvider = "ModelScope"
	SyncProviderS3          SyncProvider = "S3"
	SyncProviderOCI         SyncProvider = "OCI"
)

// SyncPhase describes the lifecycle phase of a ModelSyncJob.
// +kubebuilder:validation:Enum=Pending;Running;Succeeded;Failed
type SyncPhase string

const (
	SyncPhasePending   SyncPhase = "Pending"
	SyncPhaseRunning   SyncPhase = "Running"
	SyncPhaseSucceeded SyncPhase = "Succeeded"
	SyncPhaseFailed    SyncPhase = "Failed"
)

// SyncSourceSpec configures where to download model artifacts from.
type SyncSourceSpec struct {
	// provider is the source type: HuggingFace, ModelScope, S3 or OCI.
	// +required
	Provider SyncProvider `json:"provider"`

	// repoID is the repository identifier (e.g. Qwen/Qwen3-32B for HF/MS, or registry/repo:tag for OCI).
	// +optional
	RepoID string `json:"repoID,omitempty"`

	// revision is a branch, tag or commit (HF/ModelScope).
	// +optional
	Revision string `json:"revision,omitempty"`

	// endpoint overrides the upstream API or S3 endpoint URL.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// bucket is the S3/OSS/MinIO bucket name (for provider=S3).
	// +optional
	Bucket string `json:"bucket,omitempty"`

	// prefix is the S3 key prefix (for provider=S3).
	// +optional
	Prefix string `json:"prefix,omitempty"`

	// region is the S3 region (defaults to us-east-1).
	// +optional
	Region string `json:"region,omitempty"`

	// include globs restrict which files are downloaded.
	// +optional
	Include []string `json:"include,omitempty"`

	// exclude globs drop matching files.
	// +optional
	Exclude []string `json:"exclude,omitempty"`

	// secretRef references a Secret in the same namespace with credentials
	// (HF_TOKEN, MODELSCOPE_API_TOKEN, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, OCI_USERNAME, OCI_PASSWORD, or token).
	// +optional
	SecretRef *corev1.LocalObjectReference `json:"secretRef,omitempty"`
}

// SyncOptions configures publish-time flags.
type SyncOptions struct {
	// dedup hard-links weight files into blobs/sha256.
	// +optional
	Dedup bool `json:"dedup,omitempty"`

	// allowUnsafeFormats allows pickle weights during preflight.
	// +optional
	AllowUnsafeFormats bool `json:"allowUnsafeFormats,omitempty"`

	// includeTrainingStates allows optimizer/scheduler/rng state files.
	// +optional
	IncludeTrainingStates bool `json:"includeTrainingStates,omitempty"`

	// concurrency bounds parallel downloads and hashes.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=32
	// +kubebuilder:default=4
	// +optional
	Concurrency int32 `json:"concurrency,omitempty"`
}

// ModelSyncJobSpec defines a declarative download-and-publish pipeline for a model version.
type ModelSyncJobSpec struct {
	// poolRef names the target ClusterModelPool.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=48
	// +required
	PoolRef string `json:"poolRef"`

	// modelName is the ClusterModel name to publish into.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=63
	// +required
	ModelName string `json:"modelName"`

	// version is the immutable version identifier to publish. "current" is reserved.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="self != 'current'",message="'current' is reserved"
	// +required
	Version string `json:"version"`

	// displayName is used if the ClusterModel does not exist yet and is auto-created.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	DisplayName string `json:"displayName,omitempty"`

	// category is used if the ClusterModel is auto-created.
	// +kubebuilder:default=LLM
	// +optional
	Category ModelCategory `json:"category,omitempty"`

	// artifactType is passed to modeldock-publish.
	// +kubebuilder:default=FullWeight
	// +optional
	ArtifactType ArtifactType `json:"artifactType,omitempty"`

	// setDefault sets spec.defaultVersion and updates the current symlink after publish.
	// +optional
	SetDefault bool `json:"setDefault,omitempty"`

	// source configures where to fetch the artifacts.
	// +required
	Source SyncSourceSpec `json:"source"`

	// options configures publish behavior.
	// +optional
	Options SyncOptions `json:"options,omitempty"`

	// rwVolumeSource mounts the writable pool root (containing staging/, published/, blobs/) at /pool.
	// +required
	RWVolumeSource corev1.VolumeSource `json:"rwVolumeSource"`

	// image overrides the container image running modeldock-publish.
	// +optional
	Image string `json:"image,omitempty"`

	// serviceAccountName is the ServiceAccount used by the sync Job (needs ClusterModel update permission).
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`

	// ttlSecondsAfterFinished cleans up the underlying batch/v1 Job after completion.
	// +kubebuilder:validation:Minimum=0
	// +optional
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`
}

// Condition types reported on ModelSyncJob.
const (
	SyncConditionReady = "Ready"
)

// ModelSyncJobStatus is the observed state of ModelSyncJob.
type ModelSyncJobStatus struct {
	// observedGeneration is the generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// phase is the current lifecycle phase: Pending, Running, Succeeded, Failed.
	// +optional
	Phase SyncPhase `json:"phase,omitempty"`

	// jobName is the underlying batch/v1 Job created by the controller.
	// +optional
	JobName string `json:"jobName,omitempty"`

	// digest is the published version digest once Succeeded.
	// +optional
	Digest string `json:"digest,omitempty"`

	// startedAt is when the sync job started.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// completedAt is when the sync job finished.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`

	// conditions report Ready and diagnostic details.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=msync
// +kubebuilder:printcolumn:name="Pool",type=string,JSONPath=`.spec.poolRef`
// +kubebuilder:printcolumn:name="Model",type=string,JSONPath=`.spec.modelName`
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.spec.version`
// +kubebuilder:printcolumn:name="Provider",type=string,JSONPath=`.spec.source.provider`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ModelSyncJob declaratively downloads and publishes a model version into a ClusterModelPool.
type ModelSyncJob struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec ModelSyncJobSpec `json:"spec"`

	// +optional
	Status ModelSyncJobStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ModelSyncJobList contains a list of ModelSyncJob.
type ModelSyncJobList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ModelSyncJob `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ModelSyncJob{}, &ModelSyncJobList{})
		return nil
	})
}
