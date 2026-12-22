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
)

// ModelCategory enumerates supported model domains.
// +kubebuilder:validation:Enum=LLM;VLM;Embedding;Reranker;Audio;Custom
type ModelCategory string

const (
	CategoryLLM       ModelCategory = "LLM"
	CategoryVLM       ModelCategory = "VLM"
	CategoryEmbedding ModelCategory = "Embedding"
	CategoryReranker  ModelCategory = "Reranker"
	CategoryAudio     ModelCategory = "Audio"
	CategoryCustom    ModelCategory = "Custom"
)

// ArtifactType classifies whether the artifact is a full weight, LoRA adapter, or draft model.
// +kubebuilder:validation:Enum=FullWeight;LoRAAdapter;DraftModel
type ArtifactType string

const (
	ArtifactTypeFullWeight  ArtifactType = "FullWeight"
	ArtifactTypeLoRAAdapter ArtifactType = "LoRAAdapter"
	ArtifactTypeDraftModel  ArtifactType = "DraftModel"
)

// SourceType identifies how a model version was produced.
// +kubebuilder:validation:Enum=Training;Interactive;HuggingFace;ModelScope;S3;OCI;Quantization;Manual
type SourceType string

const (
	SourceTypeTraining     SourceType = "Training"
	SourceTypeInteractive  SourceType = "Interactive"
	SourceTypeHuggingFace  SourceType = "HuggingFace"
	SourceTypeModelScope   SourceType = "ModelScope"
	SourceTypeS3           SourceType = "S3"
	SourceTypeOCI          SourceType = "OCI"
	SourceTypeQuantization SourceType = "Quantization"
	SourceTypeManual       SourceType = "Manual"
)

// ModelReference pins a ClusterModel or namespaced Model version.
type ModelReference struct {
	// kind selects ClusterModel (default) or Model (namespaced, same namespace).
	// +kubebuilder:validation:Enum=ClusterModel;Model
	// +optional
	Kind MountKind `json:"kind,omitempty"`

	// name of the model.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +required
	Name string `json:"name"`

	// version of the model. "current" is reserved and cannot be pinned.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="self != 'current'",message="'current' is reserved"
	// +required
	Version string `json:"version"`
}

// EffectiveKind returns the referenced kind, defaulting to ClusterModel.
func (r ModelReference) EffectiveKind() MountKind {
	if r.Kind == "" {
		return MountKindClusterModel
	}
	return r.Kind
}

// ModelAccessPolicy defines admission-level mount access controls for a model.
// Note: This is an admission-layer control; hard data isolation still requires
// placing models in separate ClusterModelPools.
type ModelAccessPolicy struct {
	// namespaceSelector restricts which namespaces may mount this model via the pod webhook.
	// +optional
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector,omitempty"`

	// requireLicenseAcceptance requires pods to carry annotation
	// modeldock.scclabs.dev/accept-license set to "true" or containing this model name.
	// +optional
	RequireLicenseAcceptance bool `json:"requireLicenseAcceptance,omitempty"`
}

// VersionUsage tracks active pod mounts for a specific model version.
type VersionUsage struct {
	// version name.
	Version string `json:"version"`

	// activePods is the number of non-terminated pods currently mounting this version.
	ActivePods int32 `json:"activePods"`

	// lastUpdated is when the count was last refreshed.
	// +optional
	LastUpdated *metav1.Time `json:"lastUpdated,omitempty"`
}

// LoRASpec captures adapter rank, alpha, and target transformer modules.
type LoRASpec struct {
	// Rank is the LoRA decomposition rank r.
	// +kubebuilder:validation:Minimum=1
	Rank int32 `json:"rank"`

	// Alpha is the LoRA scaling factor.
	// +optional
	Alpha int32 `json:"alpha,omitempty"`

	// TargetModules lists module suffixes adapted by LoRA.
	// +optional
	TargetModules []string `json:"targetModules,omitempty"`
}

// ServingProfile defines the runtime inference contract consumed by inference engines (e.g. vLLM, SGLang, Triton).
type ServingProfile struct {
	// Architecture is the model architecture class (e.g. Qwen3ForCausalLM).
	// +optional
	Architecture string `json:"architecture,omitempty"`

	// ParameterSize is a human-readable parameter count (e.g. "32B", "671B").
	// +optional
	ParameterSize string `json:"parameterSize,omitempty"`

	// Precision denotes numerical dtype or quantization format.
	// +kubebuilder:validation:Enum=FP32;BF16;FP16;FP8;INT8;INT4-AWQ;INT4-GPTQ;Unknown
	// +optional
	Precision string `json:"precision,omitempty"`

	// SerializationFormat denotes weight serialization format.
	// +kubebuilder:validation:Enum=safetensors;gguf;pytorch-bin;unknown
	// +optional
	SerializationFormat string `json:"serializationFormat,omitempty"`

	// RequiresTrustRemoteCode indicates whether custom Python modeling code is needed.
	// +optional
	RequiresTrustRemoteCode bool `json:"requiresTrustRemoteCode,omitempty"`

	// MinVRAMGiB estimates minimum GPU memory required to load the weights.
	// +optional
	MinVRAMGiB int32 `json:"minVRAMGiB,omitempty"`

	// MaxPositionEmbeddings records maximum context window length from config.json.
	// +optional
	MaxPositionEmbeddings int32 `json:"maxPositionEmbeddings,omitempty"`

	// HasChatTemplate indicates whether tokenizer_config.json or chat_template.jinja is present.
	// +optional
	HasChatTemplate bool `json:"hasChatTemplate,omitempty"`

	// RecommendedEngine names the preferred inference engine (vllm | sglang | triton).
	// +kubebuilder:validation:Enum=vllm;sglang;triton
	// +optional
	RecommendedEngine string `json:"recommendedEngine,omitempty"`

	// RecommendedTensorParallel specifies recommended tensor parallel degree.
	// +optional
	RecommendedTensorParallel int32 `json:"recommendedTensorParallel,omitempty"`

	// RecommendedExtraArgs holds extra CLI flags passed to the inference engine.
	// +optional
	RecommendedExtraArgs []string `json:"recommendedExtraArgs,omitempty"`
}

// OriginReference records generic provenance back to an originating workload or external job.
type OriginReference struct {
	// +optional
	Kind string `json:"kind,omitempty"`
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// +optional
	Name string `json:"name,omitempty"`
	// +optional
	UID string `json:"uid,omitempty"`
	// +optional
	RunID string `json:"runID,omitempty"`
	// +optional
	Step int64 `json:"step,omitempty"`
}

// EvaluationRecord captures a benchmark result attached to a model version.
type EvaluationRecord struct {
	Benchmark   string       `json:"benchmark"`
	Score       string       `json:"score"`
	EvaluatedAt *metav1.Time `json:"evaluatedAt,omitempty"`
	// +optional
	ReportURI string `json:"reportURI,omitempty"`
}

// LineageSpec records training, fine-tuning, and evaluation provenance.
type LineageSpec struct {
	// SourceType identifies how this model was produced.
	// +optional
	SourceType SourceType `json:"sourceType,omitempty"`

	// OriginRef links to the originating training job or workload.
	// +optional
	OriginRef *OriginReference `json:"originRef,omitempty"`

	// ParentModelRef links to the model version this one was derived from.
	// +optional
	ParentModelRef *ModelReference `json:"parentModelRef,omitempty"`

	// ExternalRevision captures the resolved upstream repository and commit, e.g. Qwen/Qwen3-32B@<sha>.
	// +optional
	ExternalRevision string `json:"externalRevision,omitempty"`

	// Evaluations stores benchmark evaluation scores used for promotion gates.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	Evaluations []EvaluationRecord `json:"evaluations,omitempty"`
}
