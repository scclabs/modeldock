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

// Pod annotation contract. Workloads only need these strings and the JSON
// shape of MountRequest; they do not have to import this module.
const (
	// AnnotationMounts holds a JSON array of MountRequest.
	AnnotationMounts = "modeldock.scclabs.dev/mounts"
	// AnnotationInjected is set to "true" once the webhook has mutated a pod.
	AnnotationInjected = "modeldock.scclabs.dev/injected"
	// AnnotationResolved records the resolved mounts (JSON array of ResolvedMount).
	AnnotationResolved = "modeldock.scclabs.dev/resolved"
	// AnnotationAcceptLicense accepts license terms for models with requireLicenseAcceptance.
	// Value is "true" (accept all) or a comma-separated list of model names.
	AnnotationAcceptLicense = "modeldock.scclabs.dev/accept-license"
)

// Labels on managed shadow PVs, PVCs, Pods and Nodes.
const (
	LabelManaged   = "modeldock.scclabs.dev/managed"
	LabelPool      = "modeldock.scclabs.dev/pool"
	LabelTargetNS  = "modeldock.scclabs.dev/namespace"
	LabelHasMounts = "modeldock.scclabs.dev/has-mounts"

	// LabelWarmupPrefix is prefixed to a deterministic hash of model/version on warmed nodes.
	LabelWarmupPrefix = "modeldock.scclabs.dev/warmed-"

	// LabelManagedValue is the value of LabelManaged and LabelHasMounts.
	LabelManagedValue = "true"
)

// FinalizerPoolProtection holds a pool until its shadow volumes are removed.
const FinalizerPoolProtection = "modeldock.scclabs.dev/pool-protection"

// FinalizerWarmupCleanup removes warmup node labels when a ModelWarmup is deleted.
const FinalizerWarmupCleanup = "modeldock.scclabs.dev/warmup-cleanup"

// MountKind selects what a MountRequest refers to.
type MountKind string

const (
	// MountKindClusterModel is the default kind.
	MountKindClusterModel MountKind = "ClusterModel"
	// MountKindModel is reserved for namespaced, tenant-managed models.
	MountKindModel MountKind = "Model"
)

// PoolWildcard mounts every public pool available in the namespace.
const PoolWildcard = "*"

// MountRequest is one entry of the AnnotationMounts array. Exactly one of
// Name and Pool must be set.
type MountRequest struct {
	// Kind defaults to ClusterModel. Lookups never fall back between kinds.
	Kind MountKind `json:"kind,omitempty"`

	// Name of the model.
	Name string `json:"name,omitempty"`
	// Version of the model; empty uses spec.defaultVersion.
	Version string `json:"version,omitempty"`

	// Pool mounts a whole pool root. "*" mounts every available public pool
	// at <mountPath>/<pool>.
	Pool string `json:"pool,omitempty"`

	// MountPath is the absolute path inside the containers.
	MountPath string `json:"mountPath"`

	// ContainerNames limits injection. Empty means every entry of
	// spec.containers; init containers are only injected when listed.
	ContainerNames []string `json:"containerNames,omitempty"`

	// InjectServingEnv optionally injects MODEL_<NAME>_VERSION, _DIGEST and
	// ServingProfile hints (_RECOMMENDED_TP, _MAX_MODEL_LEN, _TRUST_REMOTE_CODE,
	// _RECOMMENDED_ENGINE) into target containers.
	InjectServingEnv bool `json:"injectServingEnv,omitempty"`
}

// ResolvedMount is one entry of the AnnotationResolved array.
type ResolvedMount struct {
	// Kind is Pool or ClusterModel.
	Kind    string `json:"kind"`
	Name    string `json:"name,omitempty"`
	Version string `json:"version,omitempty"`
	// ArtifactType is FullWeight, LoRAAdapter or DraftModel.
	ArtifactType string `json:"artifactType,omitempty"`
	// Digest is the content digest recorded by modeldock-publish.
	Digest    string `json:"digest,omitempty"`
	Pool      string `json:"pool"`
	SubPath   string `json:"subPath,omitempty"`
	MountPath string `json:"mountPath"`
}
