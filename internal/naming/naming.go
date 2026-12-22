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

// Package naming holds the naming rules for shadow volumes and injected
// environment variables.
package naming

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

const (
	// ClaimPrefix prefixes shadow PVC names and pod volume names.
	ClaimPrefix = "modeldock-pool-"
	pvPrefix    = "pv-modeldock-"
	// maxSubdomain is the DNS-1123 subdomain limit for PV names.
	maxSubdomain = 253
	hashLen      = 8
)

// ClaimName is the shadow PVC name of a pool in every namespace.
func ClaimName(pool string) string {
	return ClaimPrefix + pool
}

// VolumeName is the pod volume name used for a pool. Pool names are at most
// 48 characters, so the result is a valid DNS label.
func VolumeName(pool string) string {
	return ClaimPrefix + pool
}

// PVName is the cluster-scoped shadow PV name for a pool and namespace.
func PVName(pool, namespace string) string {
	name := pvPrefix + pool + "-" + namespace
	if len(name) <= maxSubdomain {
		return name
	}
	sum := sha256.Sum256([]byte(pool + "/" + namespace))
	suffix := "-" + hex.EncodeToString(sum[:])[:hashLen]
	return strings.TrimRight(name[:maxSubdomain-len(suffix)], "-.") + suffix
}

// VolumeHandle renders a CSI volume handle template.
func VolumeHandle(template, pool, namespace string) string {
	r := strings.NewReplacer("{pool}", pool, "{namespace}", namespace)
	return r.Replace(template)
}

// UnknownPlaceholder reports whether template contains braces left after
// replacing the supported placeholders.
func UnknownPlaceholder(template string) bool {
	rest := strings.NewReplacer("{pool}", "", "{namespace}", "").Replace(template)
	return strings.ContainsAny(rest, "{}")
}

func envToken(name string) string {
	return strings.ToUpper(strings.NewReplacer("-", "_", ".", "_").Replace(name))
}

// ModelEnv is the variable pointing at a model mount.
func ModelEnv(model string) string {
	return "MODEL_" + envToken(model) + "_DIR"
}

// ModelEnvPrefix returns "MODEL_<TOKEN>_" for auxiliary serving metadata variables.
func ModelEnvPrefix(model string) string {
	return "MODEL_" + envToken(model) + "_"
}

// PoolEnv is the variable pointing at a pool mount.
func PoolEnv(pool string) string {
	return "MODELDOCK_POOL_" + envToken(pool) + "_DIR"
}

// WarmupNodeLabelKey returns the deterministic node label key for a warmed ClusterModel version.
func WarmupNodeLabelKey(model, version string) string {
	sum := sha256.Sum256([]byte(model + "/" + version))
	return "modeldock.scclabs.dev/warmed-" + hex.EncodeToString(sum[:])[:12]
}

// ModelsRootEnv points at the parent directory of a wildcard pool mount.
const ModelsRootEnv = "MODELDOCK_MODELS_DIR"
