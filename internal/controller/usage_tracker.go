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

package controller

import (
	"encoding/json"
	"slices"
	"sync"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/metrics"
)

type usageModelKey struct {
	kind      modeldockv1alpha1.MountKind
	namespace string // empty for ClusterModel
	name      string
}

type usageVersionKey struct {
	model   usageModelKey
	version string
}

// UsageTracker maintains O(1) incremental active-pod counts per (kind, ns, model, version)
// driven by Pod watch events, avoiding O(M*P) PodList + JSON unmarshalling on every reconcile.
type UsageTracker struct {
	mu      sync.RWMutex
	byPod   map[types.UID][]usageVersionKey
	byModel map[usageModelKey]map[string]int32
}

// NewUsageTracker constructs an empty UsageTracker.
func NewUsageTracker() *UsageTracker {
	return &UsageTracker{
		byPod:   make(map[types.UID][]usageVersionKey),
		byModel: make(map[usageModelKey]map[string]int32),
	}
}

// ObservePod updates incremental counts for a Pod Add/Update event and returns
// the affected model keys whose counts changed.
func (t *UsageTracker) ObservePod(pod *corev1.Pod) []usageModelKey {
	if pod == nil {
		return nil
	}
	active := pod.DeletionTimestamp.IsZero() &&
		pod.Status.Phase != corev1.PodSucceeded &&
		pod.Status.Phase != corev1.PodFailed
	if !active {
		return t.DeletePod(pod.UID)
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if _, already := t.byPod[pod.UID]; already {
		// Resolved mounts are immutable after admission; no delta while still active.
		return nil
	}
	keys := extractPodUsageKeys(pod)
	if len(keys) == 0 {
		return nil
	}
	t.byPod[pod.UID] = keys
	changed := make([]usageModelKey, 0, len(keys))
	seenModel := make(map[usageModelKey]struct{}, len(keys))
	for _, k := range keys {
		vers := t.byModel[k.model]
		if vers == nil {
			vers = make(map[string]int32)
			t.byModel[k.model] = vers
		}
		vers[k.version]++
		setActivePodMetric(k.model, k.version, vers[k.version])
		if _, dup := seenModel[k.model]; !dup {
			seenModel[k.model] = struct{}{}
			changed = append(changed, k.model)
		}
	}
	return changed
}

// TargetsForPod ensures pod is recorded in the incremental tracker (parsing at most once)
// and returns the model keys matching kind that should be reconciled.
func (t *UsageTracker) TargetsForPod(pod *corev1.Pod, kind modeldockv1alpha1.MountKind) []usageModelKey {
	if pod == nil {
		return nil
	}
	active := pod.DeletionTimestamp.IsZero() &&
		pod.Status.Phase != corev1.PodSucceeded &&
		pod.Status.Phase != corev1.PodFailed
	if !active {
		changed := t.DeletePod(pod.UID)
		return filterUsageKeys(changed, kind)
	}
	t.ObservePod(pod)
	t.mu.RLock()
	keys := t.byPod[pod.UID]
	var out []usageModelKey
	seen := map[usageModelKey]struct{}{}
	for _, k := range keys {
		if k.model.kind == kind {
			if _, dup := seen[k.model]; !dup {
				seen[k.model] = struct{}{}
				out = append(out, k.model)
			}
		}
	}
	t.mu.RUnlock()
	return out
}

func filterUsageKeys(in []usageModelKey, kind modeldockv1alpha1.MountKind) []usageModelKey {
	var out []usageModelKey
	for _, k := range in {
		if k.kind == kind {
			out = append(out, k)
		}
	}
	return out
}

// DeletePod decrements counts for a terminated or deleted Pod and returns affected model keys.
func (t *UsageTracker) DeletePod(uid types.UID) []usageModelKey {
	t.mu.Lock()
	defer t.mu.Unlock()
	keys, ok := t.byPod[uid]
	if !ok {
		return nil
	}
	delete(t.byPod, uid)
	changed := make([]usageModelKey, 0, len(keys))
	seenModel := make(map[usageModelKey]struct{}, len(keys))
	for _, k := range keys {
		vers := t.byModel[k.model]
		if vers != nil {
			vers[k.version]--
			if vers[k.version] <= 0 {
				delete(vers, k.version)
				setActivePodMetric(k.model, k.version, 0)
			} else {
				setActivePodMetric(k.model, k.version, vers[k.version])
			}
			if len(vers) == 0 {
				delete(t.byModel, k.model)
			}
		}
		if _, dup := seenModel[k.model]; !dup {
			seenModel[k.model] = struct{}{}
			changed = append(changed, k.model)
		}
	}
	return changed
}

// Get returns a sorted snapshot of active VersionUsage for a model in O(V) (zero PodList).
func (t *UsageTracker) Get(kind modeldockv1alpha1.MountKind, namespace, name string) []modeldockv1alpha1.VersionUsage {
	mk := usageModelKey{kind: kind, name: name}
	if kind == modeldockv1alpha1.MountKindModel {
		mk.namespace = namespace
	}
	t.mu.RLock()
	vers := t.byModel[mk]
	if len(vers) == 0 {
		t.mu.RUnlock()
		return nil
	}
	now := metav1.Now()
	out := make([]modeldockv1alpha1.VersionUsage, 0, len(vers))
	for ver, n := range vers {
		if n > 0 {
			out = append(out, modeldockv1alpha1.VersionUsage{
				Version:     ver,
				ActivePods:  n,
				LastUpdated: &now,
			})
		}
	}
	t.mu.RUnlock()
	slices.SortFunc(out, func(a, b modeldockv1alpha1.VersionUsage) int {
		if a.Version < b.Version {
			return -1
		}
		if a.Version > b.Version {
			return 1
		}
		return 0
	})
	return out
}

func extractPodUsageKeys(pod *corev1.Pod) []usageVersionKey {
	raw := pod.Annotations[modeldockv1alpha1.AnnotationResolved]
	if raw == "" {
		return nil
	}
	var resolved []modeldockv1alpha1.ResolvedMount
	if err := json.Unmarshal([]byte(raw), &resolved); err != nil {
		return nil
	}
	seen := make(map[usageVersionKey]struct{}, len(resolved))
	out := make([]usageVersionKey, 0, len(resolved))
	for i := range resolved {
		rm := &resolved[i]
		if rm.Name == "" || rm.Version == "" {
			continue
		}
		kind := modeldockv1alpha1.MountKind(rm.Kind)
		if kind != modeldockv1alpha1.MountKindClusterModel && kind != modeldockv1alpha1.MountKindModel {
			continue
		}
		mk := usageModelKey{kind: kind, name: rm.Name}
		if kind == modeldockv1alpha1.MountKindModel {
			mk.namespace = pod.Namespace
		}
		vk := usageVersionKey{model: mk, version: rm.Version}
		if _, dup := seen[vk]; dup {
			continue
		}
		seen[vk] = struct{}{}
		out = append(out, vk)
	}
	return out
}

func setActivePodMetric(mk usageModelKey, version string, count int32) {
	metricName := mk.name
	if mk.namespace != "" {
		metricName = mk.namespace + "/" + mk.name
	}
	metrics.ModelActivePods.WithLabelValues(string(mk.kind), metricName, version).Set(float64(count))
}
