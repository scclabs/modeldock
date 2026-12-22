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
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/metrics"
)

func summarizeModelVersions(
	kind modeldockv1alpha1.MountKind,
	metricName, poolRef string,
	versions []modeldockv1alpha1.ModelVersion,
) int32 {
	var ready int32
	stateCounts := map[modeldockv1alpha1.ModelVersionState]int{
		modeldockv1alpha1.VersionStatePreparing:  0,
		modeldockv1alpha1.VersionStateReady:      0,
		modeldockv1alpha1.VersionStateDeprecated: 0,
	}
	for i := range versions {
		st := versions[i].State
		if st == "" {
			st = modeldockv1alpha1.VersionStatePreparing
		}
		stateCounts[st]++
		if versions[i].Mountable() {
			ready++
		}
	}
	for st, cnt := range stateCounts {
		metrics.ModelVersions.WithLabelValues(string(kind), metricName, poolRef, string(st)).Set(float64(cnt))
	}
	return ready
}

func resolvePoolCondition(
	ctx context.Context,
	c client.Reader,
	poolRef string,
	expectedPurpose modeldockv1alpha1.PoolPurpose,
	wrongPurposeReason string,
	gen int64,
) (metav1.Condition, error) {
	cond := metav1.Condition{Type: modeldockv1alpha1.ModelConditionPoolResolved, ObservedGeneration: gen}
	pool := &modeldockv1alpha1.ClusterModelPool{}
	err := c.Get(ctx, types.NamespacedName{Name: poolRef}, pool)
	switch {
	case apierrors.IsNotFound(err):
		cond.Status, cond.Reason = metav1.ConditionFalse, reasonPoolNotFound
		cond.Message = fmt.Sprintf("ClusterModelPool %q not found", poolRef)
	case err != nil:
		return cond, err
	case pool.EffectivePurpose() != expectedPurpose:
		cond.Status, cond.Reason = metav1.ConditionFalse, wrongPurposeReason
		cond.Message = fmt.Sprintf("ClusterModelPool %q has purpose %s, expected %s", pool.Name, pool.EffectivePurpose(), expectedPurpose)
	case !pool.DeletionTimestamp.IsZero():
		cond.Status, cond.Reason = metav1.ConditionFalse, "PoolDeleting"
		cond.Message = fmt.Sprintf("ClusterModelPool %q is being deleted", pool.Name)
	default:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, reasonResolved, ""
	}
	return cond, nil
}

func resolveBaseModelCondition(
	ctx context.Context,
	c client.Reader,
	namespace string,
	artType modeldockv1alpha1.ArtifactType,
	ref *modeldockv1alpha1.ModelReference,
	gen int64,
) (metav1.Condition, error) {
	cond := metav1.Condition{Type: modeldockv1alpha1.ModelConditionBaseModelResolved, ObservedGeneration: gen}
	if artType == modeldockv1alpha1.ArtifactTypeFullWeight || ref == nil {
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, "NotApplicable", ""
		return cond, nil
	}

	var (
		baseKind    = ref.EffectiveKind()
		baseArtType modeldockv1alpha1.ArtifactType
		baseVer     modeldockv1alpha1.ModelVersion
		foundVer    bool
	)
	if baseKind == modeldockv1alpha1.MountKindModel && namespace != "" {
		base := &modeldockv1alpha1.Model{}
		err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: ref.Name}, base)
		if apierrors.IsNotFound(err) {
			cond.Status, cond.Reason = metav1.ConditionFalse, reasonBaseModelNotFound
			cond.Message = fmt.Sprintf("base Model %q not found in namespace %q", ref.Name, namespace)
			return cond, nil
		}
		if err != nil {
			return cond, err
		}
		baseArtType = base.EffectiveArtifactType()
		baseVer, foundVer = base.FindVersion(ref.Version)
	} else {
		base := &modeldockv1alpha1.ClusterModel{}
		err := c.Get(ctx, types.NamespacedName{Name: ref.Name}, base)
		if apierrors.IsNotFound(err) {
			cond.Status, cond.Reason = metav1.ConditionFalse, reasonBaseModelNotFound
			cond.Message = fmt.Sprintf("base ClusterModel %q not found", ref.Name)
			return cond, nil
		}
		if err != nil {
			return cond, err
		}
		baseArtType = base.EffectiveArtifactType()
		baseVer, foundVer = base.FindVersion(ref.Version)
	}

	if baseArtType != modeldockv1alpha1.ArtifactTypeFullWeight {
		cond.Status, cond.Reason = metav1.ConditionFalse, reasonBaseModelNotFullWeight
		cond.Message = fmt.Sprintf("base %s %q is a %s, not FullWeight", baseKind, ref.Name, baseArtType)
		return cond, nil
	}
	switch {
	case !foundVer:
		cond.Status, cond.Reason = metav1.ConditionFalse, reasonBaseVersionNotFound
		cond.Message = fmt.Sprintf("base %s %q has no version %q", baseKind, ref.Name, ref.Version)
	case !baseVer.Mountable():
		cond.Status, cond.Reason = metav1.ConditionFalse, reasonBaseVersionNotReady
		cond.Message = fmt.Sprintf("base %s %q version %q is %s", baseKind, ref.Name, ref.Version, baseVer.State)
	default:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, reasonResolved, ""
	}
	return cond, nil
}

func buildReadyCondition(gen int64, ready int32, poolCond, baseCond metav1.Condition) metav1.Condition {
	readyCond := metav1.Condition{Type: modeldockv1alpha1.ModelConditionReady, ObservedGeneration: gen}
	switch {
	case poolCond.Status != metav1.ConditionTrue:
		readyCond.Status, readyCond.Reason, readyCond.Message = metav1.ConditionFalse, poolCond.Reason, poolCond.Message
	case baseCond.Status != metav1.ConditionTrue:
		readyCond.Status, readyCond.Reason, readyCond.Message = metav1.ConditionFalse, baseCond.Reason, baseCond.Message
	case ready == 0:
		readyCond.Status, readyCond.Reason, readyCond.Message = metav1.ConditionFalse, "NoReadyVersion", "no version is Ready or Deprecated"
	default:
		readyCond.Status, readyCond.Reason = metav1.ConditionTrue, "Ready"
		readyCond.Message = fmt.Sprintf("%d mountable version(s)", ready)
	}
	return readyCond
}

func conditionsChanged(existing []metav1.Condition, want ...metav1.Condition) bool {
	if len(existing) != len(want) {
		return true
	}
	for i := range want {
		cur := meta.FindStatusCondition(existing, want[i].Type)
		if cur == nil || cur.Status != want[i].Status || cur.Reason != want[i].Reason ||
			cur.Message != want[i].Message || cur.ObservedGeneration != want[i].ObservedGeneration {
			return true
		}
	}
	return false
}
