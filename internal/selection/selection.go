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

// Package selection decides which namespaces a pool is projected into.
package selection

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

// Excluded is a set of namespaces that are never selected.
type Excluded map[string]struct{}

// NewExcluded builds an Excluded set.
func NewExcluded(names []string) Excluded {
	e := Excluded{}
	for _, n := range names {
		if n != "" {
			e[n] = struct{}{}
		}
	}
	return e
}

// Has reports whether name is excluded.
func (e Excluded) Has(name string) bool {
	_, ok := e[name]
	return ok
}

// PoolSelector parses the namespace selector of a pool. A nil selector
// selects nothing.
func PoolSelector(pool *modeldockv1alpha1.ClusterModelPool) (labels.Selector, error) {
	if pool.Spec.NamespaceSelector == nil {
		return labels.Nothing(), nil
	}
	sel, err := metav1.LabelSelectorAsSelector(pool.Spec.NamespaceSelector)
	if err != nil {
		return nil, fmt.Errorf("invalid namespaceSelector: %w", err)
	}
	return sel, nil
}

// Selects reports whether a pool should be projected into ns.
// Terminating namespaces are never selected.
func Selects(pool *modeldockv1alpha1.ClusterModelPool, ns *corev1.Namespace, excluded Excluded) (bool, error) {
	purpose := pool.EffectivePurpose()
	if purpose != modeldockv1alpha1.PoolPurposePublic && purpose != modeldockv1alpha1.PoolPurposeTenantManaged {
		return false, nil
	}
	if excluded.Has(ns.Name) || ns.DeletionTimestamp != nil {
		return false, nil
	}
	s := pool.Spec.NamespaceSelector
	if s == nil {
		return false, nil
	}
	if len(s.MatchExpressions) == 0 {
		for k, v := range s.MatchLabels {
			if got, ok := ns.Labels[k]; !ok || got != v {
				return false, nil
			}
		}
		return true, nil
	}
	sel, err := PoolSelector(pool)
	if err != nil {
		return false, err
	}
	return sel.Matches(labels.Set(ns.Labels)), nil
}

// SelectsWithSelector reports whether a pool with a pre-parsed
// selector should be projected into ns. Terminating namespaces are never selected.
func SelectsWithSelector(pool *modeldockv1alpha1.ClusterModelPool, ns *corev1.Namespace, excluded Excluded, sel labels.Selector) bool {
	purpose := pool.EffectivePurpose()
	if purpose != modeldockv1alpha1.PoolPurposePublic && purpose != modeldockv1alpha1.PoolPurposeTenantManaged {
		return false
	}
	if excluded.Has(ns.Name) || ns.DeletionTimestamp != nil {
		return false
	}
	return sel.Matches(labels.Set(ns.Labels))
}
