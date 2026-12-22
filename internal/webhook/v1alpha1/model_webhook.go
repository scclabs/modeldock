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
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/selection"
)

// SetupModelWebhookWithManager registers the namespaced Model validator.
func SetupModelWebhookWithManager(mgr ctrl.Manager, excluded selection.Excluded) error {
	return ctrl.NewWebhookManagedBy(mgr, &modeldockv1alpha1.Model{}).
		WithValidator(&ModelValidator{Client: mgr.GetClient(), Excluded: excluded}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-modeldock-scclabs-dev-v1alpha1-model,mutating=false,failurePolicy=fail,sideEffects=None,groups=modeldock.scclabs.dev,resources=models,verbs=create;update,versions=v1alpha1,name=vmodel-v1alpha1.modeldock.scclabs.dev,admissionReviewVersions=v1

// ModelValidator validates namespaced tenant-managed Models.
type ModelValidator struct {
	Client   client.Reader
	Excluded selection.Excluded
}

// ValidateCreate implements admission.Validator.
func (v *ModelValidator) ValidateCreate(ctx context.Context, obj *modeldockv1alpha1.Model) (admission.Warnings, error) {
	start := time.Now()
	if err := v.validatePool(ctx, obj); err != nil {
		recordValidatingMetric("model", start, err)
		return nil, err
	}
	warns, err := v.validateBaseModel(ctx, obj)
	recordValidatingMetric("model", start, err)
	return warns, err
}

// ValidateUpdate implements admission.Validator.
func (v *ModelValidator) ValidateUpdate(_ context.Context, oldObj, newObj *modeldockv1alpha1.Model) (admission.Warnings, error) {
	if !newObj.DeletionTimestamp.IsZero() {
		return nil, nil
	}
	start := time.Now()
	err := validateVersionTransitions(oldObj.Spec.Versions, newObj.FindVersion)
	recordValidatingMetric("model", start, err)
	return nil, err
}

// ValidateDelete implements admission.Validator.
func (v *ModelValidator) ValidateDelete(_ context.Context, _ *modeldockv1alpha1.Model) (admission.Warnings, error) {
	return nil, nil
}

func (v *ModelValidator) validatePool(ctx context.Context, m *modeldockv1alpha1.Model) error {
	pool := &modeldockv1alpha1.ClusterModelPool{}
	if err := v.Client.Get(ctx, types.NamespacedName{Name: m.Spec.PoolRef}, pool); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("spec.poolRef: ClusterModelPool %q not found", m.Spec.PoolRef)
		}
		return err
	}
	if pool.EffectivePurpose() != modeldockv1alpha1.PoolPurposeTenantManaged {
		return fmt.Errorf("spec.poolRef: ClusterModelPool %q must have purpose TenantManaged", m.Spec.PoolRef)
	}
	if !pool.DeletionTimestamp.IsZero() {
		return fmt.Errorf("spec.poolRef: ClusterModelPool %q is being deleted", m.Spec.PoolRef)
	}
	// S3: Enforce that the Model's namespace is selected by the TenantManaged pool.
	ns := &corev1.Namespace{}
	if err := v.Client.Get(ctx, types.NamespacedName{Name: m.Namespace}, ns); err != nil {
		return fmt.Errorf("lookup namespace %q: %w", m.Namespace, err)
	}
	ok, err := selection.Selects(pool, ns, v.Excluded)
	if err != nil {
		return fmt.Errorf("spec.poolRef: %w", err)
	}
	if !ok {
		return fmt.Errorf("spec.poolRef: ClusterModelPool %q is not available in namespace %q", m.Spec.PoolRef, m.Namespace)
	}
	return nil
}

func (v *ModelValidator) validateBaseModel(ctx context.Context, m *modeldockv1alpha1.Model) (admission.Warnings, error) {
	ref := m.Spec.BaseModelRef
	if ref == nil || m.EffectiveArtifactType() == modeldockv1alpha1.ArtifactTypeFullWeight {
		return nil, nil
	}
	if ref.EffectiveKind() == modeldockv1alpha1.MountKindModel {
		if ref.Name == m.Name {
			return nil, fmt.Errorf("spec.baseModelRef: a model cannot be its own base")
		}
		base := &modeldockv1alpha1.Model{}
		if err := v.Client.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: ref.Name}, base); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, fmt.Errorf("spec.baseModelRef: Model %q not found in namespace %q", ref.Name, m.Namespace)
			}
			return nil, err
		}
		if base.EffectiveArtifactType() != modeldockv1alpha1.ArtifactTypeFullWeight {
			return nil, fmt.Errorf("spec.baseModelRef: Model %q is a %s, not FullWeight", ref.Name, base.EffectiveArtifactType())
		}
		bv, ok := base.FindVersion(ref.Version)
		if !ok {
			return nil, fmt.Errorf("spec.baseModelRef: Model %q has no version %q", ref.Name, ref.Version)
		}
		if !bv.Mountable() {
			return admission.Warnings{fmt.Sprintf("base Model %q version %q is %s", ref.Name, ref.Version, bv.State)}, nil
		}
		return nil, nil
	}

	// Default: reference a ClusterModel.
	base := &modeldockv1alpha1.ClusterModel{}
	if err := v.Client.Get(ctx, types.NamespacedName{Name: ref.Name}, base); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("spec.baseModelRef: ClusterModel %q not found", ref.Name)
		}
		return nil, err
	}
	if base.EffectiveArtifactType() != modeldockv1alpha1.ArtifactTypeFullWeight {
		return nil, fmt.Errorf("spec.baseModelRef: ClusterModel %q is a %s, not FullWeight", ref.Name, base.EffectiveArtifactType())
	}
	bv, ok := base.FindVersion(ref.Version)
	if !ok {
		return nil, fmt.Errorf("spec.baseModelRef: ClusterModel %q has no version %q", ref.Name, ref.Version)
	}
	if !bv.Mountable() {
		return admission.Warnings{fmt.Sprintf("base ClusterModel %q version %q is %s", ref.Name, ref.Version, bv.State)}, nil
	}
	return nil, nil
}
