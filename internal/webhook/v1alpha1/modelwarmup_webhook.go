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

// SetupModelWarmupWebhookWithManager registers the ModelWarmup validator.
func SetupModelWarmupWebhookWithManager(mgr ctrl.Manager, excluded selection.Excluded) error {
	return ctrl.NewWebhookManagedBy(mgr, &modeldockv1alpha1.ModelWarmup{}).
		WithValidator(&ModelWarmupValidator{Client: mgr.GetClient(), Excluded: excluded}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-modeldock-scclabs-dev-v1alpha1-modelwarmup,mutating=false,failurePolicy=fail,sideEffects=None,groups=modeldock.scclabs.dev,resources=modelwarmups,verbs=create;update,versions=v1alpha1,name=vmodelwarmup-v1alpha1.modeldock.scclabs.dev,admissionReviewVersions=v1

// ModelWarmupValidator validates ModelWarmup specs before Jobs are scheduled across nodes.
type ModelWarmupValidator struct {
	Client   client.Reader
	Excluded selection.Excluded
}

// ValidateCreate implements admission.Validator.
func (v *ModelWarmupValidator) ValidateCreate(ctx context.Context, obj *modeldockv1alpha1.ModelWarmup) (admission.Warnings, error) {
	start := time.Now()
	err := v.validate(ctx, obj)
	recordValidatingMetric("modelwarmup", start, err)
	return nil, err
}

// ValidateUpdate implements admission.Validator.
func (v *ModelWarmupValidator) ValidateUpdate(ctx context.Context, _, newObj *modeldockv1alpha1.ModelWarmup) (admission.Warnings, error) {
	if !newObj.DeletionTimestamp.IsZero() {
		return nil, nil
	}
	start := time.Now()
	err := v.validate(ctx, newObj)
	recordValidatingMetric("modelwarmup", start, err)
	return nil, err
}

// ValidateDelete implements admission.Validator.
func (v *ModelWarmupValidator) ValidateDelete(_ context.Context, _ *modeldockv1alpha1.ModelWarmup) (admission.Warnings, error) {
	return nil, nil
}

func (v *ModelWarmupValidator) validate(ctx context.Context, obj *modeldockv1alpha1.ModelWarmup) error {
	if obj.Spec.Mode == modeldockv1alpha1.WarmupModeCustomCommand && len(obj.Spec.Command) == 0 {
		return fmt.Errorf("spec.command is required when spec.mode is CustomCommand")
	}
	cm := &modeldockv1alpha1.ClusterModel{}
	if err := v.Client.Get(ctx, types.NamespacedName{Name: obj.Spec.ModelRef.Name}, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("spec.modelRef: ClusterModel %q not found", obj.Spec.ModelRef.Name)
		}
		return err
	}
	ver, ok := cm.FindVersion(obj.Spec.ModelRef.Version)
	if !ok {
		return fmt.Errorf("spec.modelRef: ClusterModel %q has no version %q", cm.Name, obj.Spec.ModelRef.Version)
	}
	if !ver.Mountable() {
		return fmt.Errorf("spec.modelRef: ClusterModel %q version %q is %s and cannot be warmed up", cm.Name, obj.Spec.ModelRef.Version, ver.State)
	}
	pool := &modeldockv1alpha1.ClusterModelPool{}
	if err := v.Client.Get(ctx, types.NamespacedName{Name: cm.Spec.PoolRef}, pool); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("ClusterModelPool %q not found", cm.Spec.PoolRef)
		}
		return err
	}
	ns := &corev1.Namespace{}
	if err := v.Client.Get(ctx, types.NamespacedName{Name: obj.Spec.Namespace}, ns); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("spec.namespace %q not found", obj.Spec.Namespace)
		}
		return err
	}
	selected, err := selection.Selects(pool, ns, v.Excluded)
	if err != nil {
		return err
	}
	if !selected {
		return fmt.Errorf("spec.namespace %q is not selected by ClusterModelPool %q", obj.Spec.Namespace, pool.Name)
	}
	return nil
}
