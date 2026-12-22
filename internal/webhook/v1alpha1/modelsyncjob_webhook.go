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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

// SetupModelSyncJobWebhookWithManager registers the ModelSyncJob validator.
func SetupModelSyncJobWebhookWithManager(mgr ctrl.Manager, syncNamespace string) error {
	return ctrl.NewWebhookManagedBy(mgr, &modeldockv1alpha1.ModelSyncJob{}).
		WithValidator(&ModelSyncJobValidator{Client: mgr.GetClient(), SyncNamespace: syncNamespace}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-modeldock-scclabs-dev-v1alpha1-modelsyncjob,mutating=false,failurePolicy=fail,sideEffects=None,groups=modeldock.scclabs.dev,resources=modelsyncjobs,verbs=create;update,versions=v1alpha1,name=vmodelsyncjob-v1alpha1.modeldock.scclabs.dev,admissionReviewVersions=v1

// ModelSyncJobValidator validates ModelSyncJob specs.
type ModelSyncJobValidator struct {
	Client        client.Reader
	SyncNamespace string
}

// ValidateCreate implements admission.Validator.
func (v *ModelSyncJobValidator) ValidateCreate(ctx context.Context, obj *modeldockv1alpha1.ModelSyncJob) (admission.Warnings, error) {
	start := time.Now()
	err := v.validate(ctx, obj)
	recordValidatingMetric("modelsyncjob", start, err)
	return nil, err
}

// ValidateUpdate implements admission.Validator.
func (v *ModelSyncJobValidator) ValidateUpdate(ctx context.Context, _, newObj *modeldockv1alpha1.ModelSyncJob) (admission.Warnings, error) {
	if !newObj.DeletionTimestamp.IsZero() {
		return nil, nil
	}
	start := time.Now()
	err := v.validate(ctx, newObj)
	recordValidatingMetric("modelsyncjob", start, err)
	return nil, err
}

// ValidateDelete implements admission.Validator.
func (v *ModelSyncJobValidator) ValidateDelete(_ context.Context, _ *modeldockv1alpha1.ModelSyncJob) (admission.Warnings, error) {
	return nil, nil
}

func (v *ModelSyncJobValidator) validate(ctx context.Context, obj *modeldockv1alpha1.ModelSyncJob) error {
	// S1: Restrict ModelSyncJob to the configured admin namespace.
	if v.SyncNamespace != "" && obj.Namespace != v.SyncNamespace {
		return fmt.Errorf("ModelSyncJob is only allowed in namespace %q", v.SyncNamespace)
	}
	// S1: Only allow safe shared-storage volume sources (forbid hostPath, emptyDir, secret, etc.).
	vol := obj.Spec.RWVolumeSource
	allowedCount := 0
	if vol.PersistentVolumeClaim != nil {
		allowedCount++
	}
	if vol.NFS != nil {
		allowedCount++
	}
	if vol.CSI != nil {
		allowedCount++
	}
	if allowedCount != 1 || vol.HostPath != nil || vol.EmptyDir != nil || vol.Secret != nil || vol.ConfigMap != nil {
		return fmt.Errorf("spec.rwVolumeSource must set exactly one of persistentVolumeClaim, nfs, or csi (hostPath and other sources are forbidden)")
	}
	pool := &modeldockv1alpha1.ClusterModelPool{}
	if err := v.Client.Get(ctx, types.NamespacedName{Name: obj.Spec.PoolRef}, pool); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("spec.poolRef: ClusterModelPool %q not found", obj.Spec.PoolRef)
		}
		return err
	}
	if !pool.DeletionTimestamp.IsZero() {
		return fmt.Errorf("spec.poolRef: ClusterModelPool %q is being deleted", obj.Spec.PoolRef)
	}
	// B2: If target ClusterModel already exists, poolRef must match.
	cm := &modeldockv1alpha1.ClusterModel{}
	if err := v.Client.Get(ctx, types.NamespacedName{Name: obj.Spec.ModelName}, cm); err == nil {
		if cm.Spec.PoolRef != obj.Spec.PoolRef {
			return fmt.Errorf("spec.poolRef %q does not match existing ClusterModel %q poolRef %q",
				obj.Spec.PoolRef, cm.Name, cm.Spec.PoolRef)
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	switch obj.Spec.Source.Provider {
	case modeldockv1alpha1.SyncProviderS3:
		if obj.Spec.Source.Bucket == "" {
			return fmt.Errorf("spec.source.bucket is required when provider is S3")
		}
	case modeldockv1alpha1.SyncProviderHuggingFace, modeldockv1alpha1.SyncProviderModelScope, modeldockv1alpha1.SyncProviderOCI:
		if obj.Spec.Source.RepoID == "" {
			return fmt.Errorf("spec.source.repoID is required when provider is %s", obj.Spec.Source.Provider)
		}
	default:
		return fmt.Errorf("spec.source.provider %q is not supported", obj.Spec.Source.Provider)
	}
	return nil
}
