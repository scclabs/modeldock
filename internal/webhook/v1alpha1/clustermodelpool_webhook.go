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
	"path"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/metrics"
	"github.com/scclabs/modeldock/internal/naming"
)

// SetupClusterModelPoolWebhookWithManager registers the pool validator.
func SetupClusterModelPoolWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &modeldockv1alpha1.ClusterModelPool{}).
		WithValidator(&ClusterModelPoolValidator{}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-modeldock-scclabs-dev-v1alpha1-clustermodelpool,mutating=false,failurePolicy=fail,sideEffects=None,groups=modeldock.scclabs.dev,resources=clustermodelpools,verbs=create;update,versions=v1alpha1,name=vclustermodelpool-v1alpha1.modeldock.scclabs.dev,admissionReviewVersions=v1

// ClusterModelPoolValidator covers the checks CEL cannot express.
type ClusterModelPoolValidator struct{}

// ValidateCreate implements admission.Validator.
func (v *ClusterModelPoolValidator) ValidateCreate(_ context.Context, obj *modeldockv1alpha1.ClusterModelPool) (admission.Warnings, error) {
	start := time.Now()
	err := validatePool(obj)
	recordValidatingMetric("clustermodelpool", start, err)
	return nil, err
}

// ValidateUpdate implements admission.Validator.
func (v *ClusterModelPoolValidator) ValidateUpdate(_ context.Context, _, newObj *modeldockv1alpha1.ClusterModelPool) (admission.Warnings, error) {
	if !newObj.DeletionTimestamp.IsZero() {
		// Let finalizer removal through even if the spec became invalid.
		return nil, nil
	}
	start := time.Now()
	err := validatePool(newObj)
	recordValidatingMetric("clustermodelpool", start, err)
	return nil, err
}

func recordValidatingMetric(name string, start time.Time, err error) {
	metrics.WebhookDurationSeconds.WithLabelValues(name).Observe(time.Since(start).Seconds())
	if err != nil {
		metrics.WebhookRequestsTotal.WithLabelValues(name, "denied", "validation").Inc()
	} else {
		metrics.WebhookRequestsTotal.WithLabelValues(name, "allowed", "ok").Inc()
	}
}

// ValidateDelete implements admission.Validator. Deletion is guarded by the
// pool-protection finalizer instead of the webhook.
func (v *ClusterModelPoolValidator) ValidateDelete(_ context.Context, _ *modeldockv1alpha1.ClusterModelPool) (admission.Warnings, error) {
	return nil, nil
}

func validatePool(p *modeldockv1alpha1.ClusterModelPool) error {
	purpose := p.EffectivePurpose()
	if purpose != modeldockv1alpha1.PoolPurposePublic && purpose != modeldockv1alpha1.PoolPurposeTenantManaged {
		return fmt.Errorf("spec.purpose %q is not supported", p.Spec.Purpose)
	}
	if p.Spec.NamespaceSelector != nil {
		if _, err := metav1.LabelSelectorAsSelector(p.Spec.NamespaceSelector); err != nil {
			return fmt.Errorf("spec.namespaceSelector: %w", err)
		}
	}
	if c := p.Spec.Source.CSI; c != nil {
		if err := validateCSISource(c, purpose); err != nil {
			return err
		}
	}
	if nfs := p.Spec.Source.NFS; nfs != nil {
		if err := validateNFSSource(nfs, purpose); err != nil {
			return err
		}
	}
	for _, raw := range p.Spec.MountOptions {
		if strings.ContainsAny(raw, "\x00\r\n") {
			return fmt.Errorf("spec.mountOptions contains invalid control characters")
		}
		if !p.Spec.DisableROMountOption {
			for tok := range strings.SplitSeq(raw, ",") {
				if strings.TrimSpace(tok) == "rw" {
					return fmt.Errorf("spec.mountOptions cannot include \"rw\" on a read-only pool")
				}
			}
		}
	}
	if p.Spec.Capacity.Sign() <= 0 {
		return fmt.Errorf("spec.capacity must be positive")
	}
	return nil
}

func validateCSISource(c *modeldockv1alpha1.CSIPoolSource, purpose modeldockv1alpha1.PoolPurpose) error {
	if naming.UnknownPlaceholder(c.VolumeHandleTemplate) {
		return fmt.Errorf("spec.source.csi.volumeHandleTemplate %q: only {pool} and {namespace} are supported", c.VolumeHandleTemplate)
	}
	if c.NodePublishSecretRef != nil && (c.NodePublishSecretRef.Name == "" || c.NodePublishSecretRef.Namespace == "") {
		return fmt.Errorf("spec.source.csi.nodePublishSecretRef must specify both name and namespace")
	}
	if c.NodeStageSecretRef != nil && (c.NodeStageSecretRef.Name == "" || c.NodeStageSecretRef.Namespace == "") {
		return fmt.Errorf("spec.source.csi.nodeStageSecretRef must specify both name and namespace")
	}
	if purpose != modeldockv1alpha1.PoolPurposeTenantManaged {
		return nil
	}
	hasNSIsolation := false
	for _, val := range c.VolumeAttributes {
		if naming.UnknownPlaceholder(val) {
			return fmt.Errorf("spec.source.csi.volumeAttributes value %q: only {pool} and {namespace} are supported", val)
		}
		if strings.Contains(val, "{namespace}") {
			hasNSIsolation = true
		}
	}
	if !hasNSIsolation {
		return fmt.Errorf("TenantManaged CSI pool must include {namespace} in at least one spec.source.csi.volumeAttributes value to isolate tenant storage roots")
	}
	return nil
}

func validateNFSSource(nfs *modeldockv1alpha1.NFSPoolSource, purpose modeldockv1alpha1.PoolPurpose) error {
	if strings.TrimSpace(nfs.Server) == "" {
		return fmt.Errorf("spec.source.nfs.server must not be empty")
	}
	if purpose == modeldockv1alpha1.PoolPurposeTenantManaged {
		if !strings.Contains(nfs.Path, "{namespace}") {
			return fmt.Errorf("TenantManaged NFS pool spec.source.nfs.path %q must contain {namespace} to isolate tenant storage roots", nfs.Path)
		}
		if naming.UnknownPlaceholder(nfs.Path) {
			return fmt.Errorf("spec.source.nfs.path %q: only {pool} and {namespace} are supported", nfs.Path)
		}
		rendered := naming.VolumeHandle(nfs.Path, "pool", "ns")
		if !strings.HasPrefix(rendered, "/") || path.Clean(rendered) != rendered || strings.ContainsAny(nfs.Path, "\x00\\") {
			return fmt.Errorf("spec.source.nfs.path %q must be a clean absolute path", nfs.Path)
		}
		return nil
	}
	if nfs.Path == "" || !strings.HasPrefix(nfs.Path, "/") || path.Clean(nfs.Path) != nfs.Path || strings.ContainsAny(nfs.Path, "\x00\\") {
		return fmt.Errorf("spec.source.nfs.path %q must be a clean absolute path", nfs.Path)
	}
	return nil
}
