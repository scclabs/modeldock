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

// Package projector builds shadow PersistentVolumes and claims. It is pure:
// callers decide where the data lives, projector only renders the objects.
package projector

import (
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/naming"
)

// PoolTemplate precomputes the per-pool projection invariants once so
// projecting into N namespaces avoids repeated slice/map allocations.
type PoolTemplate struct {
	PoolName             string
	Purpose              modeldockv1alpha1.PoolPurpose
	ClaimName            string
	Capacity             resource.Quantity
	StorageClassName     string
	MountOptions         []string
	OwnerReferences      []metav1.OwnerReference
	CSI                  *modeldockv1alpha1.CSIPoolSource
	VolumeHandleTemplate string
	NFS                  *modeldockv1alpha1.NFSPoolSource
}

// ForPoolTemplate builds the immutable per-pool projection template.
func ForPoolTemplate(pool *modeldockv1alpha1.ClusterModelPool) PoolTemplate {
	t := PoolTemplate{
		PoolName:         pool.Name,
		Purpose:          pool.EffectivePurpose(),
		ClaimName:        naming.ClaimName(pool.Name),
		Capacity:         pool.Spec.Capacity,
		StorageClassName: pool.EffectiveStorageClassName(),
		MountOptions:     MountOptions(pool.Spec.MountOptions, !pool.Spec.DisableROMountOption),
	}
	if pool.UID != "" {
		t.OwnerReferences = []metav1.OwnerReference{{
			APIVersion:         modeldockv1alpha1.GroupVersion.String(),
			Kind:               "ClusterModelPool",
			Name:               pool.Name,
			UID:                pool.UID,
			BlockOwnerDeletion: new(false),
		}}
	}
	if c := pool.Spec.Source.CSI; c != nil {
		t.CSI = c
		tmpl := c.VolumeHandleTemplate
		if tmpl == "" {
			tmpl = modeldockv1alpha1.DefaultVolumeHandleTemplate
		}
		t.VolumeHandleTemplate = tmpl
	} else if pool.Spec.Source.NFS != nil {
		t.NFS = pool.Spec.Source.NFS
	}
	return t
}

// LabelsFor returns the managed labels map for namespace.
func (t PoolTemplate) LabelsFor(namespace string) map[string]string {
	return map[string]string{
		modeldockv1alpha1.LabelManaged:  modeldockv1alpha1.LabelManagedValue,
		modeldockv1alpha1.LabelPool:     t.PoolName,
		modeldockv1alpha1.LabelTargetNS: namespace,
	}
}

// PersistentVolume builds the shadow PV for namespace from the template.
func (t PoolTemplate) PersistentVolume(namespace string) *corev1.PersistentVolume {
	var src corev1.PersistentVolumeSource
	if t.CSI != nil {
		attrs := copyMap(t.CSI.VolumeAttributes)
		if t.Purpose == modeldockv1alpha1.PoolPurposeTenantManaged && len(attrs) > 0 {
			for k, v := range attrs {
				attrs[k] = naming.VolumeHandle(v, t.PoolName, namespace)
			}
		}
		src.CSI = &corev1.CSIPersistentVolumeSource{
			Driver:               t.CSI.Driver,
			VolumeHandle:         naming.VolumeHandle(t.VolumeHandleTemplate, t.PoolName, namespace),
			ReadOnly:             true,
			FSType:               t.CSI.FSType,
			VolumeAttributes:     attrs,
			NodePublishSecretRef: t.CSI.NodePublishSecretRef.DeepCopy(),
			NodeStageSecretRef:   t.CSI.NodeStageSecretRef.DeepCopy(),
		}
	} else if t.NFS != nil {
		nfsPath := t.NFS.Path
		if t.Purpose == modeldockv1alpha1.PoolPurposeTenantManaged {
			nfsPath = naming.VolumeHandle(nfsPath, t.PoolName, namespace)
		}
		src.NFS = &corev1.NFSVolumeSource{
			Server:   t.NFS.Server,
			Path:     nfsPath,
			ReadOnly: true,
		}
	}
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:            naming.PVName(t.PoolName, namespace),
			Labels:          t.LabelsFor(namespace),
			OwnerReferences: slices.Clone(t.OwnerReferences),
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: t.Capacity},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			StorageClassName:              t.StorageClassName,
			MountOptions:                  slices.Clone(t.MountOptions),
			VolumeMode:                    new(corev1.PersistentVolumeFilesystem),
			ClaimRef: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "PersistentVolumeClaim",
				Namespace:  namespace,
				Name:       t.ClaimName,
			},
			PersistentVolumeSource: src,
		},
	}
}

// PersistentVolumeClaim builds the shadow PVC for namespace from the template.
func (t PoolTemplate) PersistentVolumeClaim(namespace string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:            t.ClaimName,
			Namespace:       namespace,
			Labels:          t.LabelsFor(namespace),
			OwnerReferences: slices.Clone(t.OwnerReferences),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany},
			StorageClassName: new(t.StorageClassName),
			VolumeName:       naming.PVName(t.PoolName, namespace),
			VolumeMode:       new(corev1.PersistentVolumeFilesystem),
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: t.Capacity},
			},
		},
	}
}

// MountOptions de-duplicates options, strips "rw" tokens, and appends "ro" when requested.
func MountOptions(opts []string, readOnly bool) []string {
	out := make([]string, 0, len(opts)+1)
	for _, raw := range opts {
		for o := range strings.SplitSeq(raw, ",") {
			o = strings.TrimSpace(o)
			if o == "" || (o == "rw" && readOnly) || slices.Contains(out, o) {
				continue
			}
			out = append(out, o)
		}
	}
	if readOnly && !slices.Contains(out, "ro") {
		out = append(out, "ro")
	}
	return out
}

func copyMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}
