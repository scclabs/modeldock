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

package projector

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

func pool(src modeldockv1alpha1.PoolVolumeSource, opts ...string) *modeldockv1alpha1.ClusterModelPool {
	return &modeldockv1alpha1.ClusterModelPool{
		ObjectMeta: metav1.ObjectMeta{Name: "public-main", UID: "uid-1"},
		Spec: modeldockv1alpha1.ClusterModelPoolSpec{
			NamespaceSelector: &metav1.LabelSelector{},
			Capacity:          resource.MustParse("100Ti"),
			MountOptions:      opts,
			Source:            src,
		},
	}
}

func TestCSIProjection(t *testing.T) {
	secret := &corev1.SecretReference{Name: "ro", Namespace: "modeldock-system"}
	tmpl := ForPoolTemplate(pool(modeldockv1alpha1.PoolVolumeSource{CSI: &modeldockv1alpha1.CSIPoolSource{
		Driver:               "csi.juicefs.com",
		VolumeAttributes:     map[string]string{"subdir": "/public/published"},
		NodePublishSecretRef: secret,
	}}, "vers=3", "rw", "vers=3"))

	pv := tmpl.PersistentVolume("ws-alpha")
	if pv.Name != "pv-modeldock-public-main-ws-alpha" {
		t.Fatalf("pv name %q", pv.Name)
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatal("reclaim policy must be Retain")
	}
	if !slices.Equal(pv.Spec.AccessModes, []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany}) {
		t.Fatalf("access modes %v", pv.Spec.AccessModes)
	}
	if !slices.Equal(pv.Spec.MountOptions, []string{"vers=3", "ro"}) {
		t.Fatalf("mount options %v", pv.Spec.MountOptions)
	}
	if pv.Spec.StorageClassName != modeldockv1alpha1.DefaultStorageClassName {
		t.Fatalf("storage class %q", pv.Spec.StorageClassName)
	}
	csi := pv.Spec.CSI
	if csi == nil || !csi.ReadOnly || csi.VolumeHandle != "modeldock-public-main-ws-alpha" {
		t.Fatalf("csi %+v", csi)
	}
	if csi.NodePublishSecretRef == nil || csi.NodePublishSecretRef.Name != "ro" || csi.VolumeAttributes["subdir"] != "/public/published" {
		t.Fatalf("csi attributes not copied: %+v", csi)
	}
	ref := pv.Spec.ClaimRef
	if ref == nil || ref.Namespace != "ws-alpha" || ref.Name != "modeldock-pool-public-main" || ref.UID != "" {
		t.Fatalf("claimRef %+v", ref)
	}

	pvc := tmpl.PersistentVolumeClaim("ws-alpha")
	if pvc.Spec.VolumeName != pv.Name || pvc.Spec.StorageClassName == nil ||
		*pvc.Spec.StorageClassName != modeldockv1alpha1.DefaultStorageClassName {
		t.Fatalf("pvc spec %+v", pvc.Spec)
	}
	if pvc.Labels[modeldockv1alpha1.LabelManaged] != "true" || pvc.Labels[modeldockv1alpha1.LabelTargetNS] != "ws-alpha" {
		t.Fatalf("labels %v", pvc.Labels)
	}
	if len(pvc.OwnerReferences) != 1 || pvc.OwnerReferences[0].Kind != "ClusterModelPool" {
		t.Fatalf("owner refs %v", pvc.OwnerReferences)
	}
}

func TestCSIProjectionUniquePerNamespace(t *testing.T) {
	src := modeldockv1alpha1.PoolVolumeSource{CSI: &modeldockv1alpha1.CSIPoolSource{
		Driver: "nfs.csi.k8s.io", VolumeHandleTemplate: "srv#share#{pool}#{namespace}",
	}}
	tmpl := ForPoolTemplate(pool(src))
	a := tmpl.PersistentVolume("a").Spec.CSI.VolumeHandle
	b := tmpl.PersistentVolume("b").Spec.CSI.VolumeHandle
	if a == b || a != "srv#share#public-main#a" {
		t.Fatalf("handles %q %q", a, b)
	}
}

func TestNFSProjection(t *testing.T) {
	p := pool(modeldockv1alpha1.PoolVolumeSource{NFS: &modeldockv1alpha1.NFSPoolSource{Server: "10.0.0.1", Path: "/pub"}})
	p.Spec.DisableROMountOption = true
	pv := ForPoolTemplate(p).PersistentVolume("ns")
	if pv.Spec.NFS == nil || !pv.Spec.NFS.ReadOnly || pv.Spec.NFS.Path != "/pub" {
		t.Fatalf("nfs %+v", pv.Spec.NFS)
	}
	if len(pv.Spec.MountOptions) != 0 {
		t.Fatalf("ro must not be added when disabled: %v", pv.Spec.MountOptions)
	}
}

func TestTenantManagedIsolation(t *testing.T) {
	p := pool(modeldockv1alpha1.PoolVolumeSource{CSI: &modeldockv1alpha1.CSIPoolSource{
		Driver:           "nfs.csi.k8s.io",
		VolumeAttributes: map[string]string{"share": "/tenants/{namespace}/published"},
	}})
	p.Spec.Purpose = modeldockv1alpha1.PoolPurposeTenantManaged
	tmpl := ForPoolTemplate(p)
	if got := tmpl.PersistentVolume("ns-a").Spec.CSI.VolumeAttributes["share"]; got != "/tenants/ns-a/published" {
		t.Fatalf("unexpected rendered share: %q", got)
	}
}
