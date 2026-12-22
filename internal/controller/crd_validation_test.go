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
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

var _ = Describe("CRD validation rules", func() {
	expectInvalid := func(err error, msg string) {
		ExpectWithOffset(1, err).To(HaveOccurred())
		ExpectWithOffset(1, err.Error()).To(ContainSubstring(msg))
	}

	// update retries on conflicts caused by the running controllers.
	update := func(obj client.Object, mutate func()) error {
		var err error
		for range 20 {
			if err = k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
				return err
			}
			mutate()
			if err = k8sClient.Update(ctx, obj); !apierrors.IsConflict(err) {
				return err
			}
		}
		return err
	}

	It("limits pool names to 48 characters", func() {
		p := newPool(strings.Repeat("a", 49), "x")
		expectInvalid(k8sClient.Create(ctx, p), "at most 48 characters")
	})

	It("requires exactly one backend", func() {
		p := newPool(uniq("pool"), "x")
		p.Spec.Source.NFS = &modeldockv1alpha1.NFSPoolSource{Server: "s", Path: "/p"}
		expectInvalid(k8sClient.Create(ctx, p), "exactly one of csi or nfs")
	})

	It("requires {namespace} in the volume handle template", func() {
		p := newPool(uniq("pool"), "x")
		p.Spec.Source.CSI.VolumeHandleTemplate = "fixed-handle"
		expectInvalid(k8sClient.Create(ctx, p), "must contain {namespace}")
	})

	It("keeps the source, capacity and storage class immutable", func() {
		p := newPool(uniq("pool"), "x")
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		Expect(*p.Spec.StorageClassName).To(Equal("modeldock-static"))
		Expect(p.Spec.Source.CSI.VolumeHandleTemplate).To(Equal("modeldock-{pool}-{namespace}"))

		cur := &modeldockv1alpha1.ClusterModelPool{ObjectMeta: metav1.ObjectMeta{Name: p.Name}}
		expectInvalid(update(cur, func() { cur.Spec.Source.CSI.Driver = "other.csi" }), "source is immutable")
		expectInvalid(update(cur, func() { cur.Spec.Capacity = resource.MustParse("1Ti") }), "capacity is immutable")
		Expect(update(cur, func() { cur.Spec.MountOptions = []string{"nconnect=8"} })).To(Succeed())
	})

	newModel := func(name string, versions ...modeldockv1alpha1.ModelVersion) *modeldockv1alpha1.ClusterModel {
		return &modeldockv1alpha1.ClusterModel{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: modeldockv1alpha1.ClusterModelSpec{
				DisplayName: "d", PoolRef: "some-pool", Versions: versions,
			},
		}
	}

	It("validates model names and versions", func() {
		expectInvalid(k8sClient.Create(ctx, newModel("Bad.Name", modeldockv1alpha1.ModelVersion{Version: "v1"})), "DNS label")
		expectInvalid(k8sClient.Create(ctx, newModel(uniq("ds"), modeldockv1alpha1.ModelVersion{Version: "current"})), "reserved")
		expectInvalid(k8sClient.Create(ctx, newModel(uniq("ds"), modeldockv1alpha1.ModelVersion{Version: "../x"})), "should match")
		expectInvalid(k8sClient.Create(ctx, newModel(uniq("ds"),
			modeldockv1alpha1.ModelVersion{Version: "v1"}, modeldockv1alpha1.ModelVersion{Version: "v1"})), "Duplicate value")
	})

	It("rejects a defaultVersion that is missing or Preparing", func() {
		d := newModel(uniq("ds"), modeldockv1alpha1.ModelVersion{Version: "v1"})
		d.Spec.DefaultVersion = "v1"
		expectInvalid(k8sClient.Create(ctx, d), "defaultVersion")
		d.Spec.DefaultVersion = "v2"
		expectInvalid(k8sClient.Create(ctx, d), "defaultVersion")
		d.Spec.Versions[0].State = modeldockv1alpha1.VersionStateReady
		d.Spec.DefaultVersion = "v1"
		Expect(k8sClient.Create(ctx, d)).To(Succeed())
		Expect(d.Spec.Versions[0].State).To(Equal(modeldockv1alpha1.VersionStateReady))

		cur := &modeldockv1alpha1.ClusterModel{ObjectMeta: metav1.ObjectMeta{Name: d.Name}}
		expectInvalid(update(cur, func() { cur.Spec.PoolRef = "another" }), "poolRef is immutable")
	})

	It("ties baseModelRef to the artifact type and keeps it immutable", func() {
		ready := modeldockv1alpha1.ModelVersion{Version: "v1", State: modeldockv1alpha1.VersionStateReady}
		full := newModel(uniq("model"), ready)
		full.Spec.BaseModelRef = &modeldockv1alpha1.ModelReference{Name: "base", Version: "v1"}
		expectInvalid(k8sClient.Create(ctx, full), "baseModelRef must be set if and only if")

		lora := newModel(uniq("model"), ready)
		lora.Spec.ArtifactType = modeldockv1alpha1.ArtifactTypeLoRAAdapter
		expectInvalid(k8sClient.Create(ctx, lora), "baseModelRef must be set if and only if")

		lora.Spec.BaseModelRef = &modeldockv1alpha1.ModelReference{Name: "base", Version: "current"}
		expectInvalid(k8sClient.Create(ctx, lora), "reserved")

		lora.Spec.BaseModelRef.Version = "v1"
		Expect(k8sClient.Create(ctx, lora)).To(Succeed())
		Expect(lora.Spec.Category).To(Equal(modeldockv1alpha1.CategoryLLM))

		cur := &modeldockv1alpha1.ClusterModel{ObjectMeta: metav1.ObjectMeta{Name: lora.Name}}
		expectInvalid(update(cur, func() { cur.Spec.BaseModelRef.Version = "v2" }), "baseModelRef is immutable")
		expectInvalid(update(cur, func() { cur.Spec.ArtifactType = modeldockv1alpha1.ArtifactTypeDraftModel }), "artifactType is immutable")
	})

	It("defaults FullWeight and rejects unknown categories and digests", func() {
		m := newModel(uniq("model"), modeldockv1alpha1.ModelVersion{Version: "v1"})
		m.Spec.Category = "Weird"
		expectInvalid(k8sClient.Create(ctx, m), "Unsupported value")

		m.Spec.Category = modeldockv1alpha1.CategoryEmbedding
		m.Spec.Versions[0].Digest = "md5:abc"
		expectInvalid(k8sClient.Create(ctx, m), "should match")

		m.Spec.Versions[0].Digest = ""
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		Expect(m.Spec.ArtifactType).To(Equal(modeldockv1alpha1.ArtifactTypeFullWeight))
	})
})
