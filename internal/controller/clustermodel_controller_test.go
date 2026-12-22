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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

var _ = Describe("ClusterModel controller", func() {
	condition := func(name, condType string) func(g Gomega) *metav1.Condition {
		return func(g Gomega) *metav1.Condition {
			m := &modeldockv1alpha1.ClusterModel{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: name}, m)).To(Succeed())
			c := meta.FindStatusCondition(m.Status.Conditions, condType)
			g.Expect(c).NotTo(BeNil())
			return c
		}
	}

	It("tracks the base model of an adapter", func() {
		pool := newPool(uniq("pool"), "modeldock.test/"+uniq("cm"))
		Expect(k8sClient.Create(ctx, pool)).To(Succeed())

		baseName := uniq("base")
		lora := &modeldockv1alpha1.ClusterModel{
			ObjectMeta: metav1.ObjectMeta{Name: uniq("lora")},
			Spec: modeldockv1alpha1.ClusterModelSpec{
				DisplayName: "lora", PoolRef: pool.Name,
				ArtifactType: modeldockv1alpha1.ArtifactTypeLoRAAdapter,
				BaseModelRef: &modeldockv1alpha1.ModelReference{Name: baseName, Version: "v1"},
				Versions:     []modeldockv1alpha1.ModelVersion{{Version: "r1", State: modeldockv1alpha1.VersionStateReady}},
			},
		}
		Expect(k8sClient.Create(ctx, lora)).To(Succeed())

		Eventually(func(g Gomega) {
			c := condition(lora.Name, modeldockv1alpha1.ModelConditionBaseModelResolved)(g)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal("BaseModelNotFound"))
			r := condition(lora.Name, modeldockv1alpha1.ModelConditionReady)(g)
			g.Expect(r.Status).To(Equal(metav1.ConditionFalse))
		}, timeout, interval).Should(Succeed())

		base := &modeldockv1alpha1.ClusterModel{
			ObjectMeta: metav1.ObjectMeta{Name: baseName},
			Spec: modeldockv1alpha1.ClusterModelSpec{
				DisplayName: "base", PoolRef: pool.Name,
				Versions: []modeldockv1alpha1.ModelVersion{{Version: "v1"}},
			},
		}
		Expect(k8sClient.Create(ctx, base)).To(Succeed())
		Eventually(func(g Gomega) {
			c := condition(lora.Name, modeldockv1alpha1.ModelConditionBaseModelResolved)(g)
			g.Expect(c.Reason).To(Equal("BaseVersionNotReady"))
		}, timeout, interval).Should(Succeed())

		Eventually(func() error {
			cur := &modeldockv1alpha1.ClusterModel{}
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(base), cur); err != nil {
				return err
			}
			cur.Spec.Versions[0].State = modeldockv1alpha1.VersionStateReady
			return k8sClient.Update(ctx, cur)
		}, timeout, interval).Should(Succeed())
		Eventually(func(g Gomega) {
			c := condition(lora.Name, modeldockv1alpha1.ModelConditionBaseModelResolved)(g)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			r := condition(lora.Name, modeldockv1alpha1.ModelConditionReady)(g)
			g.Expect(r.Status).To(Equal(metav1.ConditionTrue))
		}, timeout, interval).Should(Succeed())

		c := &metav1.Condition{}
		Eventually(func(g Gomega) {
			c = condition(base.Name, modeldockv1alpha1.ModelConditionBaseModelResolved)(g)
		}, timeout, interval).Should(Succeed())
		Expect(c.Reason).To(Equal("NotApplicable"))

		Expect(k8sClient.Delete(ctx, lora)).To(Succeed())
		Expect(k8sClient.Delete(ctx, base)).To(Succeed())
		Expect(k8sClient.Delete(ctx, pool)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), &modeldockv1alpha1.ClusterModelPool{}))
		}, timeout, interval).Should(BeTrue())
	})
})
