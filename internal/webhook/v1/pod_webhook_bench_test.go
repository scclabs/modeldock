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

package v1

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/selection"
)

func webhookBenchScheme(b *testing.B) *runtime.Scheme {
	b.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	if err := modeldockv1alpha1.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	return s
}

func BenchmarkPodMutatorHandle(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("models=%d", n), func(b *testing.B) {
			s := webhookBenchScheme(b)
			objs := make([]client.Object, 0, n+2)
			objs = append(objs,
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
					Name:   "ws-tenant",
					Labels: map[string]string{"modeldock.scclabs.dev/enabled": "true"},
				}},
				&modeldockv1alpha1.ClusterModelPool{
					ObjectMeta: metav1.ObjectMeta{Name: "pub"},
					Spec: modeldockv1alpha1.ClusterModelPoolSpec{
						NamespaceSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"modeldock.scclabs.dev/enabled": "true"},
						},
						Capacity: resource.MustParse("100Ti"),
						Source: modeldockv1alpha1.PoolVolumeSource{
							NFS: &modeldockv1alpha1.NFSPoolSource{Server: "10.0.0.10", Path: "/pub"},
						},
					},
				},
			)
			for i := range n {
				objs = append(objs, &modeldockv1alpha1.ClusterModel{
					ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("model-%05d", i)},
					Spec: modeldockv1alpha1.ClusterModelSpec{
						DisplayName:    "m",
						PoolRef:        "pub",
						DefaultVersion: "v1",
						Versions: []modeldockv1alpha1.ModelVersion{
							{Version: "v1", State: modeldockv1alpha1.VersionStateReady},
						},
					},
				})
			}

			c := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()
			mut := &PodMutator{
				Client:   c,
				Decoder:  admission.NewDecoder(s),
				Excluded: selection.NewExcluded([]string{"kube-system"}),
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "pod-0",
					Namespace: "ws-tenant",
					Annotations: map[string]string{
						modeldockv1alpha1.AnnotationMounts: `[{"name":"model-00000","version":"v1","mountPath":"/models/base"}]`,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "main", Image: "busybox"}},
				},
			}
			raw, err := json.Marshal(pod)
			if err != nil {
				b.Fatal(err)
			}
			req := admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Namespace: "ws-tenant",
					Operation: admissionv1.Create,
					Object:    runtime.RawExtension{Raw: raw},
				},
			}

			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				resp := mut.Handle(ctx, req)
				if !resp.Allowed {
					b.Fatalf("expected allowed, got %v", resp.Result)
				}
			}
		})
	}
}

func BenchmarkPodMutatorWildcardPools(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("pools=%d", n), func(b *testing.B) {
			s := webhookBenchScheme(b)
			objs := make([]client.Object, 0, n+1)
			objs = append(objs, &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "ws-tenant",
					Labels: map[string]string{"modeldock.scclabs.dev/enabled": "true"},
				},
			})
			for i := range n {
				// 10% selected pools, 90% unselected pools.
				labelVal := "false"
				if i%10 == 0 {
					labelVal = "true"
				}
				objs = append(objs, &modeldockv1alpha1.ClusterModelPool{
					ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pool-%05d", i)},
					Spec: modeldockv1alpha1.ClusterModelPoolSpec{
						NamespaceSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"modeldock.scclabs.dev/enabled": labelVal},
						},
						Capacity: resource.MustParse("10Ti"),
						Source: modeldockv1alpha1.PoolVolumeSource{
							NFS: &modeldockv1alpha1.NFSPoolSource{Server: "10.0.0.10", Path: "/pub"},
						},
					},
				})
			}
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()
			mut := &PodMutator{
				Client:   c,
				Decoder:  admission.NewDecoder(s),
				Excluded: selection.NewExcluded([]string{"kube-system"}),
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "pod-0",
					Namespace: "ws-tenant",
					Annotations: map[string]string{
						modeldockv1alpha1.AnnotationMounts: `[{"pool":"*","mountPath":"/models"}]`,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "main", Image: "busybox"}},
				},
			}
			raw, err := json.Marshal(pod)
			if err != nil {
				b.Fatal(err)
			}
			req := admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Namespace: "ws-tenant",
					Operation: admissionv1.Create,
					Object:    runtime.RawExtension{Raw: raw},
				},
			}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				resp := mut.Handle(ctx, req)
				if !resp.Allowed {
					b.Fatalf("expected allowed, got %v", resp.Result)
				}
			}
		})
	}
}

type poolCacheReader struct {
	client.Reader
	pools []modeldockv1alpha1.ClusterModelPool
	ns    *corev1.Namespace
}

func (r *poolCacheReader) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	if ns, ok := obj.(*corev1.Namespace); ok && key.Name == r.ns.Name {
		*ns = *r.ns.DeepCopy()
		return nil
	}
	return fmt.Errorf("not found: %s", key.Name)
}

func (r *poolCacheReader) List(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
	if pl, ok := list.(*modeldockv1alpha1.ClusterModelPoolList); ok {
		pl.Items = make([]modeldockv1alpha1.ClusterModelPool, len(r.pools))
		for i := range r.pools {
			pl.Items[i] = *r.pools[i].DeepCopy()
		}
		return nil
	}
	return nil
}

func BenchmarkPodMutatorWildcardPoolsIndexedCache(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("pools=%d", n), func(b *testing.B) {
			s := webhookBenchScheme(b)
			pools := make([]modeldockv1alpha1.ClusterModelPool, n)
			for i := range n {
				labelVal := "false"
				if i%10 == 0 {
					labelVal = "true"
				}
				pools[i] = modeldockv1alpha1.ClusterModelPool{
					ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pool-%05d", i)},
					Spec: modeldockv1alpha1.ClusterModelPoolSpec{
						NamespaceSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"modeldock.scclabs.dev/enabled": labelVal},
						},
						Capacity: resource.MustParse("10Ti"),
						Source: modeldockv1alpha1.PoolVolumeSource{
							NFS: &modeldockv1alpha1.NFSPoolSource{Server: "10.0.0.10", Path: "/pub"},
						},
					},
				}
			}
			mut := &PodMutator{
				Client: &poolCacheReader{
					pools: pools,
					ns: &corev1.Namespace{
						ObjectMeta: metav1.ObjectMeta{
							Name:   "ws-tenant",
							Labels: map[string]string{"modeldock.scclabs.dev/enabled": "true"},
						},
					},
				},
				Decoder:  admission.NewDecoder(s),
				Excluded: selection.NewExcluded([]string{"kube-system"}),
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "pod-0",
					Namespace: "ws-tenant",
					Annotations: map[string]string{
						modeldockv1alpha1.AnnotationMounts: `[{"pool":"*","mountPath":"/models"}]`,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "main", Image: "busybox"}},
				},
			}
			raw, err := json.Marshal(pod)
			if err != nil {
				b.Fatal(err)
			}
			req := admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Namespace: "ws-tenant",
					Operation: admissionv1.Create,
					Object:    runtime.RawExtension{Raw: raw},
				},
			}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				resp := mut.Handle(ctx, req)
				if !resp.Allowed {
					b.Fatalf("expected allowed, got %v", resp.Result)
				}
			}
		})
	}
}
