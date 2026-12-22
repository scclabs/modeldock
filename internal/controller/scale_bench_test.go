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
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/projector"
	"github.com/scclabs/modeldock/internal/selection"
)

func benchScheme(b *testing.B) *k8sruntime.Scheme {
	b.Helper()
	s := k8sruntime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	if err := modeldockv1alpha1.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	return s
}

func buildPoolReconcileObjects(nSelected, nUnselected int) (*modeldockv1alpha1.ClusterModelPool, []client.Object) {
	pool := &modeldockv1alpha1.ClusterModelPool{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "public-main",
			UID:        "pool-uid-1",
			Generation: 1,
			Finalizers: []string{modeldockv1alpha1.FinalizerPoolProtection},
		},
		Spec: modeldockv1alpha1.ClusterModelPoolSpec{
			NamespaceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"modeldock.scclabs.dev/enabled": "true"},
			},
			Capacity:     resource.MustParse("100Ti"),
			MountOptions: []string{"vers=3", "nconnect=8"},
			Source: modeldockv1alpha1.PoolVolumeSource{
				CSI: &modeldockv1alpha1.CSIPoolSource{
					Driver:           "nfs.csi.k8s.io",
					VolumeAttributes: map[string]string{"server": "10.0.0.10", "share": "/published"},
				},
			},
		},
	}

	// Pre-populate steady-state projections for all selected namespaces plus
	// unselected namespaces and a second pool's volumes to reflect realistic cluster noise.
	objs := make([]client.Object, 0, 1+nSelected*3+nUnselected+nSelected*2)
	objs = append(objs, pool)

	otherPool := &modeldockv1alpha1.ClusterModelPool{
		ObjectMeta: metav1.ObjectMeta{Name: "other-pool", UID: "pool-uid-2"},
		Spec:       *pool.Spec.DeepCopy(),
	}
	for i := range nSelected {
		nsName := fmt.Sprintf("ws-%05d", i)
		objs = append(objs, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   nsName,
				Labels: map[string]string{"modeldock.scclabs.dev/enabled": "true"},
			},
		})
		proj := projector.ForPoolTemplate(pool)
		pv := proj.PersistentVolume(nsName)
		pvc := proj.PersistentVolumeClaim(nsName)
		pvc.UID = types.UID(fmt.Sprintf("pvc-uid-%05d", i))
		pvc.Status.Phase = corev1.ClaimBound
		pv.Spec.ClaimRef.UID = pvc.UID
		objs = append(objs, pv, pvc)

		// Another pool's volumes in the same namespace (tests index vs full scan).
		op := projector.ForPoolTemplate(otherPool)
		opv := op.PersistentVolume(nsName)
		opvc := op.PersistentVolumeClaim(nsName)
		opvc.UID = types.UID(fmt.Sprintf("other-pvc-uid-%05d", i))
		opvc.Status.Phase = corev1.ClaimBound
		opv.Spec.ClaimRef.UID = opvc.UID
		objs = append(objs, opv, opvc)
	}
	for i := range nUnselected {
		objs = append(objs, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   fmt.Sprintf("unselected-%05d", i),
				Labels: map[string]string{"team": "other"},
			},
		})
	}
	return pool, objs
}

func BenchmarkPoolReconcileSteadyState(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("namespaces=%d", n), func(b *testing.B) {
			s := benchScheme(b)
			pool, objs := buildPoolReconcileObjects(n, n/5)
			cb := fake.NewClientBuilder().
				WithScheme(s).
				WithObjects(objs...).
				WithStatusSubresource(&modeldockv1alpha1.ClusterModelPool{}, &corev1.PersistentVolumeClaim{}, &corev1.PersistentVolume{})
			for _, idx := range FieldIndexes() {
				cb = cb.WithIndex(idx.Obj, idx.Field, idx.Extract)
			}
			c := cb.Build()
			r := &ClusterModelPoolReconciler{
				Client:    c,
				APIReader: c,
				Scheme:    s,
				Recorder:  events.NewFakeRecorder(1024),
				Excluded:  selection.NewExcluded([]string{"kube-system", "kube-public", "kube-node-lease"}),
			}
			ctx := context.Background()
			req := ctrl.Request{NamespacedName: types.NamespacedName{Name: pool.Name}}
			// Warm up status once so steady-state measures no-op reconcile.
			if _, err := r.Reconcile(ctx, req); err != nil {
				b.Fatalf("warmup reconcile: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := r.Reconcile(ctx, req); err != nil {
					b.Fatalf("reconcile: %v", err)
				}
			}
		})
	}
}

// indexedCacheClient models controller-runtime's production cache.Cache
// (backed by client-go tools/cache.Indexer) without fake.Client's JSON
// roundtrip overhead, directly measuring O(1) index lookups vs scans.
type indexedCacheClient struct {
	client.Client
	nsIdx   toolscache.Indexer
	pvIdx   toolscache.Indexer
	pvcIdx  toolscache.Indexer
	poolIdx toolscache.Indexer
}

func newIndexedCacheClient(b *testing.B, s *k8sruntime.Scheme, objs []client.Object) *indexedCacheClient {
	b.Helper()
	poolIndexers := toolscache.Indexers{
		PoolLabelIndex: func(obj any) ([]string, error) {
			if p := obj.(client.Object).GetLabels()[modeldockv1alpha1.LabelPool]; p != "" {
				return []string{p}, nil
			}
			return nil, nil
		},
	}
	ic := &indexedCacheClient{
		Client:  fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&modeldockv1alpha1.ClusterModelPool{}).Build(),
		nsIdx:   toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{}),
		pvIdx:   toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, poolIndexers),
		pvcIdx:  toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, poolIndexers),
		poolIdx: toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{}),
	}
	for _, o := range objs {
		switch v := o.(type) {
		case *corev1.Namespace:
			_, _ = TransformNamespace(v)
			_ = ic.nsIdx.Add(v)
		case *corev1.PersistentVolume:
			_, _ = TransformPersistentVolume(v)
			_ = ic.pvIdx.Add(v)
		case *corev1.PersistentVolumeClaim:
			_, _ = TransformPersistentVolumeClaim(v)
			_ = ic.pvcIdx.Add(v)
		case *modeldockv1alpha1.ClusterModelPool:
			_ = ic.poolIdx.Add(v)
			_ = ic.Create(context.Background(), v.DeepCopy())
		}
	}
	return ic
}

func (ic *indexedCacheClient) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	var idx toolscache.Indexer
	switch obj.(type) {
	case *modeldockv1alpha1.ClusterModelPool:
		idx = ic.poolIdx
	case *corev1.Namespace:
		idx = ic.nsIdx
	case *corev1.PersistentVolume:
		idx = ic.pvIdx
	case *corev1.PersistentVolumeClaim:
		idx = ic.pvcIdx
	default:
		return ic.Client.Get(context.Background(), key, obj)
	}
	k := key.Name
	if key.Namespace != "" {
		k = key.Namespace + "/" + key.Name
	}
	item, exists, err := idx.GetByKey(k)
	if err != nil || !exists {
		return fmt.Errorf("not found: %s", k)
	}
	src := item.(client.Object).DeepCopyObject()
	switch dst := obj.(type) {
	case *modeldockv1alpha1.ClusterModelPool:
		*dst = *src.(*modeldockv1alpha1.ClusterModelPool)
	case *corev1.Namespace:
		*dst = *src.(*corev1.Namespace)
	case *corev1.PersistentVolume:
		*dst = *src.(*corev1.PersistentVolume)
	case *corev1.PersistentVolumeClaim:
		*dst = *src.(*corev1.PersistentVolumeClaim)
	}
	return nil
}

func (ic *indexedCacheClient) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	lo := &client.ListOptions{}
	lo.ApplyOptions(opts)
	switch dst := list.(type) {
	case *corev1.NamespaceList:
		items := ic.nsIdx.List()
		dst.Items = make([]corev1.Namespace, 0, len(items))
		for _, it := range items {
			ns := it.(*corev1.Namespace)
			if lo.LabelSelector == nil || lo.LabelSelector.Matches(labels.Set(ns.Labels)) {
				dst.Items = append(dst.Items, *ns.DeepCopy())
			}
		}
		return nil
	case *corev1.PersistentVolumeClaimList:
		var items []any
		if lo.FieldSelector != nil {
			reqs := lo.FieldSelector.Requirements()
			items, _ = ic.pvcIdx.ByIndex(reqs[0].Field, reqs[0].Value)
		} else {
			items = ic.pvcIdx.List()
		}
		dst.Items = make([]corev1.PersistentVolumeClaim, 0, len(items))
		for _, it := range items {
			dst.Items = append(dst.Items, *it.(*corev1.PersistentVolumeClaim).DeepCopy())
		}
		return nil
	case *corev1.PersistentVolumeList:
		var items []any
		if lo.FieldSelector != nil {
			reqs := lo.FieldSelector.Requirements()
			items, _ = ic.pvIdx.ByIndex(reqs[0].Field, reqs[0].Value)
		} else {
			items = ic.pvIdx.List()
		}
		dst.Items = make([]corev1.PersistentVolume, 0, len(items))
		for _, it := range items {
			dst.Items = append(dst.Items, *it.(*corev1.PersistentVolume).DeepCopy())
		}
		return nil
	default:
		return ic.Client.List(context.Background(), list, opts...)
	}
}

func BenchmarkPoolReconcileIndexedCache(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("namespaces=%d", n), func(b *testing.B) {
			s := benchScheme(b)
			pool, objs := buildPoolReconcileObjects(n, n/5)
			ic := newIndexedCacheClient(b, s, objs)
			r := &ClusterModelPoolReconciler{
				Client:    ic,
				APIReader: ic,
				Scheme:    s,
				Recorder:  events.NewFakeRecorder(1024),
				Excluded:  selection.NewExcluded([]string{"kube-system", "kube-public", "kube-node-lease"}),
			}
			ctx := context.Background()
			req := ctrl.Request{NamespacedName: types.NamespacedName{Name: pool.Name}}
			if _, err := r.Reconcile(ctx, req); err != nil {
				b.Fatalf("warmup reconcile: %v", err)
			}
			// Sync updated status into poolIdx so subsequent reconciles see warm status.
			updated := &modeldockv1alpha1.ClusterModelPool{}
			if err := ic.Client.Get(ctx, req.NamespacedName, updated); err == nil {
				_ = ic.poolIdx.Update(updated)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := r.Reconcile(ctx, req); err != nil {
					b.Fatalf("reconcile: %v", err)
				}
			}
		})
	}
}

func BenchmarkCacheTransformMemory(b *testing.B) {
	const n = 10000
	makeObjects := func(transform bool) []any {
		out := make([]any, 0, n*3)
		for i := range n {
			nsName := fmt.Sprintf("ws-%05d", i)
			lastApplied := fmt.Sprintf(`{"apiVersion":"v1","kind":"Namespace","metadata":{"name":%q,"labels":{"modeldock.scclabs.dev/enabled":"true"},"padding":%q}}`, nsName, strings.Repeat("x", 512))
			ns := &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:        nsName,
					Labels:      map[string]string{"modeldock.scclabs.dev/enabled": "true"},
					Annotations: map[string]string{corev1.LastAppliedConfigAnnotation: lastApplied},
					Finalizers:  []string{"kubernetes"},
					ManagedFields: []metav1.ManagedFieldsEntry{
						{Manager: "kubectl", Operation: metav1.ManagedFieldsOperationApply, APIVersion: "v1"},
					},
				},
				Spec:   corev1.NamespaceSpec{Finalizers: []corev1.FinalizerName{"kubernetes"}},
				Status: corev1.NamespaceStatus{Phase: corev1.NamespaceActive},
			}
			pvcLastApplied := fmt.Sprintf(`{"apiVersion":"v1","kind":"PersistentVolumeClaim","metadata":{"name":"modeldock-pool-pub","namespace":%q},"padding":%q}`, nsName, strings.Repeat("y", 512))
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:          "modeldock-pool-pub",
					Namespace:     nsName,
					Labels:        map[string]string{modeldockv1alpha1.LabelManaged: "true", modeldockv1alpha1.LabelPool: "pub"},
					Annotations:   map[string]string{corev1.LastAppliedConfigAnnotation: pvcLastApplied, "pv.kubernetes.io/bind-completed": "yes"},
					Finalizers:    []string{"kubernetes.io/pvc-protection"},
					ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "modeldock", APIVersion: "v1"}},
				},
				Status: corev1.PersistentVolumeClaimStatus{
					Phase:      corev1.ClaimBound,
					Conditions: []corev1.PersistentVolumeClaimCondition{{Type: corev1.PersistentVolumeClaimResizing, Message: pvcLastApplied}},
				},
			}
			pvLastApplied := fmt.Sprintf(`{"apiVersion":"v1","kind":"PersistentVolume","metadata":{"name":"pv-modeldock-pub-%s"},"padding":%q}`, nsName, strings.Repeat("z", 512))
			pv := &corev1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{
					Name:          fmt.Sprintf("pv-modeldock-pub-%s", nsName),
					Labels:        map[string]string{modeldockv1alpha1.LabelManaged: "true", modeldockv1alpha1.LabelPool: "pub"},
					Annotations:   map[string]string{corev1.LastAppliedConfigAnnotation: pvLastApplied},
					Finalizers:    []string{"kubernetes.io/pv-protection"},
					ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "modeldock", APIVersion: "v1"}},
				},
				Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound, Message: pvLastApplied},
			}
			if transform {
				_, _ = TransformNamespace(ns)
				_, _ = TransformPersistentVolumeClaim(pvc)
				_, _ = TransformPersistentVolume(pv)
			}
			out = append(out, ns, pvc, pv)
		}
		return out
	}

	measureLive := func(transform bool) float64 {
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		objs := makeObjects(transform)
		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		runtime.KeepAlive(objs)
		if after.HeapAlloc <= before.HeapAlloc {
			return 0
		}
		return float64(after.HeapAlloc - before.HeapAlloc)
	}

	b.Run("untransformed", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			objs := makeObjects(false)
			runtime.KeepAlive(objs)
		}
		b.StopTimer()
		b.ReportMetric(measureLive(false), "live-B")
	})
	b.Run("transformed", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			objs := makeObjects(true)
			runtime.KeepAlive(objs)
		}
		b.StopTimer()
		b.ReportMetric(measureLive(true), "live-B")
	})
}

func BenchmarkClusterModelReconcileSteadyState(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("models=%d", n), func(b *testing.B) {
			s := benchScheme(b)
			pool := &modeldockv1alpha1.ClusterModelPool{
				ObjectMeta: metav1.ObjectMeta{Name: "public-main"},
				Spec: modeldockv1alpha1.ClusterModelPoolSpec{
					Purpose:           modeldockv1alpha1.PoolPurposePublic,
					NamespaceSelector: &metav1.LabelSelector{},
					Capacity:          resource.MustParse("100Ti"),
					Source: modeldockv1alpha1.PoolVolumeSource{
						NFS: &modeldockv1alpha1.NFSPoolSource{Server: "10.0.0.10", Path: "/pub"},
					},
				},
			}
			objs := make([]client.Object, 0, n+1)
			objs = append(objs, pool)
			for i := range n {
				m := &modeldockv1alpha1.ClusterModel{
					ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("model-%05d", i), Generation: 1},
					Spec: modeldockv1alpha1.ClusterModelSpec{
						DisplayName:    "Model",
						PoolRef:        pool.Name,
						DefaultVersion: "v1",
						Versions: []modeldockv1alpha1.ModelVersion{
							{
								Version: "v1",
								State:   modeldockv1alpha1.VersionStateReady,
								Digest:  "sha256:0000000000000000000000000000000000000000000000000000000000000000",
								ServingProfile: &modeldockv1alpha1.ServingProfile{
									Architecture:              "Qwen3ForCausalLM",
									ParameterSize:             "32B",
									Precision:                 "BF16",
									SerializationFormat:       "safetensors",
									MinVRAMGiB:                71,
									MaxPositionEmbeddings:     32768,
									RecommendedEngine:         "vllm",
									RecommendedTensorParallel: 2,
								},
							},
						},
					},
				}
				if i > 0 {
					m.Spec.ArtifactType = modeldockv1alpha1.ArtifactTypeLoRAAdapter
					m.Spec.BaseModelRef = &modeldockv1alpha1.ModelReference{Name: "model-00000", Version: "v1"}
				}
				objs = append(objs, m)
			}
			c := fake.NewClientBuilder().
				WithScheme(s).
				WithObjects(objs...).
				WithStatusSubresource(&modeldockv1alpha1.ClusterModel{}).
				Build()
			r := &ClusterModelReconciler{Client: c, Scheme: s}
			ctx := context.Background()
			target := "model-00001"
			req := ctrl.Request{NamespacedName: types.NamespacedName{Name: target}}
			if _, err := r.Reconcile(ctx, req); err != nil {
				b.Fatalf("warmup reconcile: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := r.Reconcile(ctx, req); err != nil {
					b.Fatalf("reconcile: %v", err)
				}
			}
		})
	}
}
