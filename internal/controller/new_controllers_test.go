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
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := modeldockv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestModelReconciler(t *testing.T) {
	ctx := context.Background()
	s := newTestScheme(t)
	pool := &modeldockv1alpha1.ClusterModelPool{
		ObjectMeta: metav1.ObjectMeta{Name: "tm-pool"},
		Spec: modeldockv1alpha1.ClusterModelPoolSpec{
			Purpose:           modeldockv1alpha1.PoolPurposeTenantManaged,
			Capacity:          resource.MustParse("10Gi"),
			NamespaceSelector: &metav1.LabelSelector{},
			Source: modeldockv1alpha1.PoolVolumeSource{
				NFS: &modeldockv1alpha1.NFSPoolSource{Server: "10.0.0.1", Path: "/tenants/{namespace}/published"},
			},
		},
	}
	nm := &modeldockv1alpha1.Model{
		ObjectMeta: metav1.ObjectMeta{Name: "priv-llm", Namespace: "ws-a"},
		Spec: modeldockv1alpha1.ModelSpec{
			DisplayName:    "Private LLM",
			PoolRef:        "tm-pool",
			DefaultVersion: "v1",
			Versions:       []modeldockv1alpha1.ModelVersion{{Version: "v1", State: modeldockv1alpha1.VersionStateReady}},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "serving-0",
			Namespace: "ws-a",
			Labels:    map[string]string{modeldockv1alpha1.LabelHasMounts: modeldockv1alpha1.LabelManagedValue},
			Annotations: map[string]string{
				modeldockv1alpha1.AnnotationResolved: `[{"kind":"Model","name":"priv-llm","version":"v1","pool":"tm-pool","mountPath":"/models/priv"}]`,
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(pool, nm, pod).
		WithStatusSubresource(nm).
		Build()

	r := &ModelReconciler{Client: cl, Scheme: s}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ws-a", Name: "priv-llm"}}); err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	got := &modeldockv1alpha1.Model{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ws-a", Name: "priv-llm"}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.ReadyVersions != 1 {
		t.Fatalf("ReadyVersions=%d, want 1", got.Status.ReadyVersions)
	}
	if !meta.IsStatusConditionTrue(got.Status.Conditions, modeldockv1alpha1.ModelConditionReady) {
		t.Fatalf("expected Ready=True, got %+v", got.Status.Conditions)
	}
	if len(got.Status.VersionUsage) != 1 || got.Status.VersionUsage[0].ActivePods != 1 {
		t.Fatalf("expected VersionUsage[v1]=1, got %+v", got.Status.VersionUsage)
	}
}

func TestModelSyncJobReconciler(t *testing.T) {
	ctx := context.Background()
	s := newTestScheme(t)
	pool := &modeldockv1alpha1.ClusterModelPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pub-pool"},
		Spec: modeldockv1alpha1.ClusterModelPoolSpec{
			Capacity:          resource.MustParse("10Gi"),
			NamespaceSelector: &metav1.LabelSelector{},
			Source: modeldockv1alpha1.PoolVolumeSource{
				NFS: &modeldockv1alpha1.NFSPoolSource{Server: "10.0.0.1", Path: "/pub/published"},
			},
		},
	}
	sj := &modeldockv1alpha1.ModelSyncJob{
		ObjectMeta: metav1.ObjectMeta{Name: "sync-qwen", Namespace: "modeldock-system"},
		Spec: modeldockv1alpha1.ModelSyncJobSpec{
			PoolRef:    "pub-pool",
			ModelName:  "qwen-test",
			Version:    "v1",
			SetDefault: true,
			Source: modeldockv1alpha1.SyncSourceSpec{
				Provider: modeldockv1alpha1.SyncProviderS3,
				Bucket:   "models",
				Prefix:   "qwen-test/v1",
				Endpoint: "http://minio:9000",
			},
			RWVolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "store"},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(pool, sj).
		WithStatusSubresource(sj).
		Build()

	r := &ModelSyncJobReconciler{Client: cl, Scheme: s, DefaultImage: "ghcr.io/scclabs/modeldock:test"}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "modeldock-system", Name: "sync-qwen"}}); err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}

	// ClusterModel and batch/v1 Job should have been created.
	cm := &modeldockv1alpha1.ClusterModel{}
	if err := cl.Get(ctx, types.NamespacedName{Name: "qwen-test"}, cm); err != nil {
		t.Fatalf("expected ClusterModel to be auto-created: %v", err)
	}
	job := &batchv1.Job{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "modeldock-system", Name: "msync-sync-qwen"}, job); err != nil {
		t.Fatalf("expected batch Job to be created: %v", err)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != defaultSyncJobBackoffLimit {
		t.Fatalf("BackoffLimit=%v, want %d", job.Spec.BackoffLimit, defaultSyncJobBackoffLimit)
	}

	// Simulate Job completion and reconcile again.
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	if err := cl.Status().Update(ctx, job); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "modeldock-system", Name: "sync-qwen"}}); err != nil {
		t.Fatalf("second Reconcile failed: %v", err)
	}
	got := &modeldockv1alpha1.ModelSyncJob{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "modeldock-system", Name: "sync-qwen"}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != modeldockv1alpha1.SyncPhaseSucceeded {
		t.Fatalf("Phase=%s, want Succeeded", got.Status.Phase)
	}
}

func TestModelWarmupReconciler(t *testing.T) {
	ctx := context.Background()
	s := newTestScheme(t)
	cm := &modeldockv1alpha1.ClusterModel{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen-warm"},
		Spec: modeldockv1alpha1.ClusterModelSpec{
			DisplayName:    "Qwen Warm",
			PoolRef:        "pub-pool",
			DefaultVersion: "v1",
			Versions:       []modeldockv1alpha1.ModelVersion{{Version: "v1", State: modeldockv1alpha1.VersionStateReady}},
		},
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-1", Labels: map[string]string{"gpu": "true"}},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	wu := &modeldockv1alpha1.ModelWarmup{
		ObjectMeta: metav1.ObjectMeta{Name: "wu-qwen"},
		Spec: modeldockv1alpha1.ModelWarmupSpec{
			ModelRef:     modeldockv1alpha1.ModelReference{Name: "qwen-warm", Version: "v1"},
			NodeSelector: map[string]string{"gpu": "true"},
			Namespace:    "ws-a",
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(cm, node, wu).
		WithStatusSubresource(wu).
		Build()

	r := &ModelWarmupReconciler{Client: cl, Scheme: s, DefaultImage: "ghcr.io/scclabs/modeldock:test"}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "wu-qwen"}}); err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	jobName := warmupJobName("wu-qwen", "gpu-node-1")
	job := &batchv1.Job{}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ws-a", Name: jobName}, job); err != nil {
		t.Fatalf("expected warmup Job %s: %v", jobName, err)
	}

	// Simulate warmup Job completion -> node should be labeled & phase Completed.
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	if err := cl.Status().Update(ctx, job); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "wu-qwen"}}); err != nil {
		t.Fatalf("second Reconcile failed: %v", err)
	}
	gotWU := &modeldockv1alpha1.ModelWarmup{}
	if err := cl.Get(ctx, types.NamespacedName{Name: "wu-qwen"}, gotWU); err != nil {
		t.Fatal(err)
	}
	if gotWU.Status.Phase != modeldockv1alpha1.WarmupPhaseCompleted || gotWU.Status.WarmedNodes != 1 {
		t.Fatalf("unexpected warmup status: %+v", gotWU.Status)
	}
	gotNode := &corev1.Node{}
	if err := cl.Get(ctx, types.NamespacedName{Name: "gpu-node-1"}, gotNode); err != nil {
		t.Fatal(err)
	}
	if gotNode.Labels[gotWU.Status.NodeLabelKey] != modeldockv1alpha1.LabelManagedValue {
		t.Fatalf("expected node label %s=true, got %+v", gotWU.Status.NodeLabelKey, gotNode.Labels)
	}
}
