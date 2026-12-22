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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

func TestUsageTrackerIncrementalAndZeroReset(t *testing.T) {
	ut := NewUsageTracker()
	p1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			UID:       "uid-1",
			Namespace: "ws-a",
			Name:      "pod-1",
			Annotations: map[string]string{
				modeldockv1alpha1.AnnotationResolved: `[{"kind":"ClusterModel","name":"qwen","version":"v1","pool":"pub","mountPath":"/m"}]`,
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if changed := ut.ObservePod(p1); len(changed) != 1 {
		t.Fatalf("expected 1 changed model, got %d", len(changed))
	}
	// Observing same active pod again is a no-op (O(1) idempotent).
	if changed := ut.ObservePod(p1); len(changed) != 0 {
		t.Fatalf("expected 0 changed on duplicate active observe, got %d", len(changed))
	}
	got := ut.Get(modeldockv1alpha1.MountKindClusterModel, "", "qwen")
	if len(got) != 1 || got[0].ActivePods != 1 {
		t.Fatalf("expected ActivePods=1, got %+v", got)
	}
	// Transition pod to Succeeded -> count drops to 0.
	p1.Status.Phase = corev1.PodSucceeded
	if changed := ut.ObservePod(p1); len(changed) != 1 {
		t.Fatalf("expected 1 changed model on completion, got %d", len(changed))
	}
	if got := ut.Get(modeldockv1alpha1.MountKindClusterModel, "", "qwen"); len(got) != 0 {
		t.Fatalf("expected empty usage after pod exit, got %+v", got)
	}
}

func TestTransformNodeAndJob(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "gpu-1",
			Labels:      map[string]string{"gpu": "h100"},
			Annotations: map[string]string{"huge": "data"},
		},
		Spec: corev1.NodeSpec{Unschedulable: false, PodCIDR: "10.0.0.0/24"},
		Status: corev1.NodeStatus{
			Images: []corev1.ContainerImage{{Names: []string{"img1", "img2"}, SizeBytes: 12345}},
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse},
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
		},
	}
	out, err := TransformNode(node)
	if err != nil {
		t.Fatal(err)
	}
	trimmed := out.(*corev1.Node)
	if len(trimmed.Status.Images) != 0 || trimmed.Annotations != nil || len(trimmed.Status.Conditions) != 1 || trimmed.Status.Conditions[0].Type != corev1.NodeReady {
		t.Fatalf("TransformNode did not strip properly: %+v", trimmed)
	}

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "j1", Namespace: "ns", Annotations: map[string]string{"a": "b"}},
		Spec:       batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{NodeName: "gpu-1"}}},
		Status:     batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}},
	}
	jout, err := TransformJob(job)
	if err != nil {
		t.Fatal(err)
	}
	tjob := jout.(*batchv1.Job)
	if tjob.Annotations != nil || tjob.Spec.Template.Spec.NodeName != "" || len(tjob.Status.Conditions) != 1 {
		t.Fatalf("TransformJob did not strip properly: %+v", tjob)
	}
}

func TestModelSyncJobSecurityAndPoolMismatch(t *testing.T) {
	ctx := context.Background()
	s := newTestScheme(t)
	pool := &modeldockv1alpha1.ClusterModelPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pub-a"},
		Spec: modeldockv1alpha1.ClusterModelPoolSpec{
			Capacity:          resource.MustParse("10Gi"),
			NamespaceSelector: &metav1.LabelSelector{},
			Source: modeldockv1alpha1.PoolVolumeSource{
				NFS: &modeldockv1alpha1.NFSPoolSource{Server: "10.0.0.1", Path: "/pub"},
			},
		},
	}
	existingCM := &modeldockv1alpha1.ClusterModel{
		ObjectMeta: metav1.ObjectMeta{Name: "m-other-pool"},
		Spec: modeldockv1alpha1.ClusterModelSpec{
			DisplayName: "Other",
			PoolRef:     "pub-b",
			Versions:    []modeldockv1alpha1.ModelVersion{{Version: "v1", State: modeldockv1alpha1.VersionStatePreparing}},
		},
	}
	sjForbiddenNS := &modeldockv1alpha1.ModelSyncJob{
		ObjectMeta: metav1.ObjectMeta{Name: "sj-bad-ns", Namespace: "tenant-ns"},
		Spec: modeldockv1alpha1.ModelSyncJobSpec{
			PoolRef: "pub-a", ModelName: "m1", Version: "v1",
			Source:         modeldockv1alpha1.SyncSourceSpec{Provider: modeldockv1alpha1.SyncProviderS3, Bucket: "b"},
			RWVolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "p"}},
		},
	}
	sjMismatch := &modeldockv1alpha1.ModelSyncJob{
		ObjectMeta: metav1.ObjectMeta{Name: "sj-mismatch", Namespace: "modeldock-system"},
		Spec: modeldockv1alpha1.ModelSyncJobSpec{
			PoolRef: "pub-a", ModelName: "m-other-pool", Version: "v2",
			Source:         modeldockv1alpha1.SyncSourceSpec{Provider: modeldockv1alpha1.SyncProviderS3, Bucket: "b"},
			RWVolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "p"}},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(pool, existingCM, sjForbiddenNS, sjMismatch).
		WithStatusSubresource(sjForbiddenNS, sjMismatch).
		Build()

	r := &ModelSyncJobReconciler{Client: cl, Scheme: s, SyncNamespace: "modeldock-system"}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "tenant-ns", Name: "sj-bad-ns"}}); err != nil {
		t.Fatal(err)
	}
	gotBad := &modeldockv1alpha1.ModelSyncJob{}
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "tenant-ns", Name: "sj-bad-ns"}, gotBad)
	if gotBad.Status.Phase != modeldockv1alpha1.SyncPhaseFailed {
		t.Fatalf("expected Failed for forbidden namespace, got %s", gotBad.Status.Phase)
	}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "modeldock-system", Name: "sj-mismatch"}}); err != nil {
		t.Fatal(err)
	}
	gotMis := &modeldockv1alpha1.ModelSyncJob{}
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "modeldock-system", Name: "sj-mismatch"}, gotMis)
	if gotMis.Status.Phase != modeldockv1alpha1.SyncPhaseFailed {
		t.Fatalf("expected Failed for pool mismatch, got %s", gotMis.Status.Phase)
	}
}

func BenchmarkWarmupIndexLookup(b *testing.B) {
	idx := NewWarmupIndex()
	idx.Set("qwen3-32b", "v1", "modeldock.scclabs.dev/warmed-abcdef123456")
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_, _ = idx.Lookup("qwen3-32b", "v1")
	}
}

func BenchmarkUsageTrackerGet(b *testing.B) {
	ut := NewUsageTracker()
	ut.ObservePod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			UID: "u1", Namespace: "ws", Name: "p1",
			Annotations: map[string]string{
				modeldockv1alpha1.AnnotationResolved: `[{"kind":"ClusterModel","name":"qwen3-32b","version":"v1","pool":"pub","mountPath":"/m"}]`,
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	})
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_ = ut.Get(modeldockv1alpha1.MountKindClusterModel, "", "qwen3-32b")
	}
}
