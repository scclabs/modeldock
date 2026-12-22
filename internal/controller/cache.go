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
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

// CacheOptions returns controller-runtime cache options tuned for minimal RSS
// at 10k-scale: strips ManagedFields and last-applied-configuration everywhere,
// only watches modeldock-managed PVs/PVCs, and trims unused fields on cached
// Namespaces, PVs, and PVCs.
func CacheOptions() cache.Options {
	managed := labels.SelectorFromSet(labels.Set{
		modeldockv1alpha1.LabelManaged: modeldockv1alpha1.LabelManagedValue,
	})
	hasMounts := labels.SelectorFromSet(labels.Set{
		modeldockv1alpha1.LabelHasMounts: modeldockv1alpha1.LabelManagedValue,
	})
	return cache.Options{
		DefaultTransform: StripCommonMetadata,
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Namespace{}: {
				Transform: TransformNamespace,
			},
			&corev1.PersistentVolume{}: {
				Label:     managed,
				Transform: TransformPersistentVolume,
			},
			&corev1.PersistentVolumeClaim{}: {
				Label:     managed,
				Transform: TransformPersistentVolumeClaim,
			},
			&corev1.Pod{}: {
				Label:     hasMounts,
				Transform: TransformMountedPod,
			},
			&batchv1.Job{}: {
				Label:     managed,
				Transform: TransformJob,
			},
			&corev1.Node{}: {
				Transform: TransformNode,
			},
		},
	}
}

// StripCommonMetadata removes ManagedFields and kubectl's last-applied-configuration
// annotation from cached objects to cut informer memory overhead.
func StripCommonMetadata(obj any) (any, error) {
	if _, err := cache.TransformStripManagedFields()(obj); err != nil {
		return obj, err
	}
	if mo, ok := obj.(metav1.Object); ok {
		if anns := mo.GetAnnotations(); len(anns) > 0 {
			delete(anns, corev1.LastAppliedConfigAnnotation)
			if len(anns) == 0 {
				mo.SetAnnotations(nil)
			}
		}
	}
	return obj, nil
}

// TransformNamespace strips all Namespace fields except Name, Labels, and
// DeletionTimestamp, which are the only fields read by selection.Selects.
func TransformNamespace(obj any) (any, error) {
	ns, ok := obj.(*corev1.Namespace)
	if !ok {
		return StripCommonMetadata(obj)
	}
	ns.ManagedFields = nil
	ns.Annotations = nil
	ns.Finalizers = nil
	ns.OwnerReferences = nil
	ns.Spec = corev1.NamespaceSpec{}
	ns.Status = corev1.NamespaceStatus{}
	return ns, nil
}

// TransformPersistentVolume strips ManagedFields, Annotations, Finalizers, and
// Status from cached shadow PVs.
func TransformPersistentVolume(obj any) (any, error) {
	pv, ok := obj.(*corev1.PersistentVolume)
	if !ok {
		return StripCommonMetadata(obj)
	}
	pv.ManagedFields = nil
	pv.Annotations = nil
	pv.Finalizers = nil
	pv.Status = corev1.PersistentVolumeStatus{}
	return pv, nil
}

// TransformPersistentVolumeClaim strips ManagedFields, Annotations, Finalizers,
// and verbose status subfields from cached shadow PVCs, retaining Status.Phase.
func TransformPersistentVolumeClaim(obj any) (any, error) {
	pvc, ok := obj.(*corev1.PersistentVolumeClaim)
	if !ok {
		return StripCommonMetadata(obj)
	}
	pvc.ManagedFields = nil
	pvc.Annotations = nil
	pvc.Finalizers = nil
	pvc.Status = corev1.PersistentVolumeClaimStatus{Phase: pvc.Status.Phase}
	return pvc, nil
}

// TransformMountedPod trims cached Pods with modeldock mounts down to the minimal
// fields required for version usage tracking (resolved annotation and phase).
func TransformMountedPod(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return StripCommonMetadata(obj)
	}
	resolved := pod.Annotations[modeldockv1alpha1.AnnotationResolved]
	pod.ManagedFields = nil
	pod.Finalizers = nil
	pod.OwnerReferences = nil
	if resolved != "" {
		pod.Annotations = map[string]string{modeldockv1alpha1.AnnotationResolved: resolved}
	} else {
		pod.Annotations = nil
	}
	pod.Spec = corev1.PodSpec{}
	pod.Status = corev1.PodStatus{Phase: pod.Status.Phase}
	return pod, nil
}

// TransformJob trims managed batch/v1 Jobs down to metadata, ownerReferences and Status.Conditions.
func TransformJob(obj any) (any, error) {
	job, ok := obj.(*batchv1.Job)
	if !ok {
		return StripCommonMetadata(obj)
	}
	job.ManagedFields = nil
	job.Annotations = nil
	job.Finalizers = nil
	job.Spec = batchv1.JobSpec{}
	job.Status = batchv1.JobStatus{Conditions: job.Status.Conditions}
	return job, nil
}

// TransformNode strips heavy node fields (Images, VolumesAttached, VolumesInUse,
// Addresses, Capacity, Allocatable, Annotations) to cut 10k-node cache RSS by >98%.
func TransformNode(obj any) (any, error) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return StripCommonMetadata(obj)
	}
	var readyCond []corev1.NodeCondition
	for i := range node.Status.Conditions {
		if node.Status.Conditions[i].Type == corev1.NodeReady {
			readyCond = []corev1.NodeCondition{{
				Type:   corev1.NodeReady,
				Status: node.Status.Conditions[i].Status,
			}}
			break
		}
	}
	node.ManagedFields = nil
	node.Annotations = nil
	node.Finalizers = nil
	node.OwnerReferences = nil
	node.Spec = corev1.NodeSpec{Unschedulable: node.Spec.Unschedulable}
	node.Status = corev1.NodeStatus{Conditions: readyCond}
	return node, nil
}
