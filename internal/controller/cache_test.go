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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

func TestCacheTransformsStripHeavyMetadata(t *testing.T) {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "ws-1",
			Labels:      map[string]string{"modeldock.scclabs.dev/enabled": "true"},
			Annotations: map[string]string{corev1.LastAppliedConfigAnnotation: `{"big":"json"}`, "extra": "val"},
			Finalizers:  []string{"kubernetes"},
			ManagedFields: []metav1.ManagedFieldsEntry{
				{Manager: "kubectl", Operation: metav1.ManagedFieldsOperationApply},
			},
		},
		Spec:   corev1.NamespaceSpec{Finalizers: []corev1.FinalizerName{"kubernetes"}},
		Status: corev1.NamespaceStatus{Phase: corev1.NamespaceActive},
	}
	gotObj, err := TransformNamespace(ns)
	if err != nil {
		t.Fatalf("TransformNamespace: %v", err)
	}
	gotNS := gotObj.(*corev1.Namespace)
	if gotNS.Name != "ws-1" || gotNS.Labels["modeldock.scclabs.dev/enabled"] != "true" {
		t.Fatalf("identity/labels lost: %+v", gotNS)
	}
	if gotNS.ManagedFields != nil || gotNS.Annotations != nil || gotNS.Finalizers != nil || gotNS.Status.Phase != "" {
		t.Fatalf("heavy namespace fields were not stripped: %+v", gotNS)
	}

	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "pv-1",
			Labels:        map[string]string{modeldockv1alpha1.LabelManaged: "true"},
			Annotations:   map[string]string{corev1.LastAppliedConfigAnnotation: `{"big":"json"}`},
			Finalizers:    []string{"kubernetes.io/pv-protection"},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "modeldock"}},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound, Message: "big"},
	}
	gotPVObj, err := TransformPersistentVolume(pv)
	if err != nil {
		t.Fatalf("TransformPersistentVolume: %v", err)
	}
	gotPV := gotPVObj.(*corev1.PersistentVolume)
	if gotPV.ManagedFields != nil || gotPV.Annotations != nil || gotPV.Finalizers != nil || gotPV.Status.Phase != "" {
		t.Fatalf("heavy PV fields were not stripped: %+v", gotPV)
	}

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "modeldock-pool-pub",
			Namespace:     "ws-1",
			Labels:        map[string]string{modeldockv1alpha1.LabelManaged: "true"},
			Annotations:   map[string]string{"pv.kubernetes.io/bind-completed": "yes"},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "modeldock"}},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase:      corev1.ClaimBound,
			Conditions: []corev1.PersistentVolumeClaimCondition{{Type: corev1.PersistentVolumeClaimResizing}},
		},
	}
	gotPVCObj, err := TransformPersistentVolumeClaim(pvc)
	if err != nil {
		t.Fatalf("TransformPersistentVolumeClaim: %v", err)
	}
	gotPVC := gotPVCObj.(*corev1.PersistentVolumeClaim)
	if gotPVC.Status.Phase != corev1.ClaimBound {
		t.Fatalf("Status.Phase lost: %+v", gotPVC.Status)
	}
	if gotPVC.ManagedFields != nil || gotPVC.Annotations != nil || gotPVC.Status.Conditions != nil {
		t.Fatalf("heavy PVC fields were not stripped: %+v", gotPVC)
	}
}

func TestReconcilePredicatesSuppressStatusStorms(t *testing.T) {
	specPred := specOrDeletingPredicate()
	oldPool := &modeldockv1alpha1.ClusterModelPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pub", Generation: 1},
		Status:     modeldockv1alpha1.ClusterModelPoolStatus{ProjectedNamespaces: 10},
	}
	newPoolStatusOnly := oldPool.DeepCopy()
	newPoolStatusOnly.Status.ProjectedNamespaces = 11
	if specPred.Update(event.UpdateEvent{ObjectOld: oldPool, ObjectNew: newPoolStatusOnly}) {
		t.Fatal("status-only update on pool should not trigger reconcile")
	}
	newPoolSpec := oldPool.DeepCopy()
	newPoolSpec.Generation = 2
	if !specPred.Update(event.UpdateEvent{ObjectOld: oldPool, ObjectNew: newPoolSpec}) {
		t.Fatal("spec generation change must trigger reconcile")
	}

	modelWatchPred := poolRelevantToModelsPredicate()
	if modelWatchPred.Update(event.UpdateEvent{ObjectOld: oldPool, ObjectNew: newPoolStatusOnly}) {
		t.Fatal("pool status update should not wake ClusterModels")
	}

	pvPred := managedPVChanged()
	pvOld := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-1", Labels: map[string]string{modeldockv1alpha1.LabelManaged: "true"}},
		Status:     corev1.PersistentVolumeStatus{Phase: corev1.VolumePending},
	}
	pvNew := pvOld.DeepCopy()
	pvNew.Status.Phase = corev1.VolumeBound
	if pvPred.Update(event.UpdateEvent{ObjectOld: pvOld, ObjectNew: pvNew}) {
		t.Fatal("PV status-only update should not trigger pool reconcile")
	}

	pvcPred := managedPVCChanged()
	pvcOld := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1", Labels: map[string]string{modeldockv1alpha1.LabelManaged: "true"}},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
	}
	pvcNew := pvcOld.DeepCopy()
	pvcNew.Status.Phase = corev1.ClaimBound
	if !pvcPred.Update(event.UpdateEvent{ObjectOld: pvcOld, ObjectNew: pvcNew}) {
		t.Fatal("PVC Phase transition Pending->Bound must trigger pool reconcile")
	}
}
