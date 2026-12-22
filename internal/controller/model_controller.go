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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlpkg "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/metrics"
)

// ModelReconciler resolves the TenantManaged pool and base model of a namespaced Model.
type ModelReconciler struct {
	client.Client
	Scheme                  *runtime.Scheme
	Usage                   *UsageTracker
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=models,verbs=get;list;watch
// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=models/status,verbs=get;update;patch

// Reconcile updates the status of one namespaced Model.
func (r *ModelReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	m := &modeldockv1alpha1.Model{}
	if err := r.Get(ctx, req.NamespacedName, m); err != nil {
		if apierrors.IsNotFound(err) {
			metrics.DeleteModelMetrics(string(modeldockv1alpha1.MountKindModel), req.Namespace+"/"+req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	metricName := m.Namespace + "/" + m.Name
	ready := summarizeModelVersions(modeldockv1alpha1.MountKindModel, metricName, m.Spec.PoolRef, m.Spec.Versions)

	var (
		usage []modeldockv1alpha1.VersionUsage
		err   error
	)
	if r.Usage != nil {
		usage = r.Usage.Get(modeldockv1alpha1.MountKindModel, m.Namespace, m.Name)
	} else {
		usage, err = computeVersionUsageFallback(ctx, r.Client, m.Namespace, modeldockv1alpha1.MountKindModel, m.Name)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	poolCond, err := resolvePoolCondition(ctx, r.Client, m.Spec.PoolRef, modeldockv1alpha1.PoolPurposeTenantManaged, "PoolNotTenantManaged", m.Generation)
	if err != nil {
		return ctrl.Result{}, err
	}
	baseCond, err := resolveBaseModelCondition(ctx, r.Client, m.Namespace, m.EffectiveArtifactType(), m.Spec.BaseModelRef, m.Generation)
	if err != nil {
		return ctrl.Result{}, err
	}
	readyCond := buildReadyCondition(m.Generation, ready, poolCond, baseCond)

	if !namespacedModelStatusChanged(&m.Status, m.Generation, ready, usage, poolCond, baseCond, readyCond) {
		return ctrl.Result{}, nil
	}

	orig := m.DeepCopy()
	m.Status.ReadyVersions = ready
	m.Status.ObservedGeneration = m.Generation
	m.Status.VersionUsage = usage
	meta.SetStatusCondition(&m.Status.Conditions, poolCond)
	meta.SetStatusCondition(&m.Status.Conditions, baseCond)
	meta.SetStatusCondition(&m.Status.Conditions, readyCond)
	return ctrl.Result{}, r.Status().Patch(ctx, m, client.MergeFrom(orig))
}

func namespacedModelStatusChanged(st *modeldockv1alpha1.ModelStatus, gen int64, ready int32, usage []modeldockv1alpha1.VersionUsage, conds ...metav1.Condition) bool {
	if st.ObservedGeneration != gen || st.ReadyVersions != ready || !versionUsageEqual(st.VersionUsage, usage) {
		return true
	}
	return conditionsChanged(st.Conditions, conds...)
}

// SetupWithManager sets up the controller with the Manager.
func (r *ModelReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Usage == nil {
		r.Usage = NewUsageTracker()
	}
	byIndex := func(index string) handler.EventHandler {
		return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
			list := &modeldockv1alpha1.ModelList{}
			if err := mgr.GetClient().List(ctx, list, client.MatchingFields{index: obj.GetName()}); err != nil {
				logf.FromContext(ctx).Error(err, "Failed to list Models", "index", index)
				return nil
			}
			reqs := make([]reconcile.Request, 0, len(list.Items))
			for i := range list.Items {
				reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: list.Items[i].Namespace,
					Name:      list.Items[i].Name,
				}})
			}
			return reqs
		})
	}
	byMountedPod := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return nil
		}
		targets := r.Usage.TargetsForPod(pod, modeldockv1alpha1.MountKindModel)
		reqs := make([]reconcile.Request, 0, len(targets))
		for _, mk := range targets {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: mk.namespace,
				Name:      mk.name,
			}})
		}
		return reqs
	})
	podDeletePredicate := predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		UpdateFunc: func(event.UpdateEvent) bool { return true },
		DeleteFunc: func(e event.DeleteEvent) bool {
			if pod, ok := e.Object.(*corev1.Pod); ok {
				r.Usage.DeletePod(pod.UID)
			}
			return true
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	concurrency := r.MaxConcurrentReconciles
	if concurrency <= 0 {
		concurrency = 4
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&modeldockv1alpha1.Model{}, builder.WithPredicates(specOrDeletingPredicate())).
		Watches(&modeldockv1alpha1.ClusterModelPool{}, byIndex(PoolRefIndex), builder.WithPredicates(poolRelevantToModelsPredicate())).
		Watches(&modeldockv1alpha1.ClusterModel{}, byIndex(BaseModelRefIndex), builder.WithPredicates(specOrDeletingPredicate())).
		Watches(&modeldockv1alpha1.Model{}, byIndex(BaseModelRefIndex), builder.WithPredicates(specOrDeletingPredicate())).
		Watches(&corev1.Pod{}, byMountedPod, builder.WithPredicates(podDeletePredicate)).
		WithOptions(ctrlpkg.Options{MaxConcurrentReconciles: concurrency}).
		Named("model").
		Complete(r)
}
