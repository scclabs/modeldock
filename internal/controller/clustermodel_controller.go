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
	"encoding/json"
	"slices"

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

// ClusterModelReconciler resolves the pool of a model and summarizes its versions.
type ClusterModelReconciler struct {
	client.Client
	Scheme                  *runtime.Scheme
	Usage                   *UsageTracker
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=clustermodels,verbs=get;list;watch
// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=clustermodels/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch

// BaseModelRefIndex indexes ClusterModels and Models by spec.baseModelRef.name.
const BaseModelRefIndex = "spec.baseModelRef.name"

// PoolLabelIndex indexes managed shadow PVs and PVCs by their pool label.
const PoolLabelIndex = "metadata.labels." + modeldockv1alpha1.LabelPool

const (
	reasonPoolNotFound           = "PoolNotFound"
	reasonResolved               = "Resolved"
	reasonBaseModelNotFound      = "BaseModelNotFound"
	reasonBaseModelNotFullWeight = "BaseModelNotFullWeight"
	reasonBaseVersionNotFound    = "BaseVersionNotFound"
	reasonBaseVersionNotReady    = "BaseVersionNotReady"
	publishBinary                = "/modeldock-publish"
)

// Reconcile updates the status of one ClusterModel.
func (r *ClusterModelReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	m := &modeldockv1alpha1.ClusterModel{}
	if err := r.Get(ctx, req.NamespacedName, m); err != nil {
		if apierrors.IsNotFound(err) {
			metrics.DeleteModelMetrics(string(modeldockv1alpha1.MountKindClusterModel), req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	ready := summarizeModelVersions(modeldockv1alpha1.MountKindClusterModel, m.Name, m.Spec.PoolRef, m.Spec.Versions)

	var (
		usage []modeldockv1alpha1.VersionUsage
		err   error
	)
	if r.Usage != nil {
		usage = r.Usage.Get(modeldockv1alpha1.MountKindClusterModel, "", m.Name)
	} else {
		usage, err = computeVersionUsageFallback(ctx, r.Client, "", modeldockv1alpha1.MountKindClusterModel, m.Name)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	poolCond, err := resolvePoolCondition(ctx, r.Client, m.Spec.PoolRef, modeldockv1alpha1.PoolPurposePublic, "PoolNotPublic", m.Generation)
	if err != nil {
		return ctrl.Result{}, err
	}
	baseCond, err := resolveBaseModelCondition(ctx, r.Client, "", m.EffectiveArtifactType(), m.Spec.BaseModelRef, m.Generation)
	if err != nil {
		return ctrl.Result{}, err
	}
	readyCond := buildReadyCondition(m.Generation, ready, poolCond, baseCond)

	if !modelStatusChanged(&m.Status, m.Generation, ready, usage, poolCond, baseCond, readyCond) {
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

func computeVersionUsageFallback(
	ctx context.Context,
	c client.Reader,
	namespace string,
	kind modeldockv1alpha1.MountKind,
	modelName string,
) ([]modeldockv1alpha1.VersionUsage, error) {
	pods := &corev1.PodList{}
	opts := []client.ListOption{
		client.MatchingLabels{modeldockv1alpha1.LabelHasMounts: modeldockv1alpha1.LabelManagedValue},
	}
	if namespace != "" {
		opts = append(opts, client.InNamespace(namespace))
	}
	if err := c.List(ctx, pods, opts...); err != nil {
		return nil, err
	}
	counts := make(map[string]int32)
	for i := range pods.Items {
		p := &pods.Items[i]
		if !p.DeletionTimestamp.IsZero() || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		raw := p.Annotations[modeldockv1alpha1.AnnotationResolved]
		if raw == "" {
			continue
		}
		var resolved []modeldockv1alpha1.ResolvedMount
		if err := json.Unmarshal([]byte(raw), &resolved); err != nil {
			continue
		}
		seenVer := map[string]struct{}{}
		for j := range resolved {
			rm := &resolved[j]
			if rm.Kind == string(kind) && rm.Name == modelName && rm.Version != "" {
				if _, dup := seenVer[rm.Version]; !dup {
					seenVer[rm.Version] = struct{}{}
					counts[rm.Version]++
				}
			}
		}
	}
	if len(counts) == 0 {
		return nil, nil
	}
	now := metav1.Now()
	out := make([]modeldockv1alpha1.VersionUsage, 0, len(counts))
	for ver, n := range counts {
		out = append(out, modeldockv1alpha1.VersionUsage{Version: ver, ActivePods: n, LastUpdated: &now})
	}
	slices.SortFunc(out, func(a, b modeldockv1alpha1.VersionUsage) int {
		if a.Version < b.Version {
			return -1
		}
		if a.Version > b.Version {
			return 1
		}
		return 0
	})
	return out, nil
}

func versionUsageEqual(a, b []modeldockv1alpha1.VersionUsage) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Version != b[i].Version || a[i].ActivePods != b[i].ActivePods {
			return false
		}
	}
	return true
}

func modelStatusChanged(st *modeldockv1alpha1.ClusterModelStatus, gen int64, ready int32, usage []modeldockv1alpha1.VersionUsage, conds ...metav1.Condition) bool {
	if st.ObservedGeneration != gen || st.ReadyVersions != ready || !versionUsageEqual(st.VersionUsage, usage) {
		return true
	}
	return conditionsChanged(st.Conditions, conds...)
}

// SetupWithManager sets up the controller with the Manager.
func (r *ClusterModelReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Usage == nil {
		r.Usage = NewUsageTracker()
	}
	byIndex := func(index string) handler.EventHandler {
		return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
			list := &modeldockv1alpha1.ClusterModelList{}
			if err := mgr.GetClient().List(ctx, list, client.MatchingFields{index: obj.GetName()}); err != nil {
				logf.FromContext(ctx).Error(err, "Failed to list ClusterModels", "index", index)
				return nil
			}
			reqs := make([]reconcile.Request, 0, len(list.Items))
			for i := range list.Items {
				reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: list.Items[i].Name}})
			}
			return reqs
		})
	}
	byMountedPod := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return nil
		}
		targets := r.Usage.TargetsForPod(pod, modeldockv1alpha1.MountKindClusterModel)
		reqs := make([]reconcile.Request, 0, len(targets))
		for _, mk := range targets {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: mk.name}})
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
		For(&modeldockv1alpha1.ClusterModel{}, builder.WithPredicates(specOrDeletingPredicate())).
		Watches(&modeldockv1alpha1.ClusterModelPool{}, byIndex(PoolRefIndex), builder.WithPredicates(poolRelevantToModelsPredicate())).
		// Adapters and draft models follow the state of their base model.
		Watches(&modeldockv1alpha1.ClusterModel{}, byIndex(BaseModelRefIndex), builder.WithPredicates(specOrDeletingPredicate())).
		Watches(&corev1.Pod{}, byMountedPod, builder.WithPredicates(podDeletePredicate)).
		WithOptions(ctrlpkg.Options{MaxConcurrentReconciles: concurrency}).
		Named("clustermodel").
		Complete(r)
}

func specOrDeletingPredicate() predicate.Predicate {
	return predicate.Or(
		predicate.GenerationChangedPredicate{},
		predicate.Funcs{
			CreateFunc: func(event.CreateEvent) bool { return true },
			DeleteFunc: func(event.DeleteEvent) bool { return true },
			UpdateFunc: func(e event.UpdateEvent) bool {
				return e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero()
			},
		},
	)
}

func poolRelevantToModelsPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPool, ok1 := e.ObjectOld.(*modeldockv1alpha1.ClusterModelPool)
			newPool, ok2 := e.ObjectNew.(*modeldockv1alpha1.ClusterModelPool)
			if !ok1 || !ok2 {
				return true
			}
			return oldPool.EffectivePurpose() != newPool.EffectivePurpose() ||
				oldPool.DeletionTimestamp.IsZero() != newPool.DeletionTimestamp.IsZero()
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// FieldIndex describes a controller-runtime field index registration.
type FieldIndex struct {
	Obj     client.Object
	Field   string
	Extract client.IndexerFunc
}

// FieldIndexes returns all field indexes required by modeldock controllers.
func FieldIndexes() []FieldIndex {
	extractPoolLabel := func(obj client.Object) []string {
		if p := obj.GetLabels()[modeldockv1alpha1.LabelPool]; p != "" {
			return []string{p}
		}
		return nil
	}
	return []FieldIndex{
		{
			Obj:   &modeldockv1alpha1.ClusterModel{},
			Field: PoolRefIndex,
			Extract: func(obj client.Object) []string {
				return []string{obj.(*modeldockv1alpha1.ClusterModel).Spec.PoolRef}
			},
		},
		{
			Obj:   &modeldockv1alpha1.ClusterModel{},
			Field: BaseModelRefIndex,
			Extract: func(obj client.Object) []string {
				if ref := obj.(*modeldockv1alpha1.ClusterModel).Spec.BaseModelRef; ref != nil {
					return []string{ref.Name}
				}
				return nil
			},
		},
		{
			Obj:   &modeldockv1alpha1.Model{},
			Field: PoolRefIndex,
			Extract: func(obj client.Object) []string {
				return []string{obj.(*modeldockv1alpha1.Model).Spec.PoolRef}
			},
		},
		{
			Obj:   &modeldockv1alpha1.Model{},
			Field: BaseModelRefIndex,
			Extract: func(obj client.Object) []string {
				if ref := obj.(*modeldockv1alpha1.Model).Spec.BaseModelRef; ref != nil {
					return []string{ref.Name}
				}
				return nil
			},
		},
		{Obj: &corev1.PersistentVolume{}, Field: PoolLabelIndex, Extract: extractPoolLabel},
		{Obj: &corev1.PersistentVolumeClaim{}, Field: PoolLabelIndex, Extract: extractPoolLabel},
	}
}

// IndexFields registers all field indexes required by modeldock controllers.
func IndexFields(ctx context.Context, mgr ctrl.Manager) error {
	for _, idx := range FieldIndexes() {
		if err := mgr.GetFieldIndexer().IndexField(ctx, idx.Obj, idx.Field, idx.Extract); err != nil {
			return err
		}
	}
	return nil
}
