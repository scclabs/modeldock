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
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlpkg "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/metrics"
	"github.com/scclabs/modeldock/internal/naming"
	"github.com/scclabs/modeldock/internal/projector"
	"github.com/scclabs/modeldock/internal/selection"
)

// PoolRefIndex indexes ClusterModels by spec.poolRef.
const PoolRefIndex = "spec.poolRef"

const (
	maxFailedNamespaces      = 20
	defaultProjectionWorkers = 16
)

// ClusterModelPoolReconciler projects pools into namespaces as shadow PV/PVC pairs.
type ClusterModelPoolReconciler struct {
	client.Client
	// APIReader bypasses the label-filtered cache to inspect unmanaged objects.
	APIReader               client.Reader
	Scheme                  *runtime.Scheme
	Recorder                recorder.EventRecorder
	Excluded                selection.Excluded
	MaxConcurrentReconciles int
	ProjectionWorkers       int
}

// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=clustermodelpools,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=clustermodelpools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=clustermodelpools/finalizers,verbs=update
// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=clustermodels,verbs=get;list;watch
// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=models,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile converges the shadow volumes of one pool.
func (r *ClusterModelPoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	pool := &modeldockv1alpha1.ClusterModelPool{}
	if err := r.Get(ctx, req.NamespacedName, pool); err != nil {
		if apierrors.IsNotFound(err) {
			// The pool is gone; remove anything still labelled with it.
			metrics.DeletePoolMetrics(req.Name)
			return ctrl.Result{}, r.cleanupOrphans(ctx, req.Name, nil)
		}
		return ctrl.Result{}, err
	}

	if !pool.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, pool)
	}

	if !controllerutil.ContainsFinalizer(pool, modeldockv1alpha1.FinalizerPoolProtection) {
		patch := client.MergeFrom(pool.DeepCopy())
		controllerutil.AddFinalizer(pool, modeldockv1alpha1.FinalizerPoolProtection)
		if err := r.Patch(ctx, pool, patch); err != nil {
			return ctrl.Result{}, err
		}
	}

	desired, err := r.desiredNamespaces(ctx, pool)
	if err != nil {
		return ctrl.Result{}, r.setStatus(ctx, pool, statusInput{err: err})
	}

	pvcList := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcList, client.MatchingFields{PoolLabelIndex: pool.Name}); err != nil {
		return ctrl.Result{}, err
	}
	pvList := &corev1.PersistentVolumeList{}
	if err := r.List(ctx, pvList, client.MatchingFields{PoolLabelIndex: pool.Name}); err != nil {
		return ctrl.Result{}, err
	}

	tmpl := projector.ForPoolTemplate(pool)
	existingPVCs := make(map[string]*corev1.PersistentVolumeClaim, len(pvcList.Items))
	for i := range pvcList.Items {
		pvc := &pvcList.Items[i]
		if pvc.Name == tmpl.ClaimName && pvc.Labels[modeldockv1alpha1.LabelManaged] == modeldockv1alpha1.LabelManagedValue {
			existingPVCs[pvc.Namespace] = pvc
		}
	}
	existingPVs := make(map[string]*corev1.PersistentVolume, len(pvList.Items))
	for i := range pvList.Items {
		pv := &pvList.Items[i]
		existingPVs[pv.Name] = pv
	}

	desiredSet := make(map[string]struct{}, len(desired))
	var (
		projected atomic.Int32
		dirty     []string
	)
	for _, ns := range desired {
		desiredSet[ns] = struct{}{}
		pvName := naming.PVName(pool.Name, ns)
		pv := existingPVs[pvName]
		pvc := existingPVCs[ns]
		if pv != nil && pvc != nil && isSteadyProjection(pv, pvc, &tmpl, ns) {
			if pvc.Status.Phase == corev1.ClaimBound {
				projected.Add(1)
			}
			continue
		}
		dirty = append(dirty, ns)
	}

	var (
		mu     sync.Mutex
		failed []string
	)
	if len(dirty) > 0 {
		workers := r.ProjectionWorkers
		if workers <= 0 {
			workers = defaultProjectionWorkers
		}
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(workers)
		for _, ns := range dirty {
			g.Go(func() error {
				pvName := naming.PVName(pool.Name, ns)
				bound, err := r.ensureProjection(gctx, &tmpl, ns, existingPVs[pvName], existingPVCs[ns])
				if err != nil {
					log.Error(err, "Failed to project pool", "namespace", ns)
					r.Recorder.Eventf(pool, nil, corev1.EventTypeWarning, "ProjectionFailed", "Project",
						"namespace %s: %v", ns, err)
					mu.Lock()
					failed = append(failed, ns)
					mu.Unlock()
					return nil
				}
				if bound {
					projected.Add(1)
				}
				return nil
			})
		}
		_ = g.Wait()
		if len(failed) > 1 {
			slices.Sort(failed)
		}
	}

	if err := r.cleanupOrphansFromLists(ctx, desiredSet, pvcList.Items, pvList.Items); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.setStatus(ctx, pool, statusInput{projected: projected.Load(), failed: failed})
}

// desiredNamespaces lists the namespaces the pool must be projected into.
func (r *ClusterModelPoolReconciler) desiredNamespaces(ctx context.Context, pool *modeldockv1alpha1.ClusterModelPool) ([]string, error) {
	purpose := pool.EffectivePurpose()
	if (purpose != modeldockv1alpha1.PoolPurposePublic && purpose != modeldockv1alpha1.PoolPurposeTenantManaged) || pool.Spec.NamespaceSelector == nil {
		return nil, nil
	}
	sel, err := selection.PoolSelector(pool)
	if err != nil {
		return nil, err
	}
	nsList := &corev1.NamespaceList{}
	if err := r.List(ctx, nsList, client.MatchingLabelsSelector{Selector: sel}); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(nsList.Items))
	for i := range nsList.Items {
		ns := &nsList.Items[i]
		if !r.Excluded.Has(ns.Name) && ns.DeletionTimestamp == nil {
			out = append(out, ns.Name)
		}
	}
	slices.Sort(out)
	return out, nil
}

func hasManagedLabels(got map[string]string, pool, ns string) bool {
	return len(got) == 3 &&
		got[modeldockv1alpha1.LabelManaged] == modeldockv1alpha1.LabelManagedValue &&
		got[modeldockv1alpha1.LabelPool] == pool &&
		got[modeldockv1alpha1.LabelTargetNS] == ns
}

func pvSourceMatches(pv *corev1.PersistentVolume, tmpl *projector.PoolTemplate, ns string) bool {
	switch {
	case tmpl.CSI != nil:
		c := pv.Spec.CSI
		if c == nil || c.Driver != tmpl.CSI.Driver || !c.ReadOnly || c.FSType != tmpl.CSI.FSType {
			return false
		}
		if c.VolumeHandle != naming.VolumeHandle(tmpl.VolumeHandleTemplate, tmpl.PoolName, ns) {
			return false
		}
		wantAttrs := tmpl.CSI.VolumeAttributes
		if tmpl.Purpose == modeldockv1alpha1.PoolPurposeTenantManaged && len(wantAttrs) > 0 {
			rendered := make(map[string]string, len(wantAttrs))
			for k, v := range wantAttrs {
				rendered[k] = naming.VolumeHandle(v, tmpl.PoolName, ns)
			}
			wantAttrs = rendered
		}
		if !maps.Equal(c.VolumeAttributes, wantAttrs) {
			return false
		}
		return equality.Semantic.DeepEqual(c.NodePublishSecretRef, tmpl.CSI.NodePublishSecretRef) &&
			equality.Semantic.DeepEqual(c.NodeStageSecretRef, tmpl.CSI.NodeStageSecretRef)
	case tmpl.NFS != nil:
		n := pv.Spec.NFS
		wantPath := tmpl.NFS.Path
		if tmpl.Purpose == modeldockv1alpha1.PoolPurposeTenantManaged {
			wantPath = naming.VolumeHandle(wantPath, tmpl.PoolName, ns)
		}
		return n != nil && n.Server == tmpl.NFS.Server && n.Path == wantPath && n.ReadOnly
	default:
		return false
	}
}

func isSteadyProjection(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim, tmpl *projector.PoolTemplate, ns string) bool {
	if !pv.DeletionTimestamp.IsZero() || !pvc.DeletionTimestamp.IsZero() {
		return false
	}
	if pvc.Spec.VolumeName != pv.Name || !hasManagedLabels(pvc.Labels, tmpl.PoolName, ns) {
		return false
	}
	if !hasManagedLabels(pv.Labels, tmpl.PoolName, ns) || !pvSourceMatches(pv, tmpl, ns) {
		return false
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain ||
		!slices.Equal(pv.Spec.MountOptions, tmpl.MountOptions) {
		return false
	}
	ref := pv.Spec.ClaimRef
	if ref == nil || ref.Namespace != ns || ref.Name != tmpl.ClaimName {
		return false
	}
	if ref.UID != "" && pvc.UID != ref.UID {
		return false
	}
	return true
}

// ensureProjection creates or repairs the shadow PV and PVC in ns and reports
// whether the claim is bound.
func (r *ClusterModelPoolReconciler) ensureProjection(
	ctx context.Context,
	tmpl *projector.PoolTemplate,
	ns string,
	pv *corev1.PersistentVolume,
	pvc *corev1.PersistentVolumeClaim,
) (bool, error) {
	pvName := naming.PVName(tmpl.PoolName, ns)
	pvcExists := pvc != nil

	// PV first: it is pre-bound to the claim by name.
	if pv == nil {
		wantPV := tmpl.PersistentVolume(ns)
		if err := r.Create(ctx, wantPV); err != nil {
			if apierrors.IsAlreadyExists(err) {
				return false, fmt.Errorf("PersistentVolume %s exists and is not managed by modeldock", pvName)
			}
			return false, err
		}
	} else if err := r.repairPV(ctx, pv, tmpl, ns, pvc, pvcExists); err != nil {
		return false, err
	}

	if !pvcExists {
		wantPVC := tmpl.PersistentVolumeClaim(ns)
		if err := r.Create(ctx, wantPVC); err != nil {
			if apierrors.IsAlreadyExists(err) {
				return false, fmt.Errorf("PersistentVolumeClaim %s/%s exists and is not managed by modeldock", ns, tmpl.ClaimName)
			}
			return false, err
		}
		return false, nil
	}
	if !pvc.DeletionTimestamp.IsZero() {
		// Still in use by pods; it is recreated once it is gone.
		return false, nil
	}
	if pvc.Spec.VolumeName != pvName {
		return false, fmt.Errorf("PersistentVolumeClaim %s/%s is bound to %q, expected %q", ns, pvc.Name, pvc.Spec.VolumeName, pvName)
	}
	if !hasManagedLabels(pvc.Labels, tmpl.PoolName, ns) {
		patch := client.MergeFrom(pvc.DeepCopy())
		pvc.Labels = tmpl.LabelsFor(ns)
		if err := r.Patch(ctx, pvc, patch); err != nil {
			return false, err
		}
	}
	return pvc.Status.Phase == corev1.ClaimBound, nil
}

// repairPV fixes drift on mutable fields and re-arms a Released PV whose
// claim was deleted, so a recreated claim can bind again.
func (r *ClusterModelPoolReconciler) repairPV(
	ctx context.Context,
	pv *corev1.PersistentVolume,
	tmpl *projector.PoolTemplate,
	ns string,
	pvc *corev1.PersistentVolumeClaim,
	pvcExists bool,
) error {
	if pv.Labels[modeldockv1alpha1.LabelManaged] != modeldockv1alpha1.LabelManagedValue {
		return fmt.Errorf("PersistentVolume %s exists and is not managed by modeldock", pv.Name)
	}
	if !pvSourceMatches(pv, tmpl, ns) {
		return fmt.Errorf("PersistentVolume %s has a different source; delete it to let modeldock recreate it", pv.Name)
	}
	if !pv.DeletionTimestamp.IsZero() {
		return fmt.Errorf("PersistentVolume %s is being deleted", pv.Name)
	}

	labelsChanged := !hasManagedLabels(pv.Labels, tmpl.PoolName, ns)
	optsChanged := !slices.Equal(pv.Spec.MountOptions, tmpl.MountOptions)
	reclaimChanged := pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain
	ref := pv.Spec.ClaimRef
	refMissing := ref == nil || ref.Namespace != ns || ref.Name != tmpl.ClaimName
	staleUID := !refMissing && ref.UID != "" && (!pvcExists || pvc.UID != ref.UID)

	if !labelsChanged && !optsChanged && !reclaimChanged && !refMissing && !staleUID {
		return nil
	}

	patch := client.MergeFrom(pv.DeepCopy())
	if labelsChanged {
		pv.Labels = tmpl.LabelsFor(ns)
	}
	if optsChanged {
		pv.Spec.MountOptions = slices.Clone(tmpl.MountOptions)
	}
	if reclaimChanged {
		pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	}
	if refMissing {
		pv.Spec.ClaimRef = &corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       "PersistentVolumeClaim",
			Namespace:  ns,
			Name:       tmpl.ClaimName,
		}
	} else if staleUID {
		// Released: the old claim is gone. Keep namespace/name so no other
		// claim can grab the volume, drop the stale UID so the new one binds.
		pv.Spec.ClaimRef.UID = ""
		pv.Spec.ClaimRef.ResourceVersion = ""
	}
	return r.Patch(ctx, pv, patch)
}

// cleanupOrphans deletes managed claims outside the desired namespaces and
// then the volumes whose claims are gone.
func (r *ClusterModelPoolReconciler) cleanupOrphans(ctx context.Context, pool string, desiredSet map[string]struct{}) error {
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcs, client.MatchingFields{PoolLabelIndex: pool}); err != nil {
		return err
	}
	pvs := &corev1.PersistentVolumeList{}
	if err := r.List(ctx, pvs, client.MatchingFields{PoolLabelIndex: pool}); err != nil {
		return err
	}
	return r.cleanupOrphansFromLists(ctx, desiredSet, pvcs.Items, pvs.Items)
}

func (r *ClusterModelPoolReconciler) cleanupOrphansFromLists(
	ctx context.Context,
	desiredSet map[string]struct{},
	pvcs []corev1.PersistentVolumeClaim,
	pvs []corev1.PersistentVolume,
) error {
	log := logf.FromContext(ctx)
	remaining := map[string]struct{}{}
	for i := range pvcs {
		pvc := &pvcs[i]
		if pvc.Labels[modeldockv1alpha1.LabelManaged] != modeldockv1alpha1.LabelManagedValue {
			continue
		}
		if _, ok := desiredSet[pvc.Namespace]; ok {
			continue
		}
		remaining[pvc.Namespace] = struct{}{}
		if !pvc.DeletionTimestamp.IsZero() {
			continue
		}
		// pvc-protection keeps the claim until no pod uses it.
		if err := r.Delete(ctx, pvc); client.IgnoreNotFound(err) != nil {
			return err
		}
		log.Info("Deleted shadow PersistentVolumeClaim", "namespace", pvc.Namespace, "name", pvc.Name)
	}

	for i := range pvs {
		pv := &pvs[i]
		if pv.Labels[modeldockv1alpha1.LabelManaged] != modeldockv1alpha1.LabelManagedValue {
			continue
		}
		ns := pv.Labels[modeldockv1alpha1.LabelTargetNS]
		if _, ok := desiredSet[ns]; ok {
			continue
		}
		if _, kept := remaining[ns]; kept || !pv.DeletionTimestamp.IsZero() {
			continue
		}
		if err := r.Delete(ctx, pv); client.IgnoreNotFound(err) != nil {
			return err
		}
		log.Info("Deleted shadow PersistentVolume", "name", pv.Name)
	}
	return nil
}

func (r *ClusterModelPoolReconciler) reconcileDelete(ctx context.Context, pool *modeldockv1alpha1.ClusterModelPool) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(pool, modeldockv1alpha1.FinalizerPoolProtection) {
		return ctrl.Result{}, nil
	}

	models := &modeldockv1alpha1.ClusterModelList{}
	if err := r.List(ctx, models, client.MatchingFields{PoolRefIndex: pool.Name}); err != nil {
		return ctrl.Result{}, err
	}
	if n := len(models.Items); n > 0 {
		names := make([]string, 0, n)
		for i := range models.Items {
			names = append(names, models.Items[i].Name)
		}
		slices.Sort(names)
		return ctrl.Result{}, r.patchConditions(ctx, pool, metav1.Condition{
			Type:    modeldockv1alpha1.PoolConditionDeletionBlocked,
			Status:  metav1.ConditionTrue,
			Reason:  "ModelsReferencePool",
			Message: fmt.Sprintf("%d ClusterModel(s) still reference the pool: %v", n, names),
		})
	}
	tenantModels := &modeldockv1alpha1.ModelList{}
	if err := r.List(ctx, tenantModels, client.MatchingFields{PoolRefIndex: pool.Name}); err != nil {
		return ctrl.Result{}, err
	}
	if n := len(tenantModels.Items); n > 0 {
		names := make([]string, 0, n)
		for i := range tenantModels.Items {
			names = append(names, tenantModels.Items[i].Namespace+"/"+tenantModels.Items[i].Name)
		}
		slices.Sort(names)
		return ctrl.Result{}, r.patchConditions(ctx, pool, metav1.Condition{
			Type:    modeldockv1alpha1.PoolConditionDeletionBlocked,
			Status:  metav1.ConditionTrue,
			Reason:  "ModelsReferencePool",
			Message: fmt.Sprintf("%d Model(s) still reference the pool: %v", n, names),
		})
	}

	if err := r.cleanupOrphans(ctx, pool.Name, nil); err != nil {
		return ctrl.Result{}, err
	}
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcs, client.MatchingFields{PoolLabelIndex: pool.Name}); err != nil {
		return ctrl.Result{}, err
	}
	if len(pvcs.Items) > 0 {
		// Wait for claims held by running pods; the PVC watch requeues us.
		return ctrl.Result{}, r.patchConditions(ctx, pool, metav1.Condition{
			Type:    modeldockv1alpha1.PoolConditionDeletionBlocked,
			Status:  metav1.ConditionTrue,
			Reason:  "ClaimsInUse",
			Message: fmt.Sprintf("waiting for %d shadow PersistentVolumeClaim(s) to be released", len(pvcs.Items)),
		})
	}

	patch := client.MergeFrom(pool.DeepCopy())
	controllerutil.RemoveFinalizer(pool, modeldockv1alpha1.FinalizerPoolProtection)
	return ctrl.Result{}, r.Patch(ctx, pool, patch)
}

type statusInput struct {
	projected int32
	failed    []string
	err       error
}

func (r *ClusterModelPoolReconciler) setStatus(ctx context.Context, pool *modeldockv1alpha1.ClusterModelPool, in statusInput) error {
	failed := in.failed
	if len(failed) > maxFailedNamespaces {
		failed = failed[:maxFailedNamespaces]
	}

	ready := metav1.Condition{Type: modeldockv1alpha1.PoolConditionReady, ObservedGeneration: pool.Generation}
	degraded := metav1.Condition{Type: modeldockv1alpha1.PoolConditionDegraded, ObservedGeneration: pool.Generation}
	switch {
	case in.err != nil:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, "InvalidSpec", in.err.Error()
		degraded.Status, degraded.Reason, degraded.Message = metav1.ConditionTrue, "InvalidSpec", in.err.Error()
	case len(in.failed) > 0:
		msg := fmt.Sprintf("projection failed in %d namespace(s); see events", len(in.failed))
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, "ProjectionFailed", msg
		degraded.Status, degraded.Reason, degraded.Message = metav1.ConditionTrue, "ProjectionFailed", msg
	default:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionTrue, "Projected", "all selected namespaces are projected"
		degraded.Status, degraded.Reason, degraded.Message = metav1.ConditionFalse, "Projected", ""
	}

	metrics.PoolProjectedNamespaces.WithLabelValues(pool.Name).Set(float64(in.projected))
	metrics.PoolFailedNamespaces.WithLabelValues(pool.Name).Set(float64(len(in.failed)))
	if ready.Status == metav1.ConditionTrue {
		metrics.PoolReady.WithLabelValues(pool.Name).Set(1)
	} else {
		metrics.PoolReady.WithLabelValues(pool.Name).Set(0)
	}

	if !poolStatusChanged(&pool.Status, pool.Generation, in.projected, failed, ready, degraded) {
		return in.err
	}

	base := pool.DeepCopy()
	pool.Status.ObservedGeneration = pool.Generation
	pool.Status.ProjectedNamespaces = in.projected
	pool.Status.FailedNamespaces = failed
	meta.SetStatusCondition(&pool.Status.Conditions, ready)
	meta.SetStatusCondition(&pool.Status.Conditions, degraded)
	meta.RemoveStatusCondition(&pool.Status.Conditions, modeldockv1alpha1.PoolConditionDeletionBlocked)
	if err := r.Status().Patch(ctx, pool, client.MergeFrom(base)); err != nil {
		return err
	}
	return in.err
}

func poolStatusChanged(
	st *modeldockv1alpha1.ClusterModelPoolStatus,
	gen int64,
	projected int32,
	failed []string,
	ready, degraded metav1.Condition,
) bool {
	if st.ObservedGeneration != gen || st.ProjectedNamespaces != projected || !slices.Equal(st.FailedNamespaces, failed) {
		return true
	}
	if meta.FindStatusCondition(st.Conditions, modeldockv1alpha1.PoolConditionDeletionBlocked) != nil {
		return true
	}
	for _, want := range []metav1.Condition{ready, degraded} {
		cur := meta.FindStatusCondition(st.Conditions, want.Type)
		if cur == nil || cur.Status != want.Status || cur.Reason != want.Reason ||
			cur.Message != want.Message || cur.ObservedGeneration != want.ObservedGeneration {
			return true
		}
	}
	return false
}

func (r *ClusterModelPoolReconciler) patchConditions(ctx context.Context, pool *modeldockv1alpha1.ClusterModelPool, c metav1.Condition) error {
	base := pool.DeepCopy()
	c.ObservedGeneration = pool.Generation
	meta.SetStatusCondition(&pool.Status.Conditions, c)
	if equality.Semantic.DeepEqual(base.Status, pool.Status) {
		return nil
	}
	return r.Status().Patch(ctx, pool, client.MergeFrom(base))
}

// SetupWithManager sets up the controller with the Manager.
func (r *ClusterModelPoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	affectedPools := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		ns, ok := obj.(*corev1.Namespace)
		if !ok {
			return nil
		}
		if r.Excluded.Has(ns.Name) {
			return nil
		}
		seen := map[string]struct{}{}
		// Any pool already projected into this namespace must reconcile (e.g. label removal or ns deletion).
		pvcs := &corev1.PersistentVolumeClaimList{}
		if err := mgr.GetClient().List(ctx, pvcs, client.InNamespace(ns.Name)); err == nil {
			for i := range pvcs.Items {
				if p := pvcs.Items[i].Labels[modeldockv1alpha1.LabelPool]; p != "" {
					seen[p] = struct{}{}
				}
			}
		}
		pools := &modeldockv1alpha1.ClusterModelPoolList{}
		if err := mgr.GetClient().List(ctx, pools); err != nil {
			logf.FromContext(ctx).Error(err, "Failed to list ClusterModelPools")
			return nil
		}
		for i := range pools.Items {
			p := &pools.Items[i]
			if _, ok := seen[p.Name]; ok {
				continue
			}
			if sel, err := selection.PoolSelector(p); err == nil && sel.Matches(labels.Set(ns.Labels)) {
				seen[p.Name] = struct{}{}
			}
		}
		reqs := make([]reconcile.Request, 0, len(seen))
		for p := range seen {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: p}})
		}
		return reqs
	})
	byPoolLabel := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if p := obj.GetLabels()[modeldockv1alpha1.LabelPool]; p != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: p}}}
		}
		return nil
	})
	byPoolRef := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		switch d := obj.(type) {
		case *modeldockv1alpha1.ClusterModel:
			if d.Spec.PoolRef != "" {
				return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: d.Spec.PoolRef}}}
			}
		case *modeldockv1alpha1.Model:
			if d.Spec.PoolRef != "" {
				return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: d.Spec.PoolRef}}}
			}
		}
		return nil
	})

	concurrency := r.MaxConcurrentReconciles
	if concurrency <= 0 {
		concurrency = 2
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&modeldockv1alpha1.ClusterModelPool{}, builder.WithPredicates(specOrDeletingPredicate())).
		Watches(&corev1.Namespace{}, affectedPools, builder.WithPredicates(namespaceChanged())).
		Watches(&corev1.PersistentVolume{}, byPoolLabel, builder.WithPredicates(managedPVChanged())).
		Watches(&corev1.PersistentVolumeClaim{}, byPoolLabel, builder.WithPredicates(managedPVCChanged())).
		Watches(&modeldockv1alpha1.ClusterModel{}, byPoolRef, builder.WithPredicates(deleteOnlyPredicate())).
		Watches(&modeldockv1alpha1.Model{}, byPoolRef, builder.WithPredicates(deleteOnlyPredicate())).
		WithOptions(ctrlpkg.Options{MaxConcurrentReconciles: concurrency}).
		Named("clustermodelpool").
		Complete(r)
}

func isManaged(obj client.Object) bool {
	return obj.GetLabels()[modeldockv1alpha1.LabelManaged] == modeldockv1alpha1.LabelManagedValue
}

func managedPVChanged() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return isManaged(e.Object) },
		DeleteFunc: func(e event.DeleteEvent) bool { return isManaged(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !isManaged(e.ObjectOld) && !isManaged(e.ObjectNew) {
				return false
			}
			oldPV, ok1 := e.ObjectOld.(*corev1.PersistentVolume)
			newPV, ok2 := e.ObjectNew.(*corev1.PersistentVolume)
			if !ok1 || !ok2 {
				return true
			}
			return !equality.Semantic.DeepEqual(oldPV.Labels, newPV.Labels) ||
				oldPV.DeletionTimestamp.IsZero() != newPV.DeletionTimestamp.IsZero() ||
				!slices.Equal(oldPV.Spec.MountOptions, newPV.Spec.MountOptions) ||
				oldPV.Spec.PersistentVolumeReclaimPolicy != newPV.Spec.PersistentVolumeReclaimPolicy ||
				!equality.Semantic.DeepEqual(oldPV.Spec.ClaimRef, newPV.Spec.ClaimRef) ||
				!equality.Semantic.DeepEqual(oldPV.Spec.PersistentVolumeSource, newPV.Spec.PersistentVolumeSource)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func managedPVCChanged() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return isManaged(e.Object) },
		DeleteFunc: func(e event.DeleteEvent) bool { return isManaged(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !isManaged(e.ObjectOld) && !isManaged(e.ObjectNew) {
				return false
			}
			oldPVC, ok1 := e.ObjectOld.(*corev1.PersistentVolumeClaim)
			newPVC, ok2 := e.ObjectNew.(*corev1.PersistentVolumeClaim)
			if !ok1 || !ok2 {
				return true
			}
			return !equality.Semantic.DeepEqual(oldPVC.Labels, newPVC.Labels) ||
				oldPVC.DeletionTimestamp.IsZero() != newPVC.DeletionTimestamp.IsZero() ||
				oldPVC.Spec.VolumeName != newPVC.Spec.VolumeName ||
				oldPVC.Status.Phase != newPVC.Status.Phase
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func deleteOnlyPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// namespaceChanged only passes namespace events that can change selection.
func namespaceChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			return !equality.Semantic.DeepEqual(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) ||
				e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero()
		},
	}
}
