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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/naming"
)

// ModelWarmupReconciler pre-reads a ClusterModel version on matching nodes and labels them.
type ModelWarmupReconciler struct {
	client.Client
	Scheme       *runtime.Scheme
	DefaultImage string
	WarmupIndex  *WarmupIndex
}

// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=modelwarmups,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=modelwarmups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=modelwarmups/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete

// Reconcile converges per-node warmup Jobs and node labels for one ModelWarmup.
func (r *ModelWarmupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	wu := &modeldockv1alpha1.ModelWarmup{}
	if err := r.Get(ctx, req.NamespacedName, wu); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !wu.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, wu)
	}
	if !controllerutil.ContainsFinalizer(wu, modeldockv1alpha1.FinalizerWarmupCleanup) {
		patch := client.MergeFrom(wu.DeepCopy())
		controllerutil.AddFinalizer(wu, modeldockv1alpha1.FinalizerWarmupCleanup)
		if err := r.Patch(ctx, wu, patch); err != nil {
			return ctrl.Result{}, err
		}
	}

	cm := &modeldockv1alpha1.ClusterModel{}
	if err := r.Get(ctx, types.NamespacedName{Name: wu.Spec.ModelRef.Name}, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, r.setStatus(ctx, wu, modeldockv1alpha1.WarmupPhaseFailed, 0, 0, "", metav1.Condition{
				Type:    modeldockv1alpha1.WarmupConditionReady,
				Status:  metav1.ConditionFalse,
				Reason:  "ModelNotFound",
				Message: fmt.Sprintf("ClusterModel %q not found", wu.Spec.ModelRef.Name),
			})
		}
		return ctrl.Result{}, err
	}
	ver, ok := cm.FindVersion(wu.Spec.ModelRef.Version)
	if !ok || !ver.Mountable() {
		return ctrl.Result{}, r.setStatus(ctx, wu, modeldockv1alpha1.WarmupPhaseFailed, 0, 0, "", metav1.Condition{
			Type:    modeldockv1alpha1.WarmupConditionReady,
			Status:  metav1.ConditionFalse,
			Reason:  "VersionNotReady",
			Message: fmt.Sprintf("ClusterModel %q version %q is not Ready", cm.Name, wu.Spec.ModelRef.Version),
		})
	}

	labelKey := naming.WarmupNodeLabelKey(cm.Name, wu.Spec.ModelRef.Version)

	nodeList := &corev1.NodeList{}
	listOpts := []client.ListOption{}
	if len(wu.Spec.NodeSelector) > 0 {
		listOpts = append(listOpts, client.MatchingLabelsSelector{Selector: labels.SelectorFromSet(wu.Spec.NodeSelector)})
	}
	if err := r.List(ctx, nodeList, listOpts...); err != nil {
		return ctrl.Result{}, err
	}

	var targetNodes []*corev1.Node
	for i := range nodeList.Items {
		n := &nodeList.Items[i]
		if isNodeReady(n) && !n.Spec.Unschedulable {
			targetNodes = append(targetNodes, n)
		}
	}
	slices.SortFunc(targetNodes, func(a, b *corev1.Node) int {
		if a.Name < b.Name {
			return -1
		}
		if a.Name > b.Name {
			return 1
		}
		return 0
	})

	var warmed, failed int32
	for _, node := range targetNodes {
		w, f, err := r.reconcileNodeWarmup(ctx, wu, cm, node, labelKey)
		if err != nil {
			return ctrl.Result{}, err
		}
		if w {
			warmed++
		}
		if f {
			failed++
		}
	}

	desired := int32(len(targetNodes))
	phase := modeldockv1alpha1.WarmupPhaseRunning
	cond := metav1.Condition{
		Type:    modeldockv1alpha1.WarmupConditionReady,
		Status:  metav1.ConditionFalse,
		Reason:  "Warming",
		Message: fmt.Sprintf("warmed %d/%d node(s)", warmed, desired),
	}
	switch {
	case desired == 0 || warmed == desired:
		phase = modeldockv1alpha1.WarmupPhaseCompleted
		cond.Status = metav1.ConditionTrue
		cond.Reason = "Completed"
		cond.Message = fmt.Sprintf("warmed %d/%d node(s)", warmed, desired)
	case failed > 0 && warmed+failed == desired:
		phase = modeldockv1alpha1.WarmupPhaseFailed
		cond.Reason = "Failed"
		cond.Message = fmt.Sprintf("warmup failed on %d/%d node(s)", failed, desired)
	}
	if warmed > 0 {
		r.WarmupIndex.Set(cm.Name, wu.Spec.ModelRef.Version, labelKey)
	} else {
		r.WarmupIndex.Delete(cm.Name, wu.Spec.ModelRef.Version)
	}
	return ctrl.Result{}, r.setStatus(ctx, wu, phase, desired, warmed, labelKey, cond)
}

func (r *ModelWarmupReconciler) reconcileNodeWarmup(
	ctx context.Context,
	wu *modeldockv1alpha1.ModelWarmup,
	cm *modeldockv1alpha1.ClusterModel,
	node *corev1.Node,
	labelKey string,
) (warmed, failed bool, err error) {
	if node.Labels[labelKey] == modeldockv1alpha1.LabelManagedValue {
		return true, false, nil
	}
	jobName := warmupJobName(wu.Name, node.Name)
	job := &batchv1.Job{}
	err = r.Get(ctx, types.NamespacedName{Namespace: wu.Spec.Namespace, Name: jobName}, job)
	if apierrors.IsNotFound(err) {
		job = r.buildWarmupJob(wu, cm, node.Name, jobName)
		if err := controllerutil.SetControllerReference(wu, job, r.Scheme); err != nil {
			return false, false, err
		}
		if err := r.Create(ctx, job); err != nil {
			return false, false, err
		}
		logf.FromContext(ctx).Info("Created ModelWarmup Job", "warmup", wu.Name, "node", node.Name, "job", job.Name)
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	for i := range job.Status.Conditions {
		c := &job.Status.Conditions[i]
		if c.Status != corev1.ConditionTrue {
			continue
		}
		switch c.Type {
		case batchv1.JobComplete:
			patch := client.MergeFrom(node.DeepCopy())
			if node.Labels == nil {
				node.Labels = map[string]string{}
			}
			node.Labels[labelKey] = modeldockv1alpha1.LabelManagedValue
			if err := r.Patch(ctx, node, patch); err != nil {
				return false, false, err
			}
			return true, false, nil
		case batchv1.JobFailed:
			return false, true, nil
		}
	}
	return false, false, nil
}

func (r *ModelWarmupReconciler) reconcileDelete(ctx context.Context, wu *modeldockv1alpha1.ModelWarmup) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(wu, modeldockv1alpha1.FinalizerWarmupCleanup) {
		return ctrl.Result{}, nil
	}
	labelKey := wu.Status.NodeLabelKey
	if labelKey == "" {
		labelKey = naming.WarmupNodeLabelKey(wu.Spec.ModelRef.Name, wu.Spec.ModelRef.Version)
	}
	nodes := &corev1.NodeList{}
	if err := r.List(ctx, nodes, client.MatchingLabels{labelKey: modeldockv1alpha1.LabelManagedValue}); err != nil {
		return ctrl.Result{}, err
	}
	for i := range nodes.Items {
		n := &nodes.Items[i]
		patch := client.MergeFrom(n.DeepCopy())
		delete(n.Labels, labelKey)
		if err := r.Patch(ctx, n, patch); err != nil {
			return ctrl.Result{}, err
		}
	}
	r.WarmupIndex.Delete(wu.Spec.ModelRef.Name, wu.Spec.ModelRef.Version)
	patch := client.MergeFrom(wu.DeepCopy())
	controllerutil.RemoveFinalizer(wu, modeldockv1alpha1.FinalizerWarmupCleanup)
	return ctrl.Result{}, r.Patch(ctx, wu, patch)
}

func isNodeReady(n *corev1.Node) bool {
	for i := range n.Status.Conditions {
		if n.Status.Conditions[i].Type == corev1.NodeReady {
			return n.Status.Conditions[i].Status == corev1.ConditionTrue
		}
	}
	return false
}

func warmupJobName(warmupName, nodeName string) string {
	sum := sha256.Sum256([]byte(warmupName + "/" + nodeName))
	return "mwarmup-" + hex.EncodeToString(sum[:])[:12]
}

func (r *ModelWarmupReconciler) buildWarmupJob(wu *modeldockv1alpha1.ModelWarmup, cm *modeldockv1alpha1.ClusterModel, nodeName, jobName string) *batchv1.Job {
	img := wu.Spec.Image
	if img == "" {
		img = r.DefaultImage
	}
	if img == "" {
		img = defaultPublishImage
	}
	cmd := []string{publishBinary, "warmup", "--dir=/model"}
	if wu.Spec.Mode == modeldockv1alpha1.WarmupModeCustomCommand && len(wu.Spec.Command) > 0 {
		cmd = wu.Spec.Command
	}
	backoff := int32(1)
	claimName := naming.ClaimName(cm.Spec.PoolRef)
	automount := false
	nonRoot := true
	userID := int64(65532)
	allowPriv := false
	roFS := true
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: wu.Spec.Namespace,
			Labels: map[string]string{
				modeldockv1alpha1.LabelManaged: modeldockv1alpha1.LabelManagedValue,
				modeldockv1alpha1.LabelPool:    cm.Spec.PoolRef,
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoff,
			TTLSecondsAfterFinished: wu.Spec.TTLSecondsAfterFinished,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					NodeName:                     nodeName,
					RestartPolicy:                corev1.RestartPolicyNever,
					AutomountServiceAccountToken: &automount,
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot:   &nonRoot,
						RunAsUser:      &userID,
						RunAsGroup:     &userID,
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Volumes: []corev1.Volume{{
						Name: "model-pool",
						VolumeSource: corev1.VolumeSource{
							PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
								ClaimName: claimName,
								ReadOnly:  true,
							},
						},
					}},
					Containers: []corev1.Container{{
						Name:    "warmup",
						Image:   img,
						Command: cmd,
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: &allowPriv,
							ReadOnlyRootFilesystem:   &roFS,
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
						},
						VolumeMounts: []corev1.VolumeMount{{
							Name:      "model-pool",
							MountPath: "/model",
							SubPath:   cm.SubPath(wu.Spec.ModelRef.Version),
							ReadOnly:  true,
						}},
					}},
				},
			},
		},
	}
}

func (r *ModelWarmupReconciler) setStatus(
	ctx context.Context,
	wu *modeldockv1alpha1.ModelWarmup,
	phase modeldockv1alpha1.WarmupPhase,
	desired, warmed int32,
	labelKey string,
	cond metav1.Condition,
) error {
	orig := wu.DeepCopy()
	wu.Status.ObservedGeneration = wu.Generation
	wu.Status.Phase = phase
	wu.Status.DesiredNodes = desired
	wu.Status.WarmedNodes = warmed
	wu.Status.NodeLabelKey = labelKey
	cond.ObservedGeneration = wu.Generation
	meta.SetStatusCondition(&wu.Status.Conditions, cond)
	return r.Status().Patch(ctx, wu, client.MergeFrom(orig))
}

// SetupWithManager sets up the controller with the Manager.
func (r *ModelWarmupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	byMatchingNode := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		node, ok := obj.(*corev1.Node)
		if !ok || !isNodeReady(node) || node.Spec.Unschedulable {
			return nil
		}
		list := &modeldockv1alpha1.ModelWarmupList{}
		if err := mgr.GetClient().List(ctx, list); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range list.Items {
			wu := &list.Items[i]
			if len(wu.Spec.NodeSelector) == 0 || labels.SelectorFromSet(wu.Spec.NodeSelector).Matches(labels.Set(node.Labels)) {
				reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: wu.Name}})
			}
		}
		return reqs
	})
	nodeReadyOrLabelsChanged := predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldN, ok1 := e.ObjectOld.(*corev1.Node)
			newN, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return false
			}
			return isNodeReady(oldN) != isNodeReady(newN) || oldN.Spec.Unschedulable != newN.Spec.Unschedulable
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&modeldockv1alpha1.ModelWarmup{}).
		Owns(&batchv1.Job{}).
		Watches(&corev1.Node{}, byMatchingNode, builder.WithPredicates(nodeReadyOrLabelsChanged)).
		Named("modelwarmup").
		Complete(r)
}
