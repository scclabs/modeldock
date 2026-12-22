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
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

const (
	defaultPublishImage         = "ghcr.io/scclabs/modeldock:latest"
	defaultMaxConcurrentPerPool = 2
	defaultSyncJobBackoffLimit  = int32(5)
	syncRequeueDelay            = 15 * time.Second
)

// ModelSyncJobReconciler orchestrates declarative download + publish Jobs for ModelSyncJob CRs.
type ModelSyncJobReconciler struct {
	client.Client
	Scheme               *runtime.Scheme
	DefaultImage         string
	SyncNamespace        string // when set, only ModelSyncJobs in this namespace are reconciled
	MaxConcurrentPerPool int
}

// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=modelsyncjobs,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=modelsyncjobs/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=modeldock.scclabs.dev,resources=clustermodels,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete

// Reconcile drives a ModelSyncJob to completion by creating and watching a batch/v1 Job.
func (r *ModelSyncJobReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	syncJob := &modeldockv1alpha1.ModelSyncJob{}
	if err := r.Get(ctx, req.NamespacedName, syncJob); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !syncJob.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	// Terminal phases do not re-run.
	if syncJob.Status.Phase == modeldockv1alpha1.SyncPhaseSucceeded || syncJob.Status.Phase == modeldockv1alpha1.SyncPhaseFailed {
		return ctrl.Result{}, nil
	}
	// S1: Restrict ModelSyncJob execution to the configured admin namespace when set.
	if r.SyncNamespace != "" && syncJob.Namespace != r.SyncNamespace {
		return ctrl.Result{}, r.setStatus(ctx, syncJob, modeldockv1alpha1.SyncPhaseFailed, "", "", metav1.Condition{
			Type:    modeldockv1alpha1.SyncConditionReady,
			Status:  metav1.ConditionFalse,
			Reason:  "ForbiddenNamespace",
			Message: fmt.Sprintf("ModelSyncJob is only permitted in namespace %q", r.SyncNamespace),
		})
	}

	// Ensure target ClusterModelPool exists.
	pool := &modeldockv1alpha1.ClusterModelPool{}
	if err := r.Get(ctx, types.NamespacedName{Name: syncJob.Spec.PoolRef}, pool); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, r.setStatus(ctx, syncJob, modeldockv1alpha1.SyncPhaseFailed, "", "", metav1.Condition{
				Type:    modeldockv1alpha1.SyncConditionReady,
				Status:  metav1.ConditionFalse,
				Reason:  reasonPoolNotFound,
				Message: fmt.Sprintf("ClusterModelPool %q not found", syncJob.Spec.PoolRef),
			})
		}
		return ctrl.Result{}, err
	}

	cm, alreadyReady, mismatch, err := r.ensureTargetClusterModel(ctx, syncJob)
	if err != nil {
		return ctrl.Result{}, err
	}
	if mismatch != "" {
		return ctrl.Result{}, r.setStatus(ctx, syncJob, modeldockv1alpha1.SyncPhaseFailed, "", "", metav1.Condition{
			Type:    modeldockv1alpha1.SyncConditionReady,
			Status:  metav1.ConditionFalse,
			Reason:  "PoolMismatch",
			Message: mismatch,
		})
	}
	if alreadyReady != nil {
		return ctrl.Result{}, r.setStatus(ctx, syncJob, modeldockv1alpha1.SyncPhaseSucceeded, "", alreadyReady.Digest, metav1.Condition{
			Type:    modeldockv1alpha1.SyncConditionReady,
			Status:  metav1.ConditionTrue,
			Reason:  "AlreadyPublished",
			Message: fmt.Sprintf("ClusterModel %s version %s is already Ready", cm.Name, syncJob.Spec.Version),
		})
	}

	jobName := "msync-" + syncJob.Name
	if len(jobName) > 63 {
		jobName = jobName[:63]
		jobName = strings.TrimRight(jobName, "-")
	}
	job := &batchv1.Job{}
	err = r.Get(ctx, types.NamespacedName{Namespace: syncJob.Namespace, Name: jobName}, job)
	if apierrors.IsNotFound(err) {
		// B2: Enforce per-pool concurrent sync job limit.
		maxConc := r.MaxConcurrentPerPool
		if maxConc <= 0 {
			maxConc = defaultMaxConcurrentPerPool
		}
		if running, err := r.runningSyncsForPool(ctx, syncJob.Namespace, syncJob.Spec.PoolRef, syncJob.Name); err != nil {
			return ctrl.Result{}, err
		} else if running >= maxConc {
			if err := r.setStatus(ctx, syncJob, modeldockv1alpha1.SyncPhasePending, "", "", metav1.Condition{
				Type:    modeldockv1alpha1.SyncConditionReady,
				Status:  metav1.ConditionFalse,
				Reason:  "Queued",
				Message: fmt.Sprintf("waiting for per-pool sync concurrency slot (%d/%d active)", running, maxConc),
			}); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: syncRequeueDelay}, nil
		}
		job = r.buildJob(syncJob, jobName)
		if err := controllerutil.SetControllerReference(syncJob, job, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Create(ctx, job); err != nil {
			return ctrl.Result{}, err
		}
		log.Info("Created ModelSyncJob batch Job", "job", job.Name, "model", syncJob.Spec.ModelName, "version", syncJob.Spec.Version)
		return ctrl.Result{}, r.setStatus(ctx, syncJob, modeldockv1alpha1.SyncPhaseRunning, job.Name, "", metav1.Condition{
			Type:    modeldockv1alpha1.SyncConditionReady,
			Status:  metav1.ConditionFalse,
			Reason:  "Running",
			Message: fmt.Sprintf("Sync Job %s is running", job.Name),
		})
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	// Reflect batch/v1 Job status.
	for i := range job.Status.Conditions {
		c := &job.Status.Conditions[i]
		if c.Status != corev1.ConditionTrue {
			continue
		}
		switch c.Type {
		case batchv1.JobComplete:
			digest := ""
			if err := r.Get(ctx, types.NamespacedName{Name: syncJob.Spec.ModelName}, cm); err == nil {
				if v, ok := cm.FindVersion(syncJob.Spec.Version); ok {
					digest = v.Digest
				}
			}
			return ctrl.Result{}, r.setStatus(ctx, syncJob, modeldockv1alpha1.SyncPhaseSucceeded, job.Name, digest, metav1.Condition{
				Type:    modeldockv1alpha1.SyncConditionReady,
				Status:  metav1.ConditionTrue,
				Reason:  "Succeeded",
				Message: fmt.Sprintf("Published %s/%s", syncJob.Spec.ModelName, syncJob.Spec.Version),
			})
		case batchv1.JobFailed:
			return ctrl.Result{}, r.setStatus(ctx, syncJob, modeldockv1alpha1.SyncPhaseFailed, job.Name, "", metav1.Condition{
				Type:    modeldockv1alpha1.SyncConditionReady,
				Status:  metav1.ConditionFalse,
				Reason:  "JobFailed",
				Message: c.Message,
			})
		}
	}

	return ctrl.Result{}, r.setStatus(ctx, syncJob, modeldockv1alpha1.SyncPhaseRunning, job.Name, "", metav1.Condition{
		Type:    modeldockv1alpha1.SyncConditionReady,
		Status:  metav1.ConditionFalse,
		Reason:  "Running",
		Message: fmt.Sprintf("Sync Job %s is running", job.Name),
	})
}

func (r *ModelSyncJobReconciler) buildJob(sj *modeldockv1alpha1.ModelSyncJob, jobName string) *batchv1.Job {
	img := sj.Spec.Image
	if img == "" {
		img = r.DefaultImage
	}
	if img == "" {
		img = defaultPublishImage
	}
	concurrency := sj.Spec.Options.Concurrency
	if concurrency <= 0 {
		concurrency = 4
	}

	dlArgs := []string{
		"download",
		"--root=/pool",
		"--model=" + sj.Spec.ModelName,
		"--version=" + sj.Spec.Version,
		"--provider=" + string(sj.Spec.Source.Provider),
		"--concurrency=" + strconv.Itoa(int(concurrency)),
	}
	if sj.Spec.Source.RepoID != "" {
		dlArgs = append(dlArgs, "--repo-id="+sj.Spec.Source.RepoID)
	}
	if sj.Spec.Source.Revision != "" {
		dlArgs = append(dlArgs, "--revision="+sj.Spec.Source.Revision)
	}
	if sj.Spec.Source.Endpoint != "" {
		dlArgs = append(dlArgs, "--endpoint="+sj.Spec.Source.Endpoint)
	}
	if sj.Spec.Source.Bucket != "" {
		dlArgs = append(dlArgs, "--bucket="+sj.Spec.Source.Bucket)
	}
	if sj.Spec.Source.Prefix != "" {
		dlArgs = append(dlArgs, "--prefix="+sj.Spec.Source.Prefix)
	}
	if sj.Spec.Source.Region != "" {
		dlArgs = append(dlArgs, "--region="+sj.Spec.Source.Region)
	}
	if len(sj.Spec.Source.Include) > 0 {
		dlArgs = append(dlArgs, "--include="+strings.Join(sj.Spec.Source.Include, ","))
	}
	if len(sj.Spec.Source.Exclude) > 0 {
		dlArgs = append(dlArgs, "--exclude="+strings.Join(sj.Spec.Source.Exclude, ","))
	}
	if sj.Spec.Options.IncludeTrainingStates {
		dlArgs = append(dlArgs, "--include-training-states")
	}

	pubArgs := []string{
		"publish",
		"--root=/pool",
		"--model=" + sj.Spec.ModelName,
		"--version=" + sj.Spec.Version,
		"--register",
		"--concurrency=" + strconv.Itoa(int(concurrency)),
	}
	if sj.Spec.SetDefault {
		pubArgs = append(pubArgs, "--set-default")
	}
	if sj.Spec.Options.Dedup {
		pubArgs = append(pubArgs, "--dedup")
	}
	if sj.Spec.Options.AllowUnsafeFormats {
		pubArgs = append(pubArgs, "--allow-unsafe-formats")
	}
	if sj.Spec.Options.IncludeTrainingStates {
		pubArgs = append(pubArgs, "--include-training-states")
	}
	if sj.Spec.ArtifactType != "" {
		pubArgs = append(pubArgs, "--artifact-type="+string(sj.Spec.ArtifactType))
	}

	var envFrom []corev1.EnvFromSource
	if sj.Spec.Source.SecretRef != nil && sj.Spec.Source.SecretRef.Name != "" {
		envFrom = append(envFrom, corev1.EnvFromSource{
			SecretRef: &corev1.SecretEnvSource{LocalObjectReference: *sj.Spec.Source.SecretRef},
		})
	}

	volMount := corev1.VolumeMount{Name: "pool", MountPath: "/pool"}
	backoff := defaultSyncJobBackoffLimit
	nonRoot := true
	userID := int64(65532)
	allowPriv := false
	roFS := true
	podSec := &corev1.PodSecurityContext{
		RunAsNonRoot:   &nonRoot,
		RunAsUser:      &userID,
		RunAsGroup:     &userID,
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	containerSec := &corev1.SecurityContext{
		AllowPrivilegeEscalation: &allowPriv,
		ReadOnlyRootFilesystem:   &roFS,
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: sj.Namespace,
			Labels: map[string]string{
				modeldockv1alpha1.LabelManaged: modeldockv1alpha1.LabelManagedValue,
				modeldockv1alpha1.LabelPool:    sj.Spec.PoolRef,
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoff,
			TTLSecondsAfterFinished: sj.Spec.TTLSecondsAfterFinished,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy:      corev1.RestartPolicyOnFailure,
					ServiceAccountName: sj.Spec.ServiceAccountName,
					SecurityContext:    podSec,
					Volumes: []corev1.Volume{{
						Name:         "pool",
						VolumeSource: sj.Spec.RWVolumeSource,
					}},
					InitContainers: []corev1.Container{{
						Name:            "download",
						Image:           img,
						Command:         []string{publishBinary},
						Args:            dlArgs,
						EnvFrom:         envFrom,
						SecurityContext: containerSec,
						VolumeMounts:    []corev1.VolumeMount{volMount},
					}},
					Containers: []corev1.Container{{
						Name:            "publish",
						Image:           img,
						Command:         []string{publishBinary},
						Args:            pubArgs,
						SecurityContext: containerSec,
						VolumeMounts:    []corev1.VolumeMount{volMount},
					}},
				},
			},
		},
	}
}

func (r *ModelSyncJobReconciler) ensureTargetClusterModel(
	ctx context.Context,
	syncJob *modeldockv1alpha1.ModelSyncJob,
) (*modeldockv1alpha1.ClusterModel, *modeldockv1alpha1.ModelVersion, string, error) {
	cm := &modeldockv1alpha1.ClusterModel{}
	err := r.Get(ctx, types.NamespacedName{Name: syncJob.Spec.ModelName}, cm)
	if apierrors.IsNotFound(err) {
		displayName := syncJob.Spec.DisplayName
		if displayName == "" {
			displayName = syncJob.Spec.ModelName
		}
		cat := syncJob.Spec.Category
		if cat == "" {
			cat = modeldockv1alpha1.CategoryLLM
		}
		artType := syncJob.Spec.ArtifactType
		if artType == "" {
			artType = modeldockv1alpha1.ArtifactTypeFullWeight
		}
		cm = &modeldockv1alpha1.ClusterModel{
			ObjectMeta: metav1.ObjectMeta{Name: syncJob.Spec.ModelName},
			Spec: modeldockv1alpha1.ClusterModelSpec{
				DisplayName:  displayName,
				Category:     cat,
				PoolRef:      syncJob.Spec.PoolRef,
				ArtifactType: artType,
				Versions: []modeldockv1alpha1.ModelVersion{{
					Version: syncJob.Spec.Version,
					State:   modeldockv1alpha1.VersionStatePreparing,
				}},
			},
		}
		if err := r.Create(ctx, cm); err != nil && !apierrors.IsAlreadyExists(err) {
			return nil, nil, "", err
		}
		return cm, nil, "", nil
	}
	if err != nil {
		return nil, nil, "", err
	}
	if cm.Spec.PoolRef != syncJob.Spec.PoolRef {
		return cm, nil, fmt.Sprintf("ClusterModel %s belongs to pool %q, not %q", cm.Name, cm.Spec.PoolRef, syncJob.Spec.PoolRef), nil
	}
	if existing, ok := cm.FindVersion(syncJob.Spec.Version); ok && existing.State == modeldockv1alpha1.VersionStateReady && syncJob.Status.JobName == "" {
		return cm, &existing, "", nil
	}
	return cm, nil, "", nil
}

func (r *ModelSyncJobReconciler) runningSyncsForPool(ctx context.Context, namespace, pool, selfName string) (int, error) {
	list := &modeldockv1alpha1.ModelSyncJobList{}
	if err := r.List(ctx, list, client.InNamespace(namespace)); err != nil {
		return 0, err
	}
	n := 0
	for i := range list.Items {
		item := &list.Items[i]
		if item.Name != selfName && item.Spec.PoolRef == pool && item.Status.Phase == modeldockv1alpha1.SyncPhaseRunning {
			n++
		}
	}
	return n, nil
}

func (r *ModelSyncJobReconciler) setStatus(
	ctx context.Context,
	sj *modeldockv1alpha1.ModelSyncJob,
	phase modeldockv1alpha1.SyncPhase,
	jobName, digest string,
	cond metav1.Condition,
) error {
	orig := sj.DeepCopy()
	now := metav1.Now()
	sj.Status.ObservedGeneration = sj.Generation
	sj.Status.Phase = phase
	if jobName != "" {
		sj.Status.JobName = jobName
	}
	if digest != "" {
		sj.Status.Digest = digest
	}
	if sj.Status.StartedAt == nil && phase == modeldockv1alpha1.SyncPhaseRunning {
		sj.Status.StartedAt = &now
	}
	if (phase == modeldockv1alpha1.SyncPhaseSucceeded || phase == modeldockv1alpha1.SyncPhaseFailed) && sj.Status.CompletedAt == nil {
		sj.Status.CompletedAt = &now
	}
	cond.ObservedGeneration = sj.Generation
	meta.SetStatusCondition(&sj.Status.Conditions, cond)
	return r.Status().Patch(ctx, sj, client.MergeFrom(orig))
}

// SetupWithManager sets up the controller with the Manager.
func (r *ModelSyncJobReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&modeldockv1alpha1.ModelSyncJob{}).
		Owns(&batchv1.Job{}).
		Named("modelsyncjob").
		Complete(r)
}
