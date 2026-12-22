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

// Package v1 contains the Pod mutating webhook that injects model mounts.
package v1

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/metrics"
	"github.com/scclabs/modeldock/internal/mounts"
	"github.com/scclabs/modeldock/internal/naming"
	"github.com/scclabs/modeldock/internal/selection"
)

// PodMutatorPath is where the pod webhook is served.
const PodMutatorPath = "/mutate--v1-pod"

// kindPoolRoot marks the pseudo entry that only carries MODELDOCK_MODELS_DIR
// for a "*" pool mount; it is never recorded in the resolved annotation.
const kindPoolRoot = "PoolRoot"

var podlog = logf.Log.WithName("pod-mutator")

// SetupPodWebhookWithManager registers the pod mutator.
func SetupPodWebhookWithManager(mgr ctrl.Manager, excluded selection.Excluded, warmupLookup func(model, version string) (string, bool)) error {
	mgr.GetWebhookServer().Register(PodMutatorPath, &webhook.Admission{Handler: &PodMutator{
		Client:       mgr.GetClient(),
		Decoder:      admission.NewDecoder(mgr.GetScheme()),
		Excluded:     excluded,
		WarmupLookup: warmupLookup,
	}})
	return nil
}

// +kubebuilder:webhook:path=/mutate--v1-pod,mutating=true,failurePolicy=fail,sideEffects=None,groups="",resources=pods,verbs=create,versions=v1,name=pod-mutator.modeldock.scclabs.dev,admissionReviewVersions=v1,reinvocationPolicy=Never

// PodMutator injects model volumes, mounts and env into annotated pods.
// It never creates objects: a pod whose shadow claim is not there yet stays
// Pending until the controller projects the pool.
type PodMutator struct {
	Client       client.Reader
	Decoder      admission.Decoder
	Excluded     selection.Excluded
	WarmupLookup func(model, version string) (string, bool)
}

// entry is one resolved volumeMount.
type entry struct {
	resolved       modeldockv1alpha1.ResolvedMount
	env            string
	extraEnv       []corev1.EnvVar
	model          string
	modelKind      modeldockv1alpha1.MountKind
	baseRef        *modeldockv1alpha1.ModelReference
	containers     []string
	warmupLabelKey string
}

// Handle implements admission.Handler.
func (m *PodMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	start := time.Now()
	defer func() {
		metrics.WebhookDurationSeconds.WithLabelValues("pod-mutator").Observe(time.Since(start).Seconds())
	}()

	pod := &corev1.Pod{}
	if err := m.Decoder.Decode(req, pod); err != nil {
		metrics.WebhookRequestsTotal.WithLabelValues("pod-mutator", "errored", "decode").Inc()
		return admission.Errored(http.StatusBadRequest, err)
	}
	// Never trust pre-populated output annotations on Pod creation; doing so
	// would let a tenant bypass mount validation and read-only enforcement.
	if _, forged := pod.Annotations[modeldockv1alpha1.AnnotationInjected]; forged {
		metrics.WebhookRequestsTotal.WithLabelValues("pod-mutator", "denied", "forged_annotation").Inc()
		return admission.Denied(fmt.Sprintf("annotation %s is reserved and cannot be set on pod creation", modeldockv1alpha1.AnnotationInjected))
	}
	if _, forged := pod.Annotations[modeldockv1alpha1.AnnotationResolved]; forged {
		metrics.WebhookRequestsTotal.WithLabelValues("pod-mutator", "denied", "forged_annotation").Inc()
		return admission.Denied(fmt.Sprintf("annotation %s is reserved and cannot be set on pod creation", modeldockv1alpha1.AnnotationResolved))
	}
	raw, ok := pod.Annotations[modeldockv1alpha1.AnnotationMounts]
	if !ok {
		return admission.Allowed("")
	}

	entries, warnings, err := m.resolve(ctx, req.Namespace, raw, pod.Annotations)
	if err != nil {
		if apierrors.IsNotFound(err) || isDenial(err) {
			metrics.WebhookRequestsTotal.WithLabelValues("pod-mutator", "denied", "validation").Inc()
			return admission.Denied(err.Error())
		}
		metrics.WebhookRequestsTotal.WithLabelValues("pod-mutator", "errored", "internal").Inc()
		podlog.Error(err, "Failed to resolve model mounts", "namespace", req.Namespace)
		return admission.Errored(http.StatusInternalServerError, err)
	}
	if err := inject(pod, entries); err != nil {
		metrics.WebhookRequestsTotal.WithLabelValues("pod-mutator", "denied", "inject").Inc()
		return admission.Denied(err.Error())
	}

	out, err := json.Marshal(pod)
	if err != nil {
		metrics.WebhookRequestsTotal.WithLabelValues("pod-mutator", "errored", "marshal").Inc()
		return admission.Errored(http.StatusInternalServerError, err)
	}
	for i := range entries {
		e := &entries[i]
		if e.resolved.Kind != kindPoolRoot && e.model != "" {
			metrics.ModelMountInjectionsTotal.WithLabelValues(e.resolved.Pool, e.resolved.Kind, e.model, e.resolved.Version).Inc()
		}
	}
	if len(warnings) > 0 {
		metrics.WebhookRequestsTotal.WithLabelValues("pod-mutator", "warned", "ok").Inc()
	} else {
		metrics.WebhookRequestsTotal.WithLabelValues("pod-mutator", "allowed", "ok").Inc()
	}
	resp := admission.PatchResponseFromRaw(req.Object.Raw, out)
	resp.Warnings = warnings
	return resp
}

type denial struct{ msg string }

func (d denial) Error() string { return d.msg }

func deny(format string, args ...any) error { return denial{fmt.Sprintf(format, args...)} }

func isDenial(err error) bool {
	_, ok := err.(denial)
	return ok
}

// resolve turns the annotation into concrete mounts.
func (m *PodMutator) resolve(ctx context.Context, namespace, raw string, podAnnotations map[string]string) ([]entry, []string, error) {
	reqs, err := mounts.Parse(raw)
	if err != nil {
		return nil, nil, deny("%v", err)
	}
	if namespace == "" || m.Excluded.Has(namespace) {
		return nil, nil, deny("namespace %q is excluded from modeldock mounts", namespace)
	}
	ns := &corev1.Namespace{}
	if err := m.Client.Get(ctx, types.NamespacedName{Name: namespace}, ns); err != nil {
		return nil, nil, err
	}

	var (
		entries  []entry
		warnings []string
	)
	for _, r := range reqs {
		switch {
		case r.Name != "" && r.Kind == modeldockv1alpha1.MountKindModel:
			e, warns, err := m.resolveNamespacedModel(ctx, ns, r)
			if err != nil {
				return nil, nil, err
			}
			warnings = append(warnings, warns...)
			entries = append(entries, e)
		case r.Name != "":
			e, warns, err := m.resolveModel(ctx, ns, r, podAnnotations)
			if err != nil {
				return nil, nil, err
			}
			warnings = append(warnings, warns...)
			entries = append(entries, e)
		case r.Pool == modeldockv1alpha1.PoolWildcard:
			es, err := m.resolveAllPools(ctx, ns, r)
			if err != nil {
				return nil, nil, err
			}
			entries = append(entries, es...)
		default:
			pool, err := m.usablePool(ctx, ns, r.Pool, modeldockv1alpha1.PoolPurposePublic)
			if err != nil {
				return nil, nil, err
			}
			entries = append(entries, entry{
				resolved:   modeldockv1alpha1.ResolvedMount{Kind: "Pool", Pool: pool.Name, MountPath: r.MountPath},
				env:        naming.PoolEnv(pool.Name),
				containers: r.ContainerNames,
			})
		}
	}
	if err := checkConflicts(entries); err != nil {
		return nil, nil, err
	}
	baseWarnings, err := checkBaseModels(entries)
	if err != nil {
		return nil, nil, err
	}
	m.attachWarmupHints(ctx, entries)
	return entries, append(warnings, baseWarnings...), nil
}

// checkBaseModels makes sure a LoRA adapter or draft model mounted next to
// its base model gets exactly the base version it was built for, so a
// serving pod never loads an incompatible pair.
func checkBaseModels(entries []entry) ([]string, error) {
	hasBaseRef := false
	for i := range entries {
		if entries[i].baseRef != nil {
			hasBaseRef = true
			break
		}
	}
	if !hasBaseRef {
		return nil, nil
	}
	type modelKey struct {
		kind modeldockv1alpha1.MountKind
		name string
	}
	mounted := make(map[modelKey]string, len(entries))
	for i := range entries {
		if entries[i].model != "" {
			mounted[modelKey{kind: entries[i].modelKind, name: entries[i].model}] = entries[i].resolved.Version
		}
	}
	var warnings []string
	for i := range entries {
		e := &entries[i]
		if e.baseRef == nil {
			continue
		}
		got, ok := mounted[modelKey{kind: e.baseRef.EffectiveKind(), name: e.baseRef.Name}]
		switch {
		case !ok:
			warnings = append(warnings, fmt.Sprintf(
				"%s %q is a %s for %s/%s, which is not mounted by this pod",
				e.modelKind, e.model, e.resolved.ArtifactType, e.baseRef.Name, e.baseRef.Version))
		case got != e.baseRef.Version:
			return nil, deny("%s %q requires base model %s version %q, but version %q is mounted",
				e.modelKind, e.model, e.baseRef.Name, e.baseRef.Version, got)
		}
	}
	return warnings, nil
}

func (m *PodMutator) resolveModel(ctx context.Context, ns *corev1.Namespace, r modeldockv1alpha1.MountRequest, podAnnotations map[string]string) (entry, []string, error) {
	cm := &modeldockv1alpha1.ClusterModel{}
	if err := m.Client.Get(ctx, types.NamespacedName{Name: r.Name}, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return entry{}, nil, deny("ClusterModel %q not found", r.Name)
		}
		return entry{}, nil, err
	}
	if err := checkAccessPolicy(cm, ns, podAnnotations); err != nil {
		return entry{}, nil, err
	}
	version := r.Version
	if version == "" {
		version = cm.Spec.DefaultVersion
	}
	if version == "" {
		return entry{}, nil, deny("ClusterModel %q has no defaultVersion; set version explicitly", r.Name)
	}
	v, ok := cm.FindVersion(version)
	if !ok {
		return entry{}, nil, deny("ClusterModel %q has no version %q", r.Name, version)
	}
	if !v.Mountable() {
		return entry{}, nil, deny("ClusterModel %q version %q is %s and cannot be mounted yet", r.Name, version, v.State)
	}
	pool, err := m.usablePool(ctx, ns, cm.Spec.PoolRef, modeldockv1alpha1.PoolPurposePublic)
	if err != nil {
		return entry{}, nil, err
	}
	var warns []string
	if v.State == modeldockv1alpha1.VersionStateDeprecated {
		warns = append(warns, fmt.Sprintf("ClusterModel %q version %q is deprecated", r.Name, version))
	}
	if v.UnsafeSerialization {
		warns = append(warns, fmt.Sprintf("ClusterModel %q version %q contains pickle weights that can execute code when loaded", r.Name, version))
	}
	subPath := cm.SubPath(version)
	if err := mounts.ValidateSubPath(subPath); err != nil {
		return entry{}, nil, deny("ClusterModel %q invalid subPath: %v", cm.Name, err)
	}
	e := entry{
		resolved: modeldockv1alpha1.ResolvedMount{
			Kind: string(modeldockv1alpha1.MountKindClusterModel), Name: cm.Name, Version: version,
			ArtifactType: string(cm.EffectiveArtifactType()), Digest: v.Digest,
			Pool: pool.Name, SubPath: subPath, MountPath: r.MountPath,
		},
		env:        naming.ModelEnv(cm.Name),
		model:      cm.Name,
		modelKind:  modeldockv1alpha1.MountKindClusterModel,
		containers: r.ContainerNames,
	}
	if r.InjectServingEnv {
		e.extraEnv = buildServingEnv(cm.Name, v)
	}
	if cm.EffectiveArtifactType() != modeldockv1alpha1.ArtifactTypeFullWeight {
		e.baseRef = cm.Spec.BaseModelRef
	}
	return e, warns, nil
}

func (m *PodMutator) resolveNamespacedModel(ctx context.Context, ns *corev1.Namespace, r modeldockv1alpha1.MountRequest) (entry, []string, error) {
	nm := &modeldockv1alpha1.Model{}
	if err := m.Client.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: r.Name}, nm); err != nil {
		if apierrors.IsNotFound(err) {
			return entry{}, nil, deny("Model %q not found in namespace %q", r.Name, ns.Name)
		}
		return entry{}, nil, err
	}
	version := r.Version
	if version == "" {
		version = nm.Spec.DefaultVersion
	}
	if version == "" {
		return entry{}, nil, deny("Model %q has no defaultVersion; set version explicitly", r.Name)
	}
	v, ok := nm.FindVersion(version)
	if !ok {
		return entry{}, nil, deny("Model %q has no version %q", r.Name, version)
	}
	if !v.Mountable() {
		return entry{}, nil, deny("Model %q version %q is %s and cannot be mounted yet", r.Name, version, v.State)
	}
	pool, err := m.usablePool(ctx, ns, nm.Spec.PoolRef, modeldockv1alpha1.PoolPurposeTenantManaged)
	if err != nil {
		return entry{}, nil, err
	}
	var warns []string
	if v.State == modeldockv1alpha1.VersionStateDeprecated {
		warns = append(warns, fmt.Sprintf("Model %q version %q is deprecated", r.Name, version))
	}
	if v.UnsafeSerialization {
		warns = append(warns, fmt.Sprintf("Model %q version %q contains pickle weights that can execute code when loaded", r.Name, version))
	}
	subPath := nm.SubPath(version)
	if err := mounts.ValidateSubPath(subPath); err != nil {
		return entry{}, nil, deny("Model %q invalid subPath: %v", nm.Name, err)
	}
	e := entry{
		resolved: modeldockv1alpha1.ResolvedMount{
			Kind: string(modeldockv1alpha1.MountKindModel), Name: nm.Name, Version: version,
			ArtifactType: string(nm.EffectiveArtifactType()), Digest: v.Digest,
			Pool: pool.Name, SubPath: subPath, MountPath: r.MountPath,
		},
		env:        naming.ModelEnv(nm.Name),
		model:      nm.Name,
		modelKind:  modeldockv1alpha1.MountKindModel,
		containers: r.ContainerNames,
	}
	if r.InjectServingEnv {
		e.extraEnv = buildServingEnv(nm.Name, v)
	}
	if nm.EffectiveArtifactType() != modeldockv1alpha1.ArtifactTypeFullWeight {
		e.baseRef = nm.Spec.BaseModelRef
	}
	return e, warns, nil
}

func checkAccessPolicy(cm *modeldockv1alpha1.ClusterModel, ns *corev1.Namespace, podAnnotations map[string]string) error {
	ap := cm.Spec.AccessPolicy
	if ap == nil {
		return nil
	}
	if ap.NamespaceSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(ap.NamespaceSelector)
		if err != nil {
			return deny("ClusterModel %q has invalid accessPolicy.namespaceSelector: %v", cm.Name, err)
		}
		if !sel.Matches(labels.Set(ns.Labels)) {
			return deny("ClusterModel %q accessPolicy forbids mounting in namespace %q", cm.Name, ns.Name)
		}
	}
	if ap.RequireLicenseAcceptance {
		val := strings.TrimSpace(podAnnotations[modeldockv1alpha1.AnnotationAcceptLicense])
		accepted := val == modeldockv1alpha1.LabelManagedValue
		if !accepted && val != "" {
			for item := range strings.SplitSeq(val, ",") {
				if strings.TrimSpace(item) == cm.Name {
					accepted = true
					break
				}
			}
		}
		if !accepted {
			return deny("ClusterModel %q requires license acceptance via annotation %s", cm.Name, modeldockv1alpha1.AnnotationAcceptLicense)
		}
	}
	return nil
}

func buildServingEnv(modelName string, v modeldockv1alpha1.ModelVersion) []corev1.EnvVar {
	prefix := naming.ModelEnvPrefix(modelName)
	envs := []corev1.EnvVar{
		{Name: prefix + "VERSION", Value: v.Version},
	}
	if v.Digest != "" {
		envs = append(envs, corev1.EnvVar{Name: prefix + "DIGEST", Value: v.Digest})
	}
	if sp := v.ServingProfile; sp != nil {
		if sp.RecommendedEngine != "" {
			envs = append(envs, corev1.EnvVar{Name: prefix + "RECOMMENDED_ENGINE", Value: sp.RecommendedEngine})
		}
		if sp.RecommendedTensorParallel > 0 {
			envs = append(envs, corev1.EnvVar{Name: prefix + "RECOMMENDED_TP", Value: strconv.Itoa(int(sp.RecommendedTensorParallel))})
		}
		if sp.MaxPositionEmbeddings > 0 {
			envs = append(envs, corev1.EnvVar{Name: prefix + "MAX_MODEL_LEN", Value: strconv.Itoa(int(sp.MaxPositionEmbeddings))})
		}
		envs = append(envs, corev1.EnvVar{Name: prefix + "TRUST_REMOTE_CODE", Value: strconv.FormatBool(sp.RequiresTrustRemoteCode)})
	}
	return envs
}

func (m *PodMutator) attachWarmupHints(ctx context.Context, entries []entry) {
	hasClusterModel := false
	for i := range entries {
		if entries[i].modelKind == modeldockv1alpha1.MountKindClusterModel {
			hasClusterModel = true
			break
		}
	}
	if !hasClusterModel {
		return
	}
	// Fast path: O(1) lock-free WarmupIndex lookup (zero List, zero allocs).
	if m.WarmupLookup != nil {
		for i := range entries {
			if entries[i].modelKind == modeldockv1alpha1.MountKindClusterModel {
				if key, ok := m.WarmupLookup(entries[i].model, entries[i].resolved.Version); ok {
					entries[i].warmupLabelKey = key
				}
			}
		}
		return
	}
	warmups := &modeldockv1alpha1.ModelWarmupList{}
	if err := m.Client.List(ctx, warmups); err != nil {
		return
	}
	warmed := map[string]string{}
	for i := range warmups.Items {
		w := &warmups.Items[i]
		if w.Status.WarmedNodes > 0 && w.Status.NodeLabelKey != "" {
			warmed[w.Spec.ModelRef.Name+"/"+w.Spec.ModelRef.Version] = w.Status.NodeLabelKey
		}
	}
	for i := range entries {
		if entries[i].modelKind == modeldockv1alpha1.MountKindClusterModel {
			if key, ok := warmed[entries[i].model+"/"+entries[i].resolved.Version]; ok {
				entries[i].warmupLabelKey = key
			}
		}
	}
}

func (m *PodMutator) resolveAllPools(ctx context.Context, ns *corev1.Namespace, r modeldockv1alpha1.MountRequest) ([]entry, error) {
	pools := &modeldockv1alpha1.ClusterModelPoolList{}
	if err := m.Client.List(ctx, pools); err != nil {
		return nil, err
	}
	var out []entry
	for i := range pools.Items {
		p := &pools.Items[i]
		if !p.DeletionTimestamp.IsZero() || p.EffectivePurpose() != modeldockv1alpha1.PoolPurposePublic {
			continue
		}
		ok, err := selection.Selects(p, ns, m.Excluded)
		if err != nil || !ok {
			continue
		}
		mp := r.MountPath + "/" + p.Name
		out = append(out, entry{
			resolved:   modeldockv1alpha1.ResolvedMount{Kind: "Pool", Pool: p.Name, MountPath: mp},
			env:        naming.PoolEnv(p.Name),
			containers: r.ContainerNames,
		})
	}
	if len(out) == 0 {
		return nil, deny("no ClusterModelPool is available in namespace %q", ns.Name)
	}
	slices.SortFunc(out, func(a, b entry) int { return strings.Compare(a.resolved.Pool, b.resolved.Pool) })
	// The parent directory is exported once for discovery.
	out = append(out, entry{
		resolved:   modeldockv1alpha1.ResolvedMount{Kind: kindPoolRoot, MountPath: r.MountPath},
		env:        naming.ModelsRootEnv,
		containers: r.ContainerNames,
	})
	return out, nil
}

// usablePool returns the pool if pods in ns may mount it for the expected purpose.
func (m *PodMutator) usablePool(ctx context.Context, ns *corev1.Namespace, name string, expectedPurpose modeldockv1alpha1.PoolPurpose) (*modeldockv1alpha1.ClusterModelPool, error) {
	pool := &modeldockv1alpha1.ClusterModelPool{}
	if err := m.Client.Get(ctx, types.NamespacedName{Name: name}, pool); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, deny("ClusterModelPool %q not found", name)
		}
		return nil, err
	}
	if pool.EffectivePurpose() != expectedPurpose {
		return nil, deny("ClusterModelPool %q has purpose %s, expected %s", name, pool.EffectivePurpose(), expectedPurpose)
	}
	if !pool.DeletionTimestamp.IsZero() {
		return nil, deny("ClusterModelPool %q is being deleted", name)
	}
	ok, err := selection.Selects(pool, ns, m.Excluded)
	if err != nil {
		return nil, deny("ClusterModelPool %q: %v", name, err)
	}
	if !ok {
		return nil, deny("ClusterModelPool %q is not available in namespace %q (namespace does not match its namespaceSelector)", name, ns.Name)
	}
	return pool, nil
}

// checkConflicts rejects duplicate models, env names and overlapping paths.
func checkConflicts(entries []entry) error {
	type modelKey struct {
		kind modeldockv1alpha1.MountKind
		name string
	}
	models := make(map[modelKey]struct{}, len(entries))
	envs := make(map[string]struct{}, len(entries))
	mountPaths := make([]string, 0, len(entries))
	for i := range entries {
		e := &entries[i]
		if e.model != "" {
			mk := modelKey{kind: e.modelKind, name: e.model}
			if _, dup := models[mk]; dup {
				return deny("%s %q is requested more than once", e.modelKind, e.model)
			}
			models[mk] = struct{}{}
		}
		if _, dup := envs[e.env]; dup {
			return deny("mounts produce the environment variable %s more than once", e.env)
		}
		envs[e.env] = struct{}{}
		if e.resolved.Kind != kindPoolRoot {
			mountPaths = append(mountPaths, e.resolved.MountPath)
		}
	}
	if len(mountPaths) <= 1 {
		return nil
	}
	// Sort with '/' ordered before all other bytes so any ancestor path precedes
	// all of its descendants before any sibling (e.g. /a < /a/b < /a-c).
	slices.SortFunc(mountPaths, cmpMountPath)
	for i := 1; i < len(mountPaths); i++ {
		if mounts.Overlap(mountPaths[i-1], mountPaths[i]) {
			return deny("mountPath %q overlaps %q", mountPaths[i-1], mountPaths[i])
		}
	}
	return nil
}

func cmpMountPath(a, b string) int {
	n := min(len(a), len(b))
	for i := range n {
		ca, cb := a[i], b[i]
		if ca == cb {
			continue
		}
		if ca == '/' {
			return -1
		}
		if cb == '/' {
			return 1
		}
		if ca < cb {
			return -1
		}
		return 1
	}
	return len(a) - len(b)
}

type containerState struct {
	envNames   map[string]struct{}
	cleanPaths []string
}

func injectVolumes(pod *corev1.Pod, entries []entry) (map[string]struct{}, error) {
	volByName := make(map[string]int, len(pod.Spec.Volumes)+len(entries))
	poolVolNames := map[string]struct{}{}
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		volByName[v.Name] = i
		if v.PersistentVolumeClaim != nil && strings.HasPrefix(v.PersistentVolumeClaim.ClaimName, naming.ClaimPrefix) {
			if !v.PersistentVolumeClaim.ReadOnly {
				return nil, fmt.Errorf("volume %q references modeldock claim %q without readOnly=true", v.Name, v.PersistentVolumeClaim.ClaimName)
			}
			poolVolNames[v.Name] = struct{}{}
		}
	}
	for i := range entries {
		e := &entries[i]
		if e.resolved.Kind == kindPoolRoot {
			continue
		}
		name := naming.VolumeName(e.resolved.Pool)
		claim := naming.ClaimName(e.resolved.Pool)
		if idx, exists := volByName[name]; exists {
			v := pod.Spec.Volumes[idx]
			if v.PersistentVolumeClaim == nil || v.PersistentVolumeClaim.ClaimName != claim {
				return nil, fmt.Errorf("pod already has a volume named %q that is not the modeldock claim %q", name, claim)
			}
			pod.Spec.Volumes[idx].PersistentVolumeClaim.ReadOnly = true
			continue
		}
		volByName[name] = len(pod.Spec.Volumes)
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
			Name: name,
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: claim, ReadOnly: true,
			}},
		})
	}
	return poolVolNames, nil
}

func buildContainerStates(pod *corev1.Pod, poolVolNames map[string]struct{}) (map[*corev1.Container]*containerState, error) {
	states := make(map[*corev1.Container]*containerState, len(pod.Spec.Containers)+len(pod.Spec.InitContainers))
	register := func(c *corev1.Container) error {
		st := &containerState{
			envNames:   make(map[string]struct{}, len(c.Env)),
			cleanPaths: make([]string, 0, len(c.VolumeMounts)),
		}
		for _, v := range c.Env {
			st.envNames[v.Name] = struct{}{}
		}
		for _, vm := range c.VolumeMounts {
			if _, isPoolVol := poolVolNames[vm.Name]; isPoolVol && !vm.ReadOnly {
				return fmt.Errorf("container %q mounts modeldock volume %q without readOnly=true", c.Name, vm.Name)
			}
			st.cleanPaths = append(st.cleanPaths, path.Clean(vm.MountPath))
		}
		states[c] = st
		return nil
	}
	for i := range pod.Spec.Containers {
		if err := register(&pod.Spec.Containers[i]); err != nil {
			return nil, err
		}
	}
	for i := range pod.Spec.InitContainers {
		if err := register(&pod.Spec.InitContainers[i]); err != nil {
			return nil, err
		}
	}
	return states, nil
}

// inject mutates the pod in place.
func inject(pod *corev1.Pod, entries []entry) error {
	poolVolNames, err := injectVolumes(pod, entries)
	if err != nil {
		return err
	}
	statesByPtr, err := buildContainerStates(pod, poolVolNames)
	if err != nil {
		return err
	}

	var defaultTargets []*corev1.Container
	targetCache := map[string][]*corev1.Container{}
	for i := range entries {
		e := &entries[i]
		targets, err := resolveTargets(pod, e.containers, &defaultTargets, targetCache)
		if err != nil {
			return err
		}
		volName := naming.VolumeName(e.resolved.Pool)
		for _, c := range targets {
			if err := injectContainerEntry(c, statesByPtr[c], e, volName); err != nil {
				return err
			}
		}
	}

	resolved := make([]modeldockv1alpha1.ResolvedMount, 0, len(entries))
	for i := range entries {
		if entries[i].resolved.Kind != kindPoolRoot {
			resolved = append(resolved, entries[i].resolved)
		}
	}
	data, err := json.Marshal(resolved)
	if err != nil {
		return err
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[modeldockv1alpha1.AnnotationInjected] = modeldockv1alpha1.LabelManagedValue
	pod.Annotations[modeldockv1alpha1.AnnotationResolved] = string(data)
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	pod.Labels[modeldockv1alpha1.LabelHasMounts] = modeldockv1alpha1.LabelManagedValue

	// Inject soft node affinity for warmed model versions (never blocks scheduling).
	injectWarmupAffinity(pod, entries)
	return nil
}

func injectWarmupAffinity(pod *corev1.Pod, entries []entry) {
	var keys []string
	seen := map[string]struct{}{}
	for i := range entries {
		k := entries[i].warmupLabelKey
		if k == "" {
			continue
		}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return
	}
	if pod.Spec.Affinity == nil {
		pod.Spec.Affinity = &corev1.Affinity{}
	}
	if pod.Spec.Affinity.NodeAffinity == nil {
		pod.Spec.Affinity.NodeAffinity = &corev1.NodeAffinity{}
	}
	for _, k := range keys {
		pod.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution = append(
			pod.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution,
			corev1.PreferredSchedulingTerm{
				Weight: 50,
				Preference: corev1.NodeSelectorTerm{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key:      k,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{modeldockv1alpha1.LabelManagedValue},
					}},
				},
			},
		)
	}
}

func resolveTargets(
	pod *corev1.Pod,
	names []string,
	defaultTargets *[]*corev1.Container,
	cache map[string][]*corev1.Container,
) ([]*corev1.Container, error) {
	if len(names) == 0 {
		if *defaultTargets == nil {
			ts, err := targetContainers(pod, nil)
			if err != nil {
				return nil, err
			}
			*defaultTargets = ts
		}
		return *defaultTargets, nil
	}
	key := strings.Join(names, "\x00")
	if ts, ok := cache[key]; ok {
		return ts, nil
	}
	ts, err := targetContainers(pod, names)
	if err != nil {
		return nil, err
	}
	cache[key] = ts
	return ts, nil
}

func injectContainerEntry(c *corev1.Container, st *containerState, e *entry, volName string) error {
	if e.resolved.Kind != kindPoolRoot {
		for _, existingPath := range st.cleanPaths {
			if mounts.Overlap(existingPath, e.resolved.MountPath) {
				return fmt.Errorf("container %q already mounts %q, which overlaps %q", c.Name, existingPath, e.resolved.MountPath)
			}
		}
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
			Name:      volName,
			MountPath: e.resolved.MountPath,
			SubPath:   e.resolved.SubPath,
			ReadOnly:  true,
		})
		st.cleanPaths = append(st.cleanPaths, e.resolved.MountPath)
	}
	if _, exists := st.envNames[e.env]; !exists {
		c.Env = append(c.Env, corev1.EnvVar{Name: e.env, Value: e.resolved.MountPath})
		st.envNames[e.env] = struct{}{}
	}
	for _, ev := range e.extraEnv {
		if _, exists := st.envNames[ev.Name]; !exists {
			c.Env = append(c.Env, ev)
			st.envNames[ev.Name] = struct{}{}
		}
	}
	return nil
}

// targetContainers returns pointers to the containers to inject.
func targetContainers(pod *corev1.Pod, names []string) ([]*corev1.Container, error) {
	var out []*corev1.Container
	if len(names) == 0 {
		for i := range pod.Spec.Containers {
			out = append(out, &pod.Spec.Containers[i])
		}
		return out, nil
	}
	for _, n := range names {
		found := false
		for i := range pod.Spec.Containers {
			if pod.Spec.Containers[i].Name == n {
				out = append(out, &pod.Spec.Containers[i])
				found = true
			}
		}
		for i := range pod.Spec.InitContainers {
			if pod.Spec.InitContainers[i].Name == n {
				out = append(out, &pod.Spec.InitContainers[i])
				found = true
			}
		}
		if !found {
			return nil, fmt.Errorf("containerNames: container %q not found", n)
		}
	}
	return out, nil
}
