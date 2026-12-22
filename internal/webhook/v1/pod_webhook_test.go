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

package v1

import (
	"encoding/json"
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

const selLabel = "modeldock.test/enabled"

var podSeq int

func pool(name string) *modeldockv1alpha1.ClusterModelPool {
	return &modeldockv1alpha1.ClusterModelPool{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: modeldockv1alpha1.ClusterModelPoolSpec{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{selLabel: "true"}},
			Capacity:          resource.MustParse("10Ti"),
			Source: modeldockv1alpha1.PoolVolumeSource{NFS: &modeldockv1alpha1.NFSPoolSource{
				Server: "nfs.example", Path: "/public/published",
			}},
		},
	}
}

func model(name, poolName string, versions ...modeldockv1alpha1.ModelVersion) *modeldockv1alpha1.ClusterModel {
	return &modeldockv1alpha1.ClusterModel{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       modeldockv1alpha1.ClusterModelSpec{DisplayName: name, PoolRef: poolName, Versions: versions},
	}
}

func ver(v string, s modeldockv1alpha1.ModelVersionState) modeldockv1alpha1.ModelVersion {
	return modeldockv1alpha1.ModelVersion{Version: v, State: s}
}

func podWith(ns, mountsJSON string, containers ...string) *corev1.Pod {
	podSeq++
	if len(containers) == 0 {
		containers = []string{"main"}
	}
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: fmt.Sprintf("pod-%d", podSeq), Namespace: ns,
	}}
	if mountsJSON != "" {
		p.Annotations = map[string]string{modeldockv1alpha1.AnnotationMounts: mountsJSON}
	}
	for _, c := range containers {
		p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: c, Image: "busybox"})
	}
	return p
}

type warningRecorder struct{ messages []string }

func (w *warningRecorder) HandleWarningHeader(_ int, _ string, text string) {
	w.messages = append(w.messages, text)
}

func envOf(c corev1.Container) map[string]string {
	m := map[string]string{}
	for _, e := range c.Env {
		m[e.Name] = e.Value
	}
	return m
}

var _ = Describe("Pod mutator", Ordered, func() {
	const tenant = "ws-tenant"
	const outsider = "ws-outsider"

	BeforeAll(func() {
		Expect(k8sClient.Create(ctx, pool("pub"))).To(Succeed())
		Expect(k8sClient.Create(ctx, pool("pub2"))).To(Succeed())
		Expect(k8sClient.Create(ctx, model("qwen3-8b", "pub",
			ver("v1", modeldockv1alpha1.VersionStateReady),
			ver("v0", modeldockv1alpha1.VersionStateDeprecated),
			ver("v2", modeldockv1alpha1.VersionStatePreparing)))).To(Succeed())
		m := model("bge-m3", "pub", ver("2026Q4", modeldockv1alpha1.VersionStateReady))
		m.Spec.DefaultVersion = "2026Q4"
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		Expect(k8sClient.Create(ctx, model("qwen3-32b", "pub",
			ver("v1", modeldockv1alpha1.VersionStateReady),
			ver("v2", modeldockv1alpha1.VersionStateReady)))).To(Succeed())
		lora := model("fin-lora", "pub", modeldockv1alpha1.ModelVersion{
			Version: "r32-v1", State: modeldockv1alpha1.VersionStateReady,
			Digest:              "sha256:" + strings.Repeat("a", 64),
			UnsafeSerialization: true,
		})
		lora.Spec.ArtifactType = modeldockv1alpha1.ArtifactTypeLoRAAdapter
		lora.Spec.BaseModelRef = &modeldockv1alpha1.ModelReference{Name: "qwen3-32b", Version: "v1"}
		Expect(k8sClient.Create(ctx, lora)).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: tenant, Labels: map[string]string{selLabel: "true"}}})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: outsider}})).To(Succeed())
	})

	It("leaves pods without the annotation alone", func() {
		p := podWith(tenant, "")
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		Expect(p.Spec.Volumes).To(BeEmpty())
		Expect(p.Annotations).NotTo(HaveKey(modeldockv1alpha1.AnnotationInjected))
	})

	It("merges models of one pool into a single read-only volume", func() {
		p := podWith(tenant, `[
			{"name":"qwen3-8b","version":"v1","mountPath":"/models/qwen"},
			{"name":"bge-m3","mountPath":"/models/bge"}
		]`, "trainer", "sidecar")
		p.Spec.InitContainers = []corev1.Container{{Name: "init", Image: "busybox"}}
		Expect(k8sClient.Create(ctx, p)).To(Succeed())

		Expect(p.Spec.Volumes).To(HaveLen(1))
		v := p.Spec.Volumes[0]
		Expect(v.Name).To(Equal("modeldock-pool-pub"))
		Expect(v.PersistentVolumeClaim.ClaimName).To(Equal("modeldock-pool-pub"))
		Expect(v.PersistentVolumeClaim.ReadOnly).To(BeTrue())

		for _, c := range p.Spec.Containers {
			Expect(c.VolumeMounts).To(ConsistOf(
				corev1.VolumeMount{Name: "modeldock-pool-pub", MountPath: "/models/qwen", SubPath: "qwen3-8b/v1", ReadOnly: true},
				corev1.VolumeMount{Name: "modeldock-pool-pub", MountPath: "/models/bge", SubPath: "bge-m3/2026Q4", ReadOnly: true},
			))
			Expect(envOf(c)).To(Equal(map[string]string{
				"MODEL_QWEN3_8B_DIR": "/models/qwen",
				"MODEL_BGE_M3_DIR":   "/models/bge",
			}))
		}
		Expect(p.Spec.InitContainers[0].VolumeMounts).To(BeEmpty())

		Expect(p.Annotations[modeldockv1alpha1.AnnotationInjected]).To(Equal("true"))
		var resolved []modeldockv1alpha1.ResolvedMount
		Expect(json.Unmarshal([]byte(p.Annotations[modeldockv1alpha1.AnnotationResolved]), &resolved)).To(Succeed())
		Expect(resolved).To(HaveLen(2))
		Expect(resolved[1].Version).To(Equal("2026Q4"))
	})

	It("mounts a LoRA adapter next to its pinned base model", func() {
		p := podWith(tenant, `[
			{"name":"qwen3-32b","version":"v1","mountPath":"/models/base"},
			{"name":"fin-lora","version":"r32-v1","mountPath":"/models/lora"}
		]`)
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		Expect(p.Spec.Volumes).To(HaveLen(1))
		Expect(envOf(p.Spec.Containers[0])).To(Equal(map[string]string{
			"MODEL_QWEN3_32B_DIR": "/models/base",
			"MODEL_FIN_LORA_DIR":  "/models/lora",
		}))
		var resolved []modeldockv1alpha1.ResolvedMount
		Expect(json.Unmarshal([]byte(p.Annotations[modeldockv1alpha1.AnnotationResolved]), &resolved)).To(Succeed())
		Expect(resolved[0].ArtifactType).To(Equal("FullWeight"))
		Expect(resolved[1].ArtifactType).To(Equal("LoRAAdapter"))
		Expect(resolved[1].Digest).To(HavePrefix("sha256:"))
	})

	It("warns about unsafe weights and an unmounted base model", func() {
		rec := &warningRecorder{}
		wcfg := rest.CopyConfig(cfg)
		wcfg.WarningHandler = rec
		c, err := client.New(wcfg, client.Options{Scheme: k8sClient.Scheme()})
		Expect(err).NotTo(HaveOccurred())
		p := podWith(tenant, `[{"name":"fin-lora","version":"r32-v1","mountPath":"/models/lora"}]`)
		Expect(c.Create(ctx, p)).To(Succeed())
		Expect(p.Spec.Volumes).To(HaveLen(1))
		Expect(rec.messages).To(ContainElements(
			ContainSubstring("pickle weights"),
			ContainSubstring("qwen3-32b/v1, which is not mounted"),
		))
	})

	It("mounts a whole pool without a subPath", func() {
		p := podWith(tenant, `[{"pool":"pub","mountPath":"/models"}]`)
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		Expect(p.Spec.Containers[0].VolumeMounts).To(ConsistOf(
			corev1.VolumeMount{Name: "modeldock-pool-pub", MountPath: "/models", ReadOnly: true}))
		Expect(envOf(p.Spec.Containers[0])).To(HaveKeyWithValue("MODELDOCK_POOL_PUB_DIR", "/models"))
	})

	It("mounts every available pool for the wildcard", func() {
		p := podWith(tenant, `[{"pool":"*","mountPath":"/models","containerNames":["dev"]}]`, "dev", "other")
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		Expect(p.Spec.Volumes).To(HaveLen(2))
		Expect(p.Spec.Containers[0].VolumeMounts).To(ConsistOf(
			corev1.VolumeMount{Name: "modeldock-pool-pub", MountPath: "/models/pub", ReadOnly: true},
			corev1.VolumeMount{Name: "modeldock-pool-pub2", MountPath: "/models/pub2", ReadOnly: true}))
		Expect(envOf(p.Spec.Containers[0])).To(HaveKeyWithValue("MODELDOCK_MODELS_DIR", "/models"))
		Expect(p.Spec.Containers[1].VolumeMounts).To(BeEmpty())
	})

	It("injects listed init containers and keeps user env", func() {
		p := podWith(tenant, `[{"name":"qwen3-8b","version":"v0","mountPath":"/d","containerNames":["init"]}]`)
		p.Spec.InitContainers = []corev1.Container{{Name: "init", Image: "busybox",
			Env: []corev1.EnvVar{{Name: "MODEL_QWEN3_8B_DIR", Value: "/custom"}}}}
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		Expect(p.Spec.InitContainers[0].VolumeMounts).To(HaveLen(1))
		Expect(envOf(p.Spec.InitContainers[0])).To(HaveKeyWithValue("MODEL_QWEN3_8B_DIR", "/custom"))
		Expect(p.Spec.Containers[0].VolumeMounts).To(BeEmpty())
	})

	DescribeTable("rejects invalid requests",
		func(ns, mountsJSON, msg string, mutate func(*corev1.Pod)) {
			p := podWith(ns, mountsJSON)
			if mutate != nil {
				mutate(p)
			}
			err := k8sClient.Create(ctx, p)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(msg))
		},
		Entry("lora on a different base version", tenant,
			`[{"name":"qwen3-32b","version":"v2","mountPath":"/b"},{"name":"fin-lora","version":"r32-v1","mountPath":"/l"}]`,
			`requires base model qwen3-32b version "v1"`, nil),
		Entry("preparing version", tenant, `[{"name":"qwen3-8b","version":"v2","mountPath":"/d"}]`, "is Preparing", nil),
		Entry("missing model", tenant, `[{"name":"nope","mountPath":"/d"}]`, `ClusterModel "nope" not found`, nil),
		Entry("missing version", tenant, `[{"name":"qwen3-8b","version":"v9","mountPath":"/d"}]`, "has no version", nil),
		Entry("no default version", tenant, `[{"name":"qwen3-8b","mountPath":"/d"}]`, "no defaultVersion", nil),
		Entry("unselected namespace", outsider, `[{"name":"bge-m3","mountPath":"/d"}]`, "not available in namespace", nil),
		Entry("wildcard without pools", outsider, `[{"pool":"*","mountPath":"/d"}]`, "no ClusterModelPool is available", nil),
		Entry("system path", tenant, `[{"pool":"pub","mountPath":"/etc"}]`, "system directory", nil),
		Entry("nested mounts", tenant, `[{"pool":"pub","mountPath":"/d"},{"name":"bge-m3","mountPath":"/d/bge"}]`, "overlaps", nil),
		Entry("duplicate model", tenant, `[{"name":"bge-m3","mountPath":"/a"},{"name":"bge-m3","mountPath":"/b"}]`, "more than once", nil),
		Entry("bad json", tenant, `{"name":"x"}`, "JSON array", nil),
		Entry("unknown container", tenant, `[{"pool":"pub","mountPath":"/d","containerNames":["ghost"]}]`, `"ghost" not found`, nil),
		Entry("existing mount overlap", tenant, `[{"pool":"pub","mountPath":"/data"}]`, "overlaps", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "scratch", MountPath: "/data/tmp"}}
		}),
		Entry("conflicting volume name", tenant, `[{"pool":"pub","mountPath":"/data"}]`, "already has a volume", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{Name: "modeldock-pool-pub", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
		}),
		Entry("forged injected annotation bypass", tenant, `[{"name":"nope","mountPath":"/models"}]`, "reserved and cannot be set", func(p *corev1.Pod) {
			p.Annotations[modeldockv1alpha1.AnnotationInjected] = "true"
		}),
		Entry("forged resolved annotation", tenant, `[{"name":"bge-m3","mountPath":"/models"}]`, "reserved and cannot be set", func(p *corev1.Pod) {
			p.Annotations[modeldockv1alpha1.AnnotationResolved] = `[{"kind":"Pool","pool":"pub","mountPath":"/models"}]`
		}),
		Entry("excluded namespace", "kube-system", `[{"name":"bge-m3","mountPath":"/models"}]`, "excluded", nil),
		Entry("system subpath shadowing", tenant, `[{"name":"bge-m3","mountPath":"/etc/ld.so.preload"}]`, "system directory", nil),
		Entry("trailing json garbage", tenant, `[{"name":"bge-m3","mountPath":"/models"}] {"evil":1}`, "trailing data", nil),
		Entry("duplicate containerNames", tenant, `[{"name":"bge-m3","mountPath":"/models","containerNames":["main","main"]}]`, "duplicate", nil),
		Entry("unclean existing mount overlap", tenant, `[{"name":"bge-m3","mountPath":"/data/tmp"}]`, "overlaps", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "scratch", MountPath: "/data//tmp"}}
		}),
		Entry("writable shadow PVC volume in pod spec", tenant, `[{"name":"bge-m3","mountPath":"/models/bge"}]`, "without readOnly=true", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{
				Name: "sneaky",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: "modeldock-pool-pub",
						ReadOnly:  false,
					},
				},
			}}
		}),
		Entry("writable volumeMount referencing shadow PVC", tenant, `[{"name":"bge-m3","mountPath":"/models/bge"}]`, "without readOnly=true", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{
				Name: "sneaky",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: "modeldock-pool-pub",
						ReadOnly:  true,
					},
				},
			}}
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{
				Name:      "sneaky",
				MountPath: "/other",
				ReadOnly:  false,
			}}
		}),
	)
})

var _ = Describe("CRD validating webhooks", func() {
	It("requires tenant-managed pools to isolate storage roots by {namespace}", func() {
		p := pool("tenant-pool-bad")
		p.Spec.Purpose = modeldockv1alpha1.PoolPurposeTenantManaged
		err := k8sClient.Create(ctx, p)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("must contain {namespace}"))

		pGood := pool("tenant-pool-ok")
		pGood.Spec.Purpose = modeldockv1alpha1.PoolPurposeTenantManaged
		pGood.Spec.Source.NFS.Path = "/tenants/{namespace}/published"
		Expect(k8sClient.Create(ctx, pGood)).To(Succeed())
	})

	It("enforces accessPolicy, injectServingEnv, namespaced Model, and warmup soft affinity", func() {
		// Create a namespace with compliance label and a second without it.
		nsApproved := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: "ws-approved", Labels: map[string]string{"ws": "on", "compliance": "llama"},
		}}
		Expect(k8sClient.Create(ctx, nsApproved)).To(Succeed())

		apPool := pool("ap-pool")
		apPool.Spec.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"ws": "on"}}
		Expect(k8sClient.Create(ctx, apPool)).To(Succeed())

		v1 := ver("v1", modeldockv1alpha1.VersionStateReady)
		v1.Digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		v1.ServingProfile = &modeldockv1alpha1.ServingProfile{
			RecommendedEngine:         "vllm",
			RecommendedTensorParallel: 4,
			MaxPositionEmbeddings:     32768,
			RequiresTrustRemoteCode:   true,
		}
		cm := model("llama-gated", "ap-pool", v1)
		cm.Spec.DefaultVersion = "v1"
		cm.Spec.AccessPolicy = &modeldockv1alpha1.ModelAccessPolicy{
			NamespaceSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{"compliance": "llama"}},
			RequireLicenseAcceptance: true,
		}
		Expect(k8sClient.Create(ctx, cm)).To(Succeed())

		// Create a completed ModelWarmup to test soft affinity injection.
		wu := &modeldockv1alpha1.ModelWarmup{
			ObjectMeta: metav1.ObjectMeta{Name: "wu-llama"},
			Spec: modeldockv1alpha1.ModelWarmupSpec{
				ModelRef:  modeldockv1alpha1.ModelReference{Name: "llama-gated", Version: "v1"},
				Namespace: "ws-approved",
			},
		}
		Expect(k8sClient.Create(ctx, wu)).To(Succeed())
		wu.Status.WarmedNodes = 1
		wu.Status.NodeLabelKey = "modeldock.scclabs.dev/warmed-abcdef123456"
		Expect(k8sClient.Status().Update(ctx, wu)).To(Succeed())

		// Denied without license acceptance.
		pDenied := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "p-no-lic", Namespace: "ws-approved",
				Annotations: map[string]string{
					modeldockv1alpha1.AnnotationMounts: `[{"name":"llama-gated","mountPath":"/models/llama","injectServingEnv":true}]`,
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
		}
		err := k8sClient.Create(ctx, pDenied)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("requires license acceptance"))

		// Allowed with license acceptance; verify serving env, has-mounts label, and soft warmup affinity.
		pAllowed := pDenied.DeepCopy()
		pAllowed.Name = "p-ok-lic"
		pAllowed.Annotations[modeldockv1alpha1.AnnotationAcceptLicense] = "llama-gated"
		Expect(k8sClient.Create(ctx, pAllowed)).To(Succeed())
		Expect(pAllowed.Labels[modeldockv1alpha1.LabelHasMounts]).To(Equal("true"))
		envMap := map[string]string{}
		for _, e := range pAllowed.Spec.Containers[0].Env {
			envMap[e.Name] = e.Value
		}
		Expect(envMap["MODEL_LLAMA_GATED_DIR"]).To(Equal("/models/llama"))
		Expect(envMap["MODEL_LLAMA_GATED_VERSION"]).To(Equal("v1"))
		Expect(envMap["MODEL_LLAMA_GATED_RECOMMENDED_ENGINE"]).To(Equal("vllm"))
		Expect(envMap["MODEL_LLAMA_GATED_RECOMMENDED_TP"]).To(Equal("4"))
		Expect(envMap["MODEL_LLAMA_GATED_MAX_MODEL_LEN"]).To(Equal("32768"))
		Expect(envMap["MODEL_LLAMA_GATED_TRUST_REMOTE_CODE"]).To(Equal("true"))
		Expect(pAllowed.Spec.Affinity).NotTo(BeNil())
		Expect(pAllowed.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution).To(HaveLen(1))

		// Namespaced Model on TenantManaged pool.
		tPool := pool("tm-pool")
		tPool.Spec.Purpose = modeldockv1alpha1.PoolPurposeTenantManaged
		tPool.Spec.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"ws": "on"}}
		tPool.Spec.Source.NFS.Path = "/tenants/{namespace}/published"
		Expect(k8sClient.Create(ctx, tPool)).To(Succeed())

		nm := &modeldockv1alpha1.Model{
			ObjectMeta: metav1.ObjectMeta{Name: "priv-adapter", Namespace: "ws-approved"},
			Spec: modeldockv1alpha1.ModelSpec{
				DisplayName:    "Private LoRA",
				PoolRef:        "tm-pool",
				ArtifactType:   modeldockv1alpha1.ArtifactTypeLoRAAdapter,
				BaseModelRef:   &modeldockv1alpha1.ModelReference{Name: "llama-gated", Version: "v1"},
				DefaultVersion: "v1",
				Versions:       []modeldockv1alpha1.ModelVersion{ver("v1", modeldockv1alpha1.VersionStateReady)},
			},
		}
		Expect(k8sClient.Create(ctx, nm)).To(Succeed())

		pTenant := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "p-tenant-model", Namespace: "ws-approved",
				Annotations: map[string]string{
					modeldockv1alpha1.AnnotationAcceptLicense: "true",
					modeldockv1alpha1.AnnotationMounts:        `[{"name":"llama-gated","mountPath":"/models/base"},{"kind":"Model","name":"priv-adapter","mountPath":"/models/lora"}]`,
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
		}
		Expect(k8sClient.Create(ctx, pTenant)).To(Succeed())
		Expect(pTenant.Spec.Volumes).To(HaveLen(2))

		// S1: ModelSyncJob rejects hostPath volume source and forbidden namespace.
		badSyncHostPath := &modeldockv1alpha1.ModelSyncJob{
			ObjectMeta: metav1.ObjectMeta{Name: "sync-hostpath", Namespace: "default"},
			Spec: modeldockv1alpha1.ModelSyncJobSpec{
				PoolRef: "ap-pool", ModelName: "m1", Version: "v1",
				Source:         modeldockv1alpha1.SyncSourceSpec{Provider: modeldockv1alpha1.SyncProviderS3, Bucket: "b"},
				RWVolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/"}},
			},
		}
		err = k8sClient.Create(ctx, badSyncHostPath)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("hostPath and other sources are forbidden"))

		badSyncNS := badSyncHostPath.DeepCopy()
		badSyncNS.Name = "sync-wrong-ns"
		badSyncNS.Namespace = "ws-approved"
		badSyncNS.Spec.RWVolumeSource = corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "store"},
		}
		err = k8sClient.Create(ctx, badSyncNS)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`only allowed in namespace "default"`))

		// S2: ModelWarmup rejects CustomCommand without command and unselected namespace.
		badWU := &modeldockv1alpha1.ModelWarmup{
			ObjectMeta: metav1.ObjectMeta{Name: "wu-bad-cmd"},
			Spec: modeldockv1alpha1.ModelWarmupSpec{
				ModelRef:  modeldockv1alpha1.ModelReference{Name: "llama-gated", Version: "v1"},
				Mode:      modeldockv1alpha1.WarmupModeCustomCommand,
				Namespace: "ws-approved",
			},
		}
		err = k8sClient.Create(ctx, badWU)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.command is required"))

		// S3: Namespaced Model rejects namespace not selected by TenantManaged pool.
		nsUnselected := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ws-unselected"}}
		Expect(k8sClient.Create(ctx, nsUnselected)).To(Succeed())
		badModel := &modeldockv1alpha1.Model{
			ObjectMeta: metav1.ObjectMeta{Name: "priv-denied", Namespace: "ws-unselected"},
			Spec: modeldockv1alpha1.ModelSpec{
				DisplayName: "Denied",
				PoolRef:     "tm-pool",
				Versions:    []modeldockv1alpha1.ModelVersion{ver("v1", modeldockv1alpha1.VersionStatePreparing)},
			},
		}
		err = k8sClient.Create(ctx, badModel)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("is not available in namespace"))
	})

	It("rejects unknown volume handle placeholders", func() {
		p := pool("bad-template")
		p.Spec.Source = modeldockv1alpha1.PoolVolumeSource{CSI: &modeldockv1alpha1.CSIPoolSource{
			Driver: "x.csi", VolumeHandleTemplate: "{namespace}-{cluster}",
		}}
		err := k8sClient.Create(ctx, p)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("only {pool} and {namespace}"))
	})

	It("requires an existing pool", func() {
		err := k8sClient.Create(ctx, model("orphan", "missing-pool", ver("v1", modeldockv1alpha1.VersionStateReady)))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`"missing-pool" not found`))
	})

	It("validates base model references", func() {
		// Own fixtures: Ginkgo randomizes top-level containers, so the Pod
		// mutator's pool and models may not exist yet.
		p := pool("ref-pool")
		p.Spec.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"none": "none"}}
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		Expect(k8sClient.Create(ctx, model("ref-base", "ref-pool",
			ver("v1", modeldockv1alpha1.VersionStateReady)))).To(Succeed())
		refLora := model("ref-lora", "ref-pool", ver("r1", modeldockv1alpha1.VersionStateReady))
		refLora.Spec.ArtifactType = modeldockv1alpha1.ArtifactTypeLoRAAdapter
		refLora.Spec.BaseModelRef = &modeldockv1alpha1.ModelReference{Name: "ref-base", Version: "v1"}
		Expect(k8sClient.Create(ctx, refLora)).To(Succeed())

		err := k8sClient.Create(ctx, func() *modeldockv1alpha1.ClusterModel {
			m := model("lora-missing-base", "ref-pool", ver("v1", modeldockv1alpha1.VersionStatePreparing))
			m.Spec.ArtifactType = modeldockv1alpha1.ArtifactTypeLoRAAdapter
			m.Spec.BaseModelRef = &modeldockv1alpha1.ModelReference{Name: "nope", Version: "v1"}
			return m
		}())
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`ClusterModel "nope" not found`))

		err = k8sClient.Create(ctx, func() *modeldockv1alpha1.ClusterModel {
			m := model("draft-on-lora", "ref-pool", ver("v1", modeldockv1alpha1.VersionStatePreparing))
			m.Spec.ArtifactType = modeldockv1alpha1.ArtifactTypeDraftModel
			m.Spec.BaseModelRef = &modeldockv1alpha1.ModelReference{Name: "ref-lora", Version: "r1"}
			return m
		}())
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("not FullWeight"))

		err = k8sClient.Create(ctx, func() *modeldockv1alpha1.ClusterModel {
			m := model("lora-bad-version", "ref-pool", ver("v1", modeldockv1alpha1.VersionStatePreparing))
			m.Spec.ArtifactType = modeldockv1alpha1.ArtifactTypeLoRAAdapter
			m.Spec.BaseModelRef = &modeldockv1alpha1.ModelReference{Name: "ref-base", Version: "v9"}
			return m
		}())
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`has no version "v9"`))
	})

	It("protects published versions", func() {
		p3 := pool("pub3")
		// Select no tenant so the wildcard spec does not see this pool.
		p3.Spec.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"none": "none"}}
		Expect(k8sClient.Create(ctx, p3)).To(Succeed())
		d := model("immutable", "pub3", ver("v1", modeldockv1alpha1.VersionStateReady), ver("v2", modeldockv1alpha1.VersionStatePreparing))
		Expect(k8sClient.Create(ctx, d)).To(Succeed())

		cur := &modeldockv1alpha1.ClusterModel{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(d), cur)).To(Succeed())
		cur.Spec.Versions = cur.Spec.Versions[1:]
		err := k8sClient.Update(ctx, cur)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("cannot be removed"))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(d), cur)).To(Succeed())
		cur.Spec.Versions[0].State = modeldockv1alpha1.VersionStatePreparing
		err = k8sClient.Update(ctx, cur)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("cannot go back to Preparing"))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(d), cur)).To(Succeed())
		cur.Spec.Versions[0].State = modeldockv1alpha1.VersionStateDeprecated
		cur.Spec.Versions = cur.Spec.Versions[:1]
		Expect(k8sClient.Update(ctx, cur)).To(Succeed())
	})

	It("prevents clearing unsafeSerialization on published versions", func() {
		p := pool("unsafe-pool")
		p.Spec.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"none": "none"}}
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		m := model("pickle-model", "unsafe-pool", modeldockv1alpha1.ModelVersion{
			Version: "v1", State: modeldockv1alpha1.VersionStateReady, UnsafeSerialization: true,
		})
		Expect(k8sClient.Create(ctx, m)).To(Succeed())

		cur := &modeldockv1alpha1.ClusterModel{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), cur)).To(Succeed())
		cur.Spec.Versions[0].UnsafeSerialization = false
		err := k8sClient.Update(ctx, cur)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("unsafeSerialization cannot be cleared"))
	})

	It("rejects rw mountOptions, unclean NFS paths, and incomplete CSI secret refs", func() {
		badRW := pool("bad-rw-pool")
		badRW.Spec.MountOptions = []string{"vers=4.1,rw"}
		err := k8sClient.Create(ctx, badRW)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`cannot include "rw"`))

		badNFS := pool("bad-nfs-path")
		badNFS.Spec.Source.NFS.Path = "/public/../staging"
		err = k8sClient.Create(ctx, badNFS)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("clean absolute path"))

		badSecret := pool("bad-csi-secret")
		badSecret.Spec.Source = modeldockv1alpha1.PoolVolumeSource{CSI: &modeldockv1alpha1.CSIPoolSource{
			Driver:               "csi.juicefs.com",
			NodePublishSecretRef: &corev1.SecretReference{Name: "only-name"},
		}}
		err = k8sClient.Create(ctx, badSecret)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("both name and namespace"))
	})
})
