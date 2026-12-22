# CRD 参考

API Group 为 `modeldock.scclabs.dev/v1alpha1`，提供五个 CRD：`ClusterModelPool`（`cmpool`）、`ClusterModel`（`cmodel`）、`Model`（`model`，Namespaced）、`ModelSyncJob`（`msync`，Namespaced）与 `ModelWarmup`（`mwarmup`，Cluster）。最低要求 Kubernetes 1.30（依赖 Webhook `matchConditions`、`ValidatingAdmissionPolicy` 与 CRD CEL 规则）。

## ClusterModelPool

```yaml
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ClusterModelPool
metadata:
  name: public-models            # DNS label，≤48 字符
spec:
  displayName: 平台全闪公共模型池
  capacity: 200Ti                # 写入 Shadow PV/PVC 的名义容量，不分配存储
  namespaceSelector:             # 必填；{} 选择除排除列表外的所有 Namespace
    matchLabels:
      modeldock.scclabs.dev/enabled: "true"
  storageClassName: modeldock-static   # 仅用于隔离动态 Provisioner，无需真实存在
  mountOptions: [nfsvers=4.1, nconnect=8, rsize=1048576]
  source:
    nfs: {server: 10.0.0.10, path: /allflash/modeldock/public/published}
    # 或 csi:
    #   driver: nfs.csi.k8s.io
    #   volumeHandleTemplate: "modeldock-{pool}-{namespace}"
    #   volumeAttributes: {server: 10.0.0.10, share: /allflash/modeldock/public/published}
    #   nodePublishSecretRef: {name: juicefs-public-readonly, namespace: modeldock-system}
```

### spec

| 字段 | 说明 |
|---|---|
| `purpose` | `Public`（默认，公共模型池）或 `TenantManaged`（租户隔离池，强制 CSI `volumeAttributes` 或 NFS `path` 包含 `{namespace}` 以保证存储根目录硬隔离）；不可变 |
| `displayName` | ≤256 字符，展示用 |
| `namespaceSelector` | 必填的 `LabelSelector`；`{}` 表示所有未被排除的 Namespace；终止中的 Namespace 永不选择 |
| `capacity` | 必填，写入 PV/PVC 的容量；不可变 |
| `storageClassName` | 默认 `modeldock-static`；不可变；无需真实 StorageClass |
| `mountOptions` | ≤32 项；默认追加 `ro` 并去掉 `rw`（未开启 `disableROMountOption` 时准入拒绝显式 `rw`）；已存在挂载不回溯 |
| `disableROMountOption` | 驱动不接受 `ro` 时关闭追加 |
| `source` | 必填且不可变，`csi` 与 `nfs` 二选一 |

- `source.csi`：`driver`（必填）、`volumeHandleTemplate`（默认 `modeldock-{pool}-{namespace}`，必须含 `{namespace}` 以保证每个 Namespace 句柄唯一）、`fsType`、`volumeAttributes`、`nodePublishSecretRef`、`nodeStageSecretRef`（若设置则 `name` 与 `namespace` 均必填，应指向算子 Namespace 中的只读凭据，kubelet 读取，租户无需访问）。
- `source.nfs`：`server` 与 `path`（必须为以 `/` 开头的规范绝对路径，不可含 `..`，指向 `published/`）。

### 投影出的资源

| 资源 | 名称 | 说明 |
|---|---|---|
| `PersistentVolume` | `pv-modeldock-<pool>-<namespace>` | 超过 253 字符时截断并追加 8 位哈希；`ReadOnlyMany`，`Retain`，`Filesystem`，预绑定到对应 PVC |
| `PersistentVolumeClaim` | `modeldock-pool-<pool>`（每个 Namespace） | `ReadOnlyMany`，`volumeName` 指向 PV；被删除后自动重建 |

两者都打 `modeldock.scclabs.dev/managed=true`、`modeldock.scclabs.dev/pool`、`modeldock.scclabs.dev/namespace` 标签，并以 OwnerReference 指向池。控制器还会：

- 修复标签、`mountOptions`、`Retain` 与 `claimRef` 漂移；
- 对已 `Released` 的 PV 清除过期 `claimRef.uid`/`resourceVersion`，让重建的 PVC 能重新绑定；
- 拒绝接管非 modeldock 管理或源已变化的 PV（报错要求手工删除重建）；
- 删除不再匹配 `namespaceSelector` 的 Namespace 中的 PVC/PV；
- 通过 finalizer `modeldock.scclabs.dev/pool-protection` 阻止删除：仍有 `ClusterModel` 引用（`DeletionBlocked/ModelsReferencePool`）或仍有 Shadow PVC（`DeletionBlocked/ClaimsInUse`，等待使用中的 Pod 释放）时不清除。

### status

| 字段 | 说明 |
|---|---|
| `projectedNamespaces` | 已 Bound 的 Namespace 数 |
| `failedNamespaces` | 最多 20 个投影失败的 Namespace，原因见 Event |
| `conditions` | `Ready`（`Projected` / `InvalidSpec` / `ProjectionFailed`）、`Degraded`、`DeletionBlocked` |

## ClusterModel

```yaml
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ClusterModel
metadata:
  name: qwen3-32b-instruct      # DNS label，≤63；同时是 published/ 下的目录名
spec:
  displayName: Qwen3-32B-Instruct (BF16)
  category: LLM                 # LLM | VLM | Embedding | Reranker | Audio | Custom
  tags: [qwen, chat]
  poolRef: public-models        # 不可变
  artifactType: FullWeight      # FullWeight | LoRAAdapter | DraftModel，不可变
  defaultVersion: v1
  versions:
    - version: v1
      state: Ready              # Preparing（默认）| Ready | Deprecated
      digest: sha256:...
      servingProfile: {...}
      lineage: {...}
```

LoRA / Draft 模型必须设置 `baseModelRef: {name, version}`（指向 `FullWeight` 模型的具体版本，不可变），`FullWeight` 必须不设置。

### spec.versions[]（`ModelVersion`）

| 字段 | 说明 |
|---|---|
| `version` | 必填，`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`，`current` 保留 |
| `state` | `Preparing`（默认，不可挂载）/ `Ready` / `Deprecated`（可挂载，Webhook 给出告警） |
| `digest` | `sha256:<64 hex>`，发布后不可变 |
| `size`、`fileCount`、`shardCount` | 展示用；由 `modeldock-publish` 写入 |
| `unsafeSerialization` | 目录含 pickle 权重（`.bin`/`.pt`/`.pth`/`.ckpt`/`.pkl`）时为 true，挂载时告警 |
| `servingProfile` | 推理契约：`architecture`、`parameterSize`、`precision`、`serializationFormat`、`requiresTrustRemoteCode`、`minVRAMGiB`、`maxPositionEmbeddings`、`hasChatTemplate`、`recommendedEngine`、`recommendedTensorParallel`、`recommendedExtraArgs` |
| `loraSpec` | `rank`、`alpha`、`targetModules`（来自 `adapter_config.json`） |
| `lineage` | `sourceType`（`Training`/`Interactive`/`HuggingFace`/`ModelScope`/`S3`/`OCI`/`Quantization`/`Manual`）、`originRef`、`parentModelRef`、`externalRevision`、`evaluations`（≤64） |
| `accessPolicy`（在 `ClusterModel.spec` 下） | 可选准入级访问控制：`namespaceSelector` 与 `requireLicenseAcceptance`（要求 Pod 带 `modeldock.scclabs.dev/accept-license` 注解）。注：属于准入层软控制，硬隔离仍需独立 `ClusterModelPool` |

### 准入与不可变规则

- `poolRef` 必须指向存在、`Public`、未在删除中的池；`baseModelRef` 必须指向存在且为 `FullWeight` 的模型版本（基座版本未就绪仅告警）。
- `artifactType`、`poolRef`、`baseModelRef`（含“有/无”）不可变；`spec.defaultVersion` 必须引用非 `Preparing` 版本。
- 已 `Ready` 的版本不能删除（先改为 `Deprecated`），不能回退为 `Preparing`，`digest` 不能变化，已标记的 `unsafeSerialization: true` 不能清除。
- 模型不能把自己作为基座。

### status

`readyVersions` 统计 `Ready` + `Deprecated` 版本数；`versionUsage` 增量统计各版本当前活跃 Pod 数；`conditions` 为 `PoolResolved`、`BaseModelResolved` 与 `Ready`。

## Model（Namespaced）

租户命名空间级私有模型（简称 `model`），规格与不可变规则与 `ClusterModel` 一致：
- `spec.poolRef` 必须指向 `purpose: TenantManaged` 且选中当前 Namespace 的池；
- `spec.baseModelRef` 支持引用集群级 `ClusterModel`（默认）或同 Namespace 下的 `Model`（`kind: Model`）；
- Pod 注解中使用 `{"kind": "Model", "name": "...", "mountPath": "..."}` 挂载，绝不跨命名空间查找。

## ModelSyncJob（Namespaced）

声明式模型同步与发布任务（简称 `msync`），仅允许在 `--sync-namespace`（默认为 release Namespace）中运行：
- `spec.source` 支持 `HuggingFace`、`ModelScope`、`S3`、`OCI` 四种源与 `secretRef`；
- `spec.rwVolumeSource` 仅允许 `persistentVolumeClaim`、`nfs` 或 `csi`（严禁 `hostPath` 等危险卷源）；
- 控制器强制以 PSA `restricted` 安全上下文启动同步 Job，校验目标模型 `poolRef` 一致性并按 `--max-concurrent-syncs-per-pool` 限流。

## ModelWarmup（Cluster）

声明式节点缓存预热（简称 `mwarmup`）：
- 按 `spec.nodeSelector` 在目标 Ready 节点上创建只读、禁用 SA Token（`automountServiceAccountToken: false`）的 PSA `restricted` 预热 Job，执行 `/modeldock-publish warmup --dir=/model`；
- 完成后为节点打上 `modeldock.scclabs.dev/warmed-<hash>=true` 标签，Pod Webhook 通过无锁 `WarmupIndex` 零开销注入软节点亲和；删除 `ModelWarmup` 时通过 Finalizer 自动清理节点标签。
