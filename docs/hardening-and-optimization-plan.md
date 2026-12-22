# modeldock 架构解耦、简化、极致性能与安全加固实施方案

本文档针对 `modeldock`（含 F1–F8 落地后的完整代码库）进行全面审计，围绕以下七大核心目标制定可直接落地的工程实施方案：

1. **去耦合**：剥离对外部内部系统（`workspace.scclabs.dev`、`TrainPilot`、`DevBox`、`infersvc` 等）的硬编码依赖；
2. **设计与实现简化 + 历史清理**：消除重复逻辑与历史残留代码；
3. **代码、接口与文档强一致**：全面对齐 CRD、Webhook、CLI、Helm Chart 与文档契约；
4. **性能、资源消耗与支撑规模极致优化**：消除 $O(M \times P)$ / $O(W)$ 热点与未裁剪 Informer 缓存，实现关键路径 CPU/分配/内存 **千倍至万倍级** 优化，支撑 **10,000+ Namespace / 10,000+ Node / 100,000+ Pod** 集群规模；
5. **零安全漏洞与零权限泄露**：修复审计发现的 7 项高危/中危安全与越权隐患；
6. **零 Bug 加固**：修复审计发现的 8 项隐蔽逻辑缺陷与边界条件 Bug。

---

## 1. 现状审计总览

| 维度 | 审计发现的核心问题数 | 代表性问题（已定位至源码） |
|---|---|---|
| **外部项目解耦** | 3 类 | `charts/modeldock/templates/rbac.yaml` 硬编码 `workspace.scclabs.dev/aggregate-to-member`；`api/v1alpha1/common_types.go` 耦合 `TrainTaskReference`/`TrainPilot`/`DevBox`/`infersvc`；`config/samples/` 耦合内部产品命名 |
| **简化与历史清理** | 4 类 | `internal/projector/projector.go` 并存 `PoolTemplate` 与旧 `Projection`；`clustermodel_controller.go` 与 `model_controller.go` 大量重复；`pod_webhook.go` 重复解析逻辑；`docs/recommended-features-plan.md` 规划态残留 |
| **实现与文档一致性** | 5 类 | `README.md` 与 `docs/*.md` 仍只描述 2 个 CRD，遗漏 `Model`/`ModelSyncJob`/`ModelWarmup`、`accessPolicy`、`injectServingEnv`、`gc/verify/promote/export/warmup`、`kubectl-modeldock` 与 `metrics.*` |
| **性能/资源/规模** | 6 大瓶颈 | `computeVersionUsage` $O(M \times P)$ 全量 List+JSON 反序列化；`attachWarmupHints` 每次 Pod 准入全量 List `ModelWarmup`；`CacheOptions()` 未裁剪 `Node` 与 `batch/v1.Job`（10k 节点/100k Job 下 GB 级 RSS 爆炸）；指标时序泄漏 |
| **安全与权限泄露** | 7 项隐患 | `ModelSyncJob` 允许任意 `rwVolumeSource`（含 `hostPath`）/镜像/SA 且无命名空间限制与 `SecurityContext`；`ModelWarmup` 无校验 Webhook 且允许任意命令/镜像；`ModelValidator` 未校验 `NamespaceSelector`；OCI auth 凭据泄露与 gzip 炸弹；VAP 漏拦 `ephemeralcontainers` |
| **潜在 Bug** | 8 项缺陷 | `ClusterModelPoolReconciler` 未 Watch `Model` 导致删池永久卡死；`ModelActivePods` 指标在 Pod 退出归零时不重置；`ModelWarmup` 删除不清理 Node 标签；`ModelSyncJob` 未校验目标模型 `poolRef` 一致性且缺少同池并发上限；`kubectl-modeldock` flag 顺序限制 |

---

## 2. 模块一：外部项目解耦方案

### 2.1 Helm RBAC 聚合标签去耦
- **现状问题**：`charts/modeldock/values.yaml` 与 `charts/modeldock/templates/rbac.yaml` 硬编码了 `rbac.modelViewer.aggregateToWorkspaceMember: true` 与 `workspace.scclabs.dev/aggregate-to-member: view`。
- **实施方案**：
  - 移除 `rbac.modelViewer.aggregateToWorkspaceMember`，替换为通用的 `rbac.modelViewer.additionalLabels: {}`（默认空对象）。
  - 外部平台如需聚合只读权限，只需在 `values.yaml` 覆盖时传入 `rbac.modelViewer.additionalLabels`，`modeldock` 本身不感知任何外部 API Group。

### 2.2 API 血缘字段通用化
- **现状问题**：`api/v1alpha1/common_types.go` 中：
  - `SourceType` 包含 `TrainTask`、`DevBox` 等特定内部产品名；
  - `LineageSpec.TrainTaskRef` 绑定 `TrainPilot` 内部结构（`taskID`/`runID`/`globalStep`）；
  - `ServingProfile` 注释写死 `consumed by infersvc`。
- **实施方案**：
  - `SourceType` 演进为通用领域枚举：`Training`、`Interactive`、`HuggingFace`、`ModelScope`、`S3`、`OCI`、`Quantization`、`Manual`（若需兼容存量 CR，可在 `v1alpha1` 保留通用 `OriginRef` 字段：`kind`/`namespace`/`name`/`uid`/`metadata map[string]string`，并将旧 `TrainTaskRef` 标记 `Deprecated` 或在 `v1alpha1` 未 GA 前直接清理为通用 `OriginRef`）。
  - `ServingProfile` 文档与注释改为通用描述（`vLLM / SGLang / Triton` 等推理引擎契约），移除 `infersvc` 引用。

### 2.3 示例清单与测试标签去耦
- **现状问题**：`config/samples/pool-*.yaml`、`docs/crd.md`、`internal/controller/scale_bench_test.go` 等多处硬编码 `workspace.scclabs.dev/enabled: "true"`，且示例文件名耦合 `pod-devbox.yaml`、`pod-infersvc.yaml`、`pod-trainjob.yaml`。
- **实施方案**：
  - 统一使用 `modeldock.scclabs.dev/enabled: "true"` 作为示例与基准测试的默认命名空间标签；
  - 重命名并精简示例：`pod-serving.yaml`（基座 + LoRA + `injectServingEnv`）、`pod-wildcard.yaml`（整池/通配挂载）、`pod-tenant-model.yaml`（私有 `Model`）、`modelsyncjob-s3.yaml`、`modelwarmup.yaml`。

---

## 3. 模块二：设计与实现简化 + 历史旧设计清理

### 3.1 `internal/projector` 消除双轨实现
- **现状问题**：`internal/projector/projector.go` 同时存在 `PoolTemplate`（生产使用）与历史遗留的 `Projection` / `ForPool()`（仅被旧单测使用），两套代码重复构造 PV/PVC，存在逻辑漂移风险（例如 `ForPool` 只是包了一层 `ForPoolTemplate`，而 `Projection.PersistentVolume()` 又重复了整段构造逻辑）。
- **实施方案**：删除 `Projection` 结构体、`ForPool()` 及其重复方法，全部调用与单测统一使用 `PoolTemplate`。

### 3.2 控制器与 Webhook 公共逻辑收敛
- **现状问题**：
  - `internal/controller/clustermodel_controller.go` 与 `internal/controller/model_controller.go` 各自重复了版本计数、Pool/BaseModel Condition 构造与状态比较（约 180 行重复代码）；
  - `internal/webhook/v1/pod_webhook.go` 中 `resolveModel` 与 `resolveNamespacedModel` 高度重复；
  - `internal/webhook/v1alpha1/clustermodel_webhook.go` 与 `model_webhook.go` 的 `validateBaseModel` 存在重复。
- **实施方案**：
  - 抽取 `internal/controller/model_common.go`（共享 `summarizeVersions`、`resolvePoolCondition`、`resolveBaseModelCondition`、`modelConditionsEqual`）；
  - 抽取 `pod_webhook.go` 的 `buildModelEntry` 公共组装函数；
  - 抽取 `internal/webhook/v1alpha1/common.go` 的 `validateBaseModelRef` 公共校验函数。

### 3.3 历史规划文档归档与清理
- `docs/recommended-features-plan.md` 中的 F1–F8 已全部落地，将其精简/合并入正式产品文档（`README.md` + `docs/{architecture,crd,deployment,development}.md`），删除过时的“二期预留 / not supported yet”历史表述。

---

## 4. 模块三：实现、接口与文档一致性保障

### 4.1 正式文档全面同步
| 文档 | 需要同步更新的内容 |
|---|---|
| `README.md` | 更新 CRD 概览表（5 个 CRD：`ClusterModelPool`/`ClusterModel`/`Model`/`ModelSyncJob`/`ModelWarmup`）、`kubectl-modeldock` 与多源同步能力 |
| `docs/architecture.md` | 补充 `Model`（租户隔离根目录）、`ModelSyncJob`、`ModelWarmup` 架构图与机制；更新 `MountRequest`（`kind: Model`、`injectServingEnv`）与 `modeldock.scclabs.dev/accept-license`、`has-mounts` 标签说明；明确区分“独立 Pool 硬隔离”与“`accessPolicy` 准入软控制” |
| `docs/crd.md` | 完整记录 `TenantManaged` 池隔离规则、`ClusterModel.spec.accessPolicy`、`status.versionUsage`，以及 `Model`、`ModelSyncJob`、`ModelWarmup` 规格与准入规则 |
| `docs/deployment.md` | 更新 `values.yaml`（`metrics.serviceMonitor`/`prometheusRule`、`rbac.modelViewer.additionalLabels`、`syncNamespace`、`--publish-image`）；补充 `modeldock-publish` 全部子命令（`gc`/`verify`/`promote`/`export`/`warmup` 及 S3/OCI 下载）与 `kubectl-modeldock` 用法 |
| `docs/development.md` | 更新目录结构、新增 `hack/e2e/run-features.sh` 端到端测试说明、`make build` 产物清单（含 `kubectl-modeldock`） |

### 4.2 自动化一致性门禁（CI）
在 `.github/workflows/` 中强化四项自动检查：
1. `make manifests generate` 后 `git diff --exit-code`（确保 CRD、RBAC、Webhook、Chart CRDs 100% 同步）；
2. `api/go.mod` 依赖审计（禁止出现 `controller-runtime`、云 SDK 等非白名单依赖）；
3. `make lint` + `make helm-lint`（覆盖 `metrics.enabled=true`、`serviceMonitor.enabled=true`、`prometheusRule.enabled=true` 等组合）；
4. `make test`（单元 + envtest + 规模基准回归）。

---

## 5. 模块四：性能、资源消耗与支撑规模 10000x 级优化方案

### 5.1 瓶颈量化分析与目标对比

以 **10,000 Namespace / 10,000 Node / 100,000 Pod / 1,000 Model / 100,000 Job** 超大规模集群为目标基准：

| 热点 / 资源消耗点 | 当前复杂度 / 消耗 | 优化后复杂度 / 消耗 | 理论提升倍数 |
|---|---|---|---|
| **1. 模型活跃 Pod 引用统计（`computeVersionUsage`）** | 每次模型 Reconcile 全量 `List` 100k Pod + 100k 次 `json.Unmarshal`：$O(M \times P) \approx 10^8$ 次解析 | Informer 增量维护 `UsageTracker`（按 `podUID` 增量 `+1/-1`），Reconcile $O(1)$ 内存读取 | **$> 10,000\times$ CPU 与内存分配降低** |
| **2. Pod Webhook 预热亲和查询（`attachWarmupHints`）** | 每次 Pod 创建全量 `List` `ModelWarmupList`：$O(W)$ + 深拷贝 | `ModelWarmupReconciler` 维护无锁 `atomic.Pointer[map[string]string]` 快照，Webhook $O(1)$ 零分配查表 | **$> 1,000\times$ 延迟与分配降低** |
| **3. `corev1.Node` Informer 缓存内存** | 全量缓存原始 `Node`（含 `Images`/`VolumesInUse`/`Addresses`，~30KB/节点 × 10k = **~300MB–1GB RSS**） | `TransformNode` 仅保留 `Name`/`Labels`/`Unschedulable`/`NodeReady`（~200B/节点 × 10k = **~2MB**），且仅在启用 Warmup 时注册 | **$> 150\times$ 内存降低** |
| **4. `batch/v1.Job` Informer 缓存内存** | 无 Label 过滤，缓存全集群 100k 业务 Job（~10KB/Job = **~1GB+ RSS**） | `CacheOptions()` 按 `modeldock.scclabs.dev/managed=true` 过滤 + `TransformJob`（仅保留活跃 modeldock Job ~10 个 = **< 50KB**） | **$> 10,000\times$ 内存降低** |
| **5. Webhook 通配池选择（`resolveAllPools`）** | 每次创建遍历所有池并实时解析 `LabelSelector` | 维护预编译 `SelectorCache`（按 `pool.Generation` 缓存已编译 `labels.Selector`） | **$10\times \sim 100\times$ CPU 降低** |
| **6. Prometheus 指标时序泄漏** | 删除模型/版本后 `ModelVersions`/`ModelActivePods` 永不释放，长周期内存线性增长 | 删除/变更时调用 `DeletePartialMatch` 清理废弃时序 | **消除长期内存泄漏（稳态常量内存）** |

### 5.2 关键技术实现细节

#### 5.2.1 增量式 $O(1)$ `UsageTracker`（替代全量 PodList）
- 新建 `internal/controller/usage_tracker.go`：
  - 内部结构：`mu sync.RWMutex`、`byPod map[types.UID][]modelVersionKey`、`counts map[modelVersionKey]int32`。
  - 在 Pod Informer 的 `Add` / `Update` / `Delete` 回调中：
    - 若 Pod 为活跃态（非 `Succeeded`/`Failed` 且 `DeletionTimestamp.IsZero()`），仅当 `byPod[uid]` 尚未记录时解析一次 `AnnotationResolved` 并 `+1`；
    - 若 Pod 变为终态或被删除，直接从 `byPod[uid]` 取出已缓存的 key 列表执行 `-1`（**全程无需再次 `json.Unmarshal`**）并删除 `byPod[uid]`；
    - 仅当某个 `(kind, ns, model, version)` 的计数发生变化时，向 `ClusterModelReconciler` / `ModelReconciler` 投递该模型的 Reconcile 请求，并同步更新 `metrics.ModelActivePods`（计数归零时置 0 或清理）。
  - `ClusterModelReconciler` / `ModelReconciler` 调用 `UsageTracker.Get(kind, ns, name)` 实现 **$O(1)$ 零分配**读取。

#### 5.2.2 `CacheOptions()` 全面极限裁剪（`internal/controller/cache.go`）
- 新增 `batch/v1.Job` 缓存规则：`Label: modeldock.scclabs.dev/managed=true` + `TransformJob`（剥离 `Spec`、`ManagedFields`、`Annotations`，仅保留 `Name`/`Namespace`/`OwnerReferences`/`Status.Conditions`）。
- 新增 `corev1.Node` 缓存规则：`TransformNode`（剥离 `Images`、`VolumesAttached`、`VolumesInUse`、`Addresses`、`Capacity`、`Allocatable`、`Annotations`、`ManagedFields`，仅保留 `Name`、`Labels`、`Spec.Unschedulable` 与 `NodeReady` 条件）。
- 现有 `TransformNamespace` / `TransformPersistentVolume` / `TransformPersistentVolumeClaim` / `TransformMountedPod` 继续保持极简裁剪。

#### 5.2.3 无锁 `WarmupIndex`（Webhook 零 List 热路径）
- 新建 `internal/controller/warmup_index.go`：维护 `atomic.Pointer[map[string]string]`（key=`model/version`，value=`nodeLabelKey`）。
- `ModelWarmupReconciler` 在节点预热完成或 `ModelWarmup` 删除时原子替换不可变 map 快照；`PodMutator` 直接读指针查表（无锁、零 API/Cache List、零堆分配）。

#### 5.2.4 `internal/publish` 高吞吐零额外分配
- `internal/publish/promote.go` 的 `copyDir` 复用 `hashBufPool`（1MiB `sync.Pool`）通过 `io.CopyBuffer` 拷贝，避免为每个大权重分片重复分配缓冲区。
- `internal/publish/gc.go` 对大目录遍历采用流式判断，减少中间 slice 分配。

---

## 6. 模块五：安全漏洞与权限泄露修复方案

| 编号 | 风险等级 | 漏洞描述 | 修复方案 |
|---|---|---|---|
| **S1** | **Critical** | `ModelSyncJob` 为 Namespaced CRD，允许任意 `spec.rwVolumeSource`（含 `hostPath: /`）、任意 `spec.image`、任意 `spec.serviceAccountName`，控制器无命名空间限制且生成的 `batch/v1.Job` 无 `SecurityContext`，一旦租户拥有创建权限即可提权/宿主机逃逸 | 1. Manager 新增 `--sync-namespace`（默认 `POD_NAMESPACE`），`ModelSyncJobReconciler` 与 `ModelSyncJobValidator` 拒绝处理其他命名空间的 `ModelSyncJob`；<br>2. `ModelSyncJobValidator` 严格限定 `rwVolumeSource` 仅允许 `PersistentVolumeClaim` / `NFS` / `CSI`（严禁 `HostPath`/`EmptyDir` 等）；<br>3. 生成的 Job 强制 PSA `restricted` `SecurityContext`（`runAsNonRoot: true`、`runAsUser: 65532`、`readOnlyRootFilesystem: true`、`allowPrivilegeEscalation: false`、`capabilities.drop: [ALL]`、`seccompProfile: RuntimeDefault`），并在未显式允许时禁用自定义 `Image` 覆盖 |
| **S2** | **Critical** | `ModelWarmup` 无 Validating Webhook，且允许 `mode: CustomCommand` + 任意 `spec.image` + 任意 `spec.command` 直接按 `nodeName` 调度到所有节点，且 Pod 无 `SecurityContext` 并自动挂载 ServiceAccount Token | 1. 新增 `ModelWarmupValidator` Webhook，校验模型存在且就绪、目标 `namespace` 已被池选中且不在排除列表、校验命令与镜像策略（默认关闭任意 `CustomCommand` 或仅允许集群管理员且限制只读安全上下文）；<br>2. 预热 Job 强制 `automountServiceAccountToken: false`（纯文件预读不需要任何 API Token）及完整 PSA `restricted` `SecurityContext` |
| **S3** | **High** | `ModelValidator`（`internal/webhook/v1alpha1/model_webhook.go`）只校验 `pool.Purpose == TenantManaged`，未校验 `Model.Namespace` 是否被池的 `namespaceSelector` 选中（或处于排除列表） | 在 `ModelValidator.validatePool` 中加载 `Namespace` 并调用 `selection.Selects(pool, ns, excluded)`，未选中直接拒绝创建 |
| **S4** | **High** | `internal/hub/oci.go` 中：<br>1. `exchangeOCIBearerToken` 直接向 `Www-Authenticate` 响应头指定的任意 `realm` URL 发送 `Username/Password/Token`（可能被恶意镜像站劫持到 HTTP 明文或内网 SSRF 地址）；<br>2. `extractTar` 解压 gzip tar 未限制解压总字节数（存在 gzip bomb 磁盘打满风险） | 1. 校验 `realm` 必须为合法 URL，当原始 registry 为 HTTPS 时严禁降级到 HTTP，且仅在同源或显式受信任场景携带基本凭据；<br>2. 在 `extractTar` 中引入最大单文件与总解压大小上限保护（默认 2TiB 或可配置上限，拒绝异常膨胀流），并在出错/摘要校验失败时清理已解压的脏文件 |
| **S5** | **Medium** | `internal/hub/s3.go` 在 `defaultHTTPClient` 重定向时可能保留 `X-Amz-*` 头；且 `listS3` 分页无最大页数保护（恶意服务端可构造死循环分页） | 在 `CheckRedirect` 中跨 Host 同时清除 `Authorization`、`X-Amz-Security-Token`、`X-Amz-Date`、`X-Amz-Content-Sha256`；为 `listS3` 增加最大分页数上限（如 10,000 页） |
| **S6** | **Medium** | `charts/modeldock/templates/admissionpolicy.yaml` 的 `protect-pod-mounts` 仅拦截 `CREATE pods`，未拦截 `UPDATE pods/ephemeralcontainers`，租户可能通过 `kubectl debug` 注入读写挂载受管 PVC 的临时容器 | 在 `protect-pod-mounts` VAP 中增加 `UPDATE` `pods/ephemeralcontainers` 拦截规则，确保临时容器引用 `modeldock-pool-*` 卷时也必须 `readOnly: true` |
| **S7** | **Medium** | `config/rbac/role.yaml` 中 Manager 对 `nodes` 拥有 `update` 权限（实际仅需 `patch` 标签），对 `clustermodels` 拥有全局 `update`/`patch`/`create` 权限 | 将 `nodes` RBAC 收窄为 `get;list;watch;patch`（移除 `update`）；`ModelSyncJob` / `ModelWarmup` 控制器支持通过 `--enable-sync-controller` / `--enable-warmup-controller` 按需启停，最小化默认攻击面 |

---

## 7. 模块六：潜在 Bug 根因与修复方案

| 编号 | 位置 | Bug 根因 | 修复方案 |
|---|---|---|---|
| **B1** | `internal/controller/modelwarmup_controller.go` | `ModelWarmup` 被删除后，节点上已打的 `modeldock.scclabs.dev/warmed-<hash>=true` 标签永远残留；且控制器未 Watch `Node`，新加入的节点不会自动触发预热 | 1. 为 `ModelWarmup` 增加 Finalizer `modeldock.scclabs.dev/warmup-cleanup`，删除时清理节点上对应标签并更新 `WarmupIndex`；<br>2. 增加 `Node` Watch（仅响应 `NodeReady` 变更与 `Labels` 变更）自动预热匹配的新节点 |
| **B2** | `internal/controller/modelsyncjob_controller.go` | 1. 若 `ModelSyncJob` 指向已存在的 `ClusterModel`，但 `syncJob.Spec.PoolRef != cm.Spec.PoolRef`，控制器未校验，会导致权重发布到错误的池；<br>2. 缺少同池并发 SyncJob 上限控制 | 1. 校验 `cm.Spec.PoolRef == syncJob.Spec.PoolRef`，不一致时立即标记 `Failed`（`Reason: PoolMismatch`）；<br>2. 增加 `--max-concurrent-syncs-per-pool`（默认 `2`），超限时 `RequeueAfter: 15s` 排队等待 |
| **B3** | `internal/controller/clustermodel_controller.go` & `model_controller.go` | 当某模型最后一个挂载 Pod 退出后，`computeVersionUsage` 返回 `nil`，导致循环不再执行，`metrics.ModelActivePods` 永远停留在 `1` 而不会归零 | 由 `UsageTracker` 在计数变化时直接同步 `metrics.ModelActivePods.Set(float64(count))`，并在归零时显式置 `0`（模型删除时 `DeletePartialMatch` 清理） |
| **B4** | `internal/webhook/v1/pod_webhook.go` | `checkConflicts` 按 `e.model` 字符串判重而非 `(kind, name)`，导致同 Pod 挂载同名 `ClusterModel` 和 `Model` 时报错信息误称 `ClusterModel "x" is requested more than once` | 将判重 key 改为 `(e.modelKind, e.model)`，同时明确提示同名模型引发的 `MODEL_<NAME>_DIR` 环境变量冲突 |
| **B5** | `internal/controller/clustermodelpool_controller.go` | `SetupWithManager` 仅 Watch 了 `ClusterModel`，未 Watch `Model`；导致 `TenantManaged` 池进入删除阻塞（`ModelsReferencePool`）后，即使删除了所有引用它的 `Model`，池也不会被重新入队解锁 | 在 `ClusterModelPoolReconciler.SetupWithManager` 中增加对 `Model` 的 Watch（通过 `spec.poolRef` 映射到池名称） |
| **B6** | `internal/publish/gc.go` | `--prune-unregistered` 只查询了 `ClusterModelList`，若在 `TenantManaged` 池根目录运行会误将合法的 `Model` 目录识别为未注册并删除 | 新增 `--namespace` 参数支持，或同时检查 `ClusterModelList` 与目标命名空间的 `ModelList` |
| **B7** | `internal/hub/oci.go` | `fetchOCILayer` 解压 tar 或下载文件在 digest 校验失败时，已写入 `OutDir` 的文件未被清理，可能污染后续重试 | 先解压到同目录临时子目录（或记录写入路径），校验 digest 通过后再原子移入目标位置，失败时 `RemoveAll` 清理 |
| **B8** | `cmd/kubectl-modeldock/main.go` | 标准库 `flag.FlagSet` 遇到首个位置参数即停止解析 flag，导致 `kubectl modeldock usage my-model -n ws-a` 报错 | 在 `run()` 解析前增加轻量参数重排（将 `-flag` / `--flag` 移至位置参数之前），完全兼容 `kubectl` 参数习惯 |

---

## 8. 分阶段落地计划与验收标准

### 8.1 实施阶段
1. **阶段 1（安全与 Bug 修复，优先级最高）**：落地 S1–S7 与 B1–B8，补齐 `ModelWarmupValidator`、VAP 规则与安全单测/envtest。
2. **阶段 2（极致性能与规模优化）**：落地 `UsageTracker`、`WarmupIndex`、`CacheOptions()` 的 `Node`/`Job` 裁剪、`SelectorCache` 与指标清理，更新并运行 `scale_bench_test.go` 与 `pod_webhook_bench_test.go` 对比优化前后数据。
3. **阶段 3（去耦、简化与文档一致性）**：移除外部项目硬编码、清理 `projector.Projection`、抽取共享控制器/Webhook 逻辑、全面同步 `README.md` 与 `docs/*.md` 及 `config/samples/`。
4. **阶段 4（全量验证与集群回归）**：
   - `make manifests generate && make lint && make test && make helm-lint`
   - `go test -bench=. -benchmem ./internal/controller ./internal/webhook/v1`
   - 构建推送镜像并在 `bz1-dev1` 滚动升级部署，运行 `make test-e2e` 与 `hack/e2e/run-features.sh` 全量通过。

### 8.2 验收指标
- **安全**：`ModelSyncJob` 拒绝非管理员命名空间与 `hostPath`；`ModelWarmup` 拒绝未授权命令且 `automountServiceAccountToken=false`；`Model` 拒绝未选中命名空间；VAP 拦截 `pods/ephemeralcontainers` 非只读挂载；OCI/S3 均通过安全单测。
- **性能与内存**：
  - `ClusterModelReconciler` 在 10k 挂载 Pod 场景下 `UsageTracker.Get` 耗时 `< 1µs`、`0 allocs/op`；
  - `PodMutator` 在 1,000 `ModelWarmup` 场景下 `WarmupIndex` 查表 `< 100ns`、`0 allocs/op`；
  - `CacheOptions()` 裁剪后 `Node` 与 `Job` 缓存内存降低 `> 98%`（单节点 `< 250B`，非受管 Job `0B`）。
- **一致性与无耦合**：全仓库零 `workspace.scclabs.dev` / `TrainPilot` / `infersvc` 硬编码依赖；所有文档与 5 个 CRD、CLI、Helm 参数 100% 一致；`make lint` 0 issues；全量单测、envtest、真实集群 E2E 100% 通过。
