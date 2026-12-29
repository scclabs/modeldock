# modeldock 后续常见功能推荐与实施方案

本文档基于 `modeldock` 当前架构（`modeldock.scclabs.dev/v1alpha1`，Kubernetes ≥ 1.30）及已预留的扩展点，梳理在生产级 AI 基础设施中**最常见、投入产出比最高**的后续功能建议，并给出可直接落地的技术实施方案、分阶段路线图与验收标准。

---

## 1. 现状基线与演进原则

### 1.1 当前已具备的核心能力

- **共享存储投影与自愈**：`ClusterModelPoolReconciler` 按 `namespaceSelector` 投影只读 Shadow PV/PVC，自动修复漂移与 `Released` 状态，配合 `ValidatingAdmissionPolicy` 防止租户篡改。
- **无侵入 Pod 挂载注入**：Pod Mutating Webhook 解析 `modeldock.scclabs.dev/mounts`，注入只读 PVC、`subPath` 与环境变量，校验 LoRA 与基座版本一致性，并写入 `modeldock.scclabs.dev/resolved`。
- **CLI 发布流水线**：`modeldock-publish` 支持 HuggingFace / ModelScope 断点续传下载、严格安全预检、内容摘要计算、`blobs/sha256/` 硬链接去重与原子发布。
- **已预留的扩展锚点**：
  - `ClusterModelPoolSpec.Purpose` 已定义 `TenantManaged`（二期预留）；
  - `MountRequest.Kind` 已定义 `Model`（命名空间级模型预留）；
  - `ModelVersion.ServingProfile` 与 `LineageSpec` 已具备推理契约与血缘数据结构；
  - Manager 已内置 `--metrics-bind-address` 与 HTTPS authn/authz 指标框架，尚未注册业务指标。

### 1.2 演进硬性原则

所有新增功能必须恪守以下架构契约：

1. **只读与不可变契约不可削弱**：Shadow PV/PVC 永远只读；已 `Ready` 的版本目录与 `digest` 不可变；Webhook 禁止直接删除 `Ready` 版本或回退为 `Preparing`。
2. **明确区分“存储硬隔离”与“准入软控制”**：凡涉及多租户数据隔离的能力，必须落实到独立导出/独立 PV 根目录，不能依赖 `subPath` 作为安全边界。
3. **`api/` 模块保持轻量**：`api/` 仅依赖 `k8s.io/api` 与 `k8s.io/apimachinery`，禁止引入 `controller-runtime` 等重依赖。
4. **代码生成一致性**：凡变更 `*_types.go` 或 kubebuilder 标记，必须通过 `make manifests generate` 同步 CRD、RBAC、Webhook 与 Helm Chart，严禁手改生成产物。
5. **向后兼容**：新增字段均设为可选并保持现有注解契约与默认值不变，支持平滑滚动升级。

---

## 2. 推荐功能总览与优先级矩阵

| 编号 | 功能模块 | 优先级 | 核心痛点 | 主要涉及组件 | 预计周期 |
|---|---|---|---|---|---|
| **F1** | 可观测性体系（业务 Prometheus 指标、ServiceMonitor 与告警规则） | **P0** | 缺少池健康度、Webhook 拒绝原因、模型挂载热度等生产监控 | `internal/metrics`、`internal/controller`、`internal/webhook`、`charts/modeldock` | 1~2 周 |
| **F2** | 存储治理：垃圾回收（GC）、完整性巡检（`verify`）与引用追踪 | **P0** | 无法安全清理孤儿 blob / 废弃版本、无法快速定位谁在挂载某模型、无法校验底层文件静默漂移 | `internal/publish`、`cmd/modeldock-publish`、`internal/controller` | 2~3 周 |
| **F3** | 声明式发布流水线（`ModelSyncJob` CRD）与多源下载（S3 / OSS / OCI） | **P0** | 依赖手写 Job YAML 发布，难对接 GitOps；内网对象存储与私有 OCI 模型仓无法直接接入 | `api/v1alpha1`、`internal/controller`、`internal/hub` | 3~4 周 |
| **F4** | 命名空间级私有模型（`Model` CRD 与 `TenantManaged` 池） | **P1** | 租户微调产出的私有 LoRA/Checkpoint 不适合注册为全局 `ClusterModel` | `api/v1alpha1`、`internal/controller`、`internal/webhook`、`charts/modeldock` | 4~5 周 |
| **F5** | `kubectl-modeldock` 运维插件与推理框架集成增强 | **P1** | 排障依赖复杂 `jsonpath`；`ServingProfile` 尚未自动赋能 vLLM/SGLang 启动 | `cmd/kubectl-modeldock`、`internal/webhook/v1` | 2~3 周 |
| **F6** | 模型级细粒度准入策略（Model ACL / 许可门禁） | **P1** | 同一池内闭源/合规受限模型无法按租户或审批状态控制挂载准入 | `api/v1alpha1`、`internal/webhook/v1` | 2 周 |
| **F7** | 多集群元数据同步与 GitOps 导出（Catalog Sync） | **P2** | 多集群共享/同步存储时，`ClusterModel` CR 需重复手工维护 | `cmd/modeldock-publish`、独立同步控制器 | 2~3 周 |
| **F8** | 大模型缓存预热与拓扑感知调度辅助 | **P2** | 超大模型（如 671B）冷启动首次读取受限于客户端缓存未预热 | 预热控制器/Job、`internal/webhook/v1` | 3~4 周 |

---

## 3. 分功能详细实施方案

---

### F1（P0）：可观测性体系（业务指标、ServiceMonitor 与告警规则）

#### 3.1.1 背景与目标
当前 Manager 仅开启了 `controller-runtime` 默认指标，无法直接观测各模型池投影成功率、Webhook 注入延迟/拒绝原因分布、证书剩余有效期以及各模型的实际使用热度。

#### 3.1.2 技术方案

1. **新增 `internal/metrics` 包**，统一向 `sigs.k8s.io/controller-runtime/pkg/metrics.Registry` 注册以下指标（控制标签基数，避免将高基数 `pod` 名称作为 label）：

   | 指标名 | 类型 | 标签 | 含义 |
   |---|---|---|---|
   | `modeldock_pool_projected_namespaces` | Gauge | `pool` | 池当前 Bound 的 Shadow PVC 数量 |
   | `modeldock_pool_failed_namespaces` | Gauge | `pool` | 池投影失败的 Namespace 数量 |
   | `modeldock_pool_ready` | Gauge | `pool` | 池是否处于 `Ready=True`（0/1） |
   | `modeldock_model_versions` | Gauge | `pool`, `category`, `artifact_type`, `state` | 各状态模型版本数 |
   | `modeldock_webhook_requests_total` | Counter | `webhook`, `result` (`allowed`/`denied`/`warned`/`errored`), `reason` | Webhook 准入决策计数 |
   | `modeldock_webhook_duration_seconds` | Histogram | `webhook` | Webhook 处理耗时分布 |
   | `modeldock_model_mount_injections_total` | Counter | `pool`, `model`, `version` | Pod 注入成功的模型挂载次数 |
   | `modeldock_cert_expiry_timestamp_seconds` | Gauge | `secret` | Webhook 服务端证书过期时间戳 |

2. **Helm Chart 增强（`charts/modeldock/`）**：
   - 新增 `metrics.serviceMonitor.enabled`、`interval`、`scrapeTimeout`、`additionalLabels`，渲染 `monitoring.coreos.com/v1` `ServiceMonitor`（适配 HTTPS + BearerToken/TLS 配置）。
   - 新增 `metrics.prometheusRule.enabled`，内置核心告警规则：
     - `ModeldockPoolDegraded`：池 `Degraded=True` 持续超过 5 分钟；
     - `ModeldockWebhookHighDenialRate`：Webhook 拒绝率异常升高；
     - `ModeldockWebhookCertExpiringSoon`：证书剩余有效期不足 7 天；
     - `ModeldockManagerDown`：可用副本数为 0。

#### 3.1.3 涉及变更与验收标准
- **新增/修改文件**：`internal/metrics/metrics.go`、`internal/controller/clustermodelpool_controller.go`、`internal/controller/clustermodel_controller.go`、`internal/webhook/v1/pod_webhook.go`、`internal/webhook/v1alpha1/*.go`、`charts/modeldock/templates/servicemonitor.yaml`、`charts/modeldock/templates/prometheusrule.yaml`、`charts/modeldock/values.yaml`。
- **验收标准**：
  - 单元测试校验指标注册与计数递增正确；
  - `make helm-lint` 在 `metrics.enabled=true` 且开启 `serviceMonitor`/`prometheusRule` 时渲染无误；
  - 真实集群通过 Prometheus / `curl` 可抓取全部 `modeldock_*` 指标。

---

### F2（P0）：存储治理：垃圾回收（GC）、完整性巡检（`verify`）与引用追踪

#### 3.2.1 背景与目标
长期运行后，共享文件系统会面临三类运维问题：
1. `staging/` 中因中断遗留的临时目录、`blobs/sha256/` 中因版本下线产生的孤儿硬链接持续占用昂贵全闪空间；
2. 运维无法安全判断某个 `Deprecated` 版本是否仍有 Pod 在运行，不敢清理；
3. 缺少周期性手段验证磁盘上已发布目录的内容摘要与 `ClusterModel.spec.versions[].digest` 一致。

#### 3.2.2 技术方案

1. **模型版本引用追踪（Usage Tracking）**：
   - Pod Mutating Webhook 注入成功后，除 `modeldock.scclabs.dev/resolved` 注解外，在 Pod 上追加标准标签 `modeldock.scclabs.dev/has-mounts: "true"`（单标签、低基数，便于列表过滤）。
   - 在 `ClusterModelReconciler` 中（或独立的轻量化 Usage 索引器）对带 `modeldock.scclabs.dev/has-mounts=true` 的活跃 Pod 建立内存 Field/Label Index，按 `(model, version)` 聚合当前运行中的 Pod 数：
     - 写入 `ClusterModel.status.versionUsage[]`（`version`、`activePods`、`lastUpdated`）或按需通过指标 `modeldock_model_active_pods{model,version}` 暴露；
     - 注意：避免频繁写 `ClusterModel.status` 造成 API Server 写放大，采用节流刷新（如每 30s 或数量在 `0 <-> >0` 边界变化时更新 status）。

2. **安全版本退役与存储回收（`modeldock-publish gc`）**：
   - 新增版本状态 `Retired`（或在现有状态机下支持先 `Deprecated` → 确认 `activePods == 0` → 删除 CR 中该 `Deprecated` 版本记录，Webhook 校验若目标版本为 `Deprecated` 且仍有活跃 Pod 引用时拒绝或告警）。
   - 新增 CLI 子命令 `modeldock-publish gc --root DIR [--dry-run] [--staging-ttl 24h] [--prune-unregistered]`：
     - **清理过期 `staging/`**：删除超过 `--staging-ttl` 且无活跃写锁（`.lock`）的临时目录；
     - **清理已下线版本目录**：当开启 `--prune-unregistered` 且未设 `--skip-api` 时，比对 `published/<model>/<version>` 与集群中 `ClusterModel` 记录，仅清理 CR 中已移除且确认无 Pod 引用的目录（默认 `--dry-run=true` 防误删）；
     - **清理孤儿 `blobs/sha256/<hex>`**：扫描 `blobs/sha256/`，通过 `stat.Nlink == 1` 判断该 blob 已不被任何 `published/` 版本硬链接引用，安全删除（并发发布保护：跳过 mtime 距今不足 1 小时的 blob，避免误删正在进行中的去重文件）。
   - Helm Chart 可选提供 `gc.cronJob` 模板（仅在用户显式配置读写 PVC 时启用）。

3. **内容完整性巡检（`modeldock-publish verify`）**：
   - 新增 CLI 子命令 `modeldock-publish verify --root DIR [--model NAME] [--version V] [--concurrency N]`：
     - 复用 `internal/publish` 的确定性摘要算法，重算 `published/<model>/<version>` 摘要并与 `ClusterModel.spec.versions[].digest` 比对；
     - 检查 `current` 软链是否指向 `spec.defaultVersion` 且目标存在；
     - 输出 JSON/表格报告，发现不一致时以非零退出码退出，便于接入 CI/CronJob 告警。

#### 3.2.3 涉及变更与验收标准
- **新增/修改文件**：`internal/publish/gc.go`、`internal/publish/verify.go`、`cmd/modeldock-publish/main.go`、`internal/webhook/v1/pod_webhook.go`、`internal/controller/clustermodel_controller.go`。
- **验收标准**：
  - 单元测试覆盖：`nlink == 1` 孤儿 blob 回收、`nlink > 1` 活跃 blob 保留、并发窗口内新建 blob 保护、`verify` 篡改检测；
  - `e2e` 验证：删除某文件后 `modeldock-publish verify` 准确报出 digest mismatch。

---

### F3（P0）：声明式发布流水线（`ModelSyncJob` CRD）与多源下载（S3 / OSS / OCI）

#### 3.3.1 背景与目标
当前发布模型需手工构造两容器 Job（见 `config/samples/job-publish.yaml`），缺少凭据统一管理、并发度控制、失败重试、进度追踪与 GitOps 声明式体验；同时企业内网大量模型存放在 S3 / MinIO / 阿里云 OSS 或私有 OCI Registry（ORAS/ModelPack），而非公网 HuggingFace。

#### 3.3.2 技术方案

1. **扩展 `internal/hub` 多源下载后端**：
   - 抽象 `Downloader` 接口，在现有 `HuggingFace` / `ModelScope` 基础上新增：
     - **`S3`（兼容 MinIO / 阿里云 OSS / 腾讯云 COS）**：支持 `endpoint`、`bucket`、`prefix`、`region`、静态 AK/SK（Env/Secret）及 IRSA/Workload Identity，沿用 `*.part` 断点续传与并发分片下载；
     - **`OCI`（OCI Artifact / ModelPack）**：支持从私有 Harbor/GHCR 拉取模型层并解包校验到 `staging/`，复用集群 `imagePullSecrets` 语义。
   - `modeldock-publish download` 新增 `--provider S3|OCI` 及对应参数（`--bucket`、`--prefix`、`--region`、`--oci-ref`）。

2. **新增 `ModelSyncJob` CRD（`modeldock.scclabs.dev/v1alpha1`，Cluster 或 Operator Namespace 级）**：
   ```yaml
   apiVersion: modeldock.scclabs.dev/v1alpha1
   kind: ModelSyncJob
   metadata:
     name: sync-qwen3-32b-v1
     namespace: modeldock-system
   spec:
     poolRef: public-models
     modelName: qwen3-32b-instruct
     version: v1
     artifactType: FullWeight        # 首次注册模型时使用
     displayName: Qwen3-32B-Instruct
     setDefault: true
     source:
       provider: HuggingFace         # HuggingFace | ModelScope | S3 | OCI
       repoID: Qwen/Qwen3-32B
       revision: main
       secretRef:
         name: hf-token
     options:
       dedup: true
       allowUnsafeFormats: false
       concurrency: 4
     rwVolumeSource:                 # 指向管理员可读写的池存储卷（或引用 Pool 级配置的发布卷）
       persistentVolumeClaim:
         claimName: modeldock-publish-rw-public-models
   ```
   - **控制器编排逻辑（`ModelSyncJobReconciler`）**：
     - 校验目标 `ClusterModelPool` 存在、目标版本尚未处于 `Ready`；
     - 自动创建 `batch/v1` `Job`（InitContainer 执行 `modeldock-publish download`，主容器执行 `modeldock-publish publish --register`），以 `OwnerReference` 关联；
     - 限制同池并发同步 Job 数（避免打满出口带宽或共享存储写 IOPS）；
     - 将 Job 状态映射为 `ModelSyncJob.status.phase`（`Pending` / `Downloading` / `Publishing` / `Succeeded` / `Failed`）与标准 `Conditions`，记录 `digest`、`duration` 与失败原因；
     - 支持 `ttlSecondsAfterFinished` 自动清理底层 Job。

3. **安全考量**：
   - `ModelSyncJob` 仅部署在受控的管理员 Namespace（如 `modeldock-system`），不暴露给普通租户，避免租户滥用读写卷与外网 Token；
   - RBAC 将管理员/发布权限与租户只读权限严格隔离（租户与目录只读 RBAC 由外部管理，例如通过 `workspace` `rbac.extraAggregatedRoles` 配置）。

#### 3.3.3 涉及变更与验收标准
- **新增/修改文件**：`api/v1alpha1/modelsyncjob_types.go`、`internal/hub/s3.go`、`internal/hub/oci.go`、`internal/controller/modelsyncjob_controller.go`、`internal/webhook/v1alpha1/modelsyncjob_webhook.go`、`charts/modeldock/templates/`。
- **验收标准**：
  - `api/` 不引入 AWS SDK / OCI SDK，保持零重依赖；
  - `make manifests generate` 通过；
  - envtest 验证 Job 创建、状态流转、重复版本拒绝与并发限流；
  - 真实集群验证 S3/MinIO 与 HuggingFace 通过 `ModelSyncJob` 端到端自动发布并自动更新 `ClusterModel` 为 `Ready`。

---

### F4（P1）：命名空间级私有模型（`Model` CRD 与 `TenantManaged` 池）

#### 3.4.1 背景与目标
`api/v1alpha1` 中已为二期预留了 `PoolPurposeTenantManaged` 与 `MountKindModel`。在真实 AI 平台中，租户在自己的 Namespace 下通过训练任务（TrainTask）或 DevBox 产出的私有微调模型、业务专属 LoRA 往往只允许本 Namespace 使用，不希望污染全局 `ClusterModel` 视图，也不应被其他租户看到。

#### 3.4.2 技术方案

1. **存储隔离架构（坚守可见性边界）**：
   - `ClusterModelPool` 当 `spec.purpose: TenantManaged` 时，控制器**不共享同一根目录**，而是通过 CSI `volumeAttributes` 模板（如 `subDir: "{namespace}/published"`）或按 Namespace 独立的存储导出路径，确保每个 Namespace 的 Shadow PV 根目录仅指向该租户自己的 `published/` 目录；
   - 准入校验强制要求：`TenantManaged` 池必须使用支持按 `{namespace}` 隔离根目录的源模板（拒绝所有 Namespace 共享同一静态 NFS `path`）。

2. **新增 Namespaced CRD：`Model`（简称 `model`）**：
   - 复用 `api/v1alpha1/common_types.go` 中的 `ModelVersion`、`ServingProfile`、`LoRASpec`、`LineageSpec`；
   - `spec.poolRef` 必须指向 `purpose: TenantManaged` 且选中当前 Namespace 的 `ClusterModelPool`；
   - `spec.baseModelRef` 支持引用集群级 `ClusterModel`（常见场景：租户私有 LoRA 挂载在平台公共基座 `ClusterModel` 之上）或同 Namespace 下的 `Model`，新增 `kind` 字段（默认 `ClusterModel`）。

3. **Pod Webhook 解析增强（`internal/webhook/v1/pod_webhook.go`）**：
   - 放开 `MountRequest.Kind == "Model"`：严格在 `pod.Namespace` 内查找 `Model`，**绝不跨 Namespace 查找，也绝不在 `Model` 与 `ClusterModel` 间隐式回退**；
   - 注入只读 PVC `modeldock-pool-<tenant-pool>`（同样受 `ValidatingAdmissionPolicy` 只读保护）及环境变量 `MODEL_<NAME>_DIR`；
   - 校验私有 LoRA 与公共基座 `ClusterModel` 的版本一致性。

4. **模型晋升（Promote）能力**：
   - `modeldock-publish promote --from-ns <ns> --model <name> --version <v> --to-pool <public-pool>`：将租户验证通过的私有 `Model` 经严格预检后拷贝/硬链接到公共池并注册为 `ClusterModel`，保留 `lineage.parentModelRef`。

#### 3.4.3 涉及变更与验收标准
- **新增/修改文件**：`api/v1alpha1/model_types.go`、`internal/controller/model_controller.go`、`internal/controller/clustermodelpool_controller.go`、`internal/projector/projector.go`、`internal/webhook/v1/pod_webhook.go`、`internal/webhook/v1alpha1/model_webhook.go`、`charts/modeldock/templates/rbac.yaml`。
- **验收标准**：
  - 租户 A 创建的 `Model` 在租户 B 中不可见且无法挂载；
  - 租户私有 LoRA（`kind: Model`）与公共基座（`kind: ClusterModel`）同 Pod 组合挂载通过 e2e 验证；
  - 准入测试拒绝未隔离根目录的 `TenantManaged` 池配置。

---

### F5（P1）：`kubectl-modeldock` 运维插件与推理框架集成增强

#### 3.5.1 背景与目标
1. 日常运维高频操作（查模型详情、查谁在用某模型、生成 Pod 挂载注解、排查池投影失败）目前需拼接冗长 `kubectl` 命令；
2. `ClusterModel` 中已探测并保存了完整的 `ServingProfile` 与 `LoRASpec`，但工作负载启动 vLLM / SGLang 时仍需手动复制 `tensor-parallel-size`、`max-model-len`、`trust-remote-code` 等参数。

#### 3.5.2 技术方案

1. **新增 `kubectl-modeldock` CLI 插件（`cmd/kubectl-modeldock/`）**：
   - `kubectl modeldock list [--pool P] [--category LLM] [--ready-only]`：表格展示模型、默认版本、大小、显存需求与推荐引擎；
   - `kubectl modeldock describe <model>[:version]`：展示 `ServingProfile`、`LoRASpec`、血缘、`digest` 与校验状态；
   - `kubectl modeldock usage <model>[:version] [-A | -n ns]`：筛选 `modeldock.scclabs.dev/has-mounts=true` 的 Pod 并解析 `modeldock.scclabs.dev/resolved`，输出正在使用该模型/版本的 Pod 列表；
   - `kubectl modeldock mount-snippet <model>[:version] [--lora <lora>[:v]]`：一键生成可直接粘贴的 Pod 注解 YAML 片段；
   - `kubectl modeldock doctor [pool]`：一站式诊断 Shadow PV/PVC 绑定状态、Webhook 证书有效期与 `ValidatingAdmissionPolicy` 状态。

2. **Pod Webhook 推理元数据按需注入**：
   - 在 `MountRequest` 中新增可选布尔字段 `injectServingEnv: true`（默认 `false`，保持完全向后兼容）；
   - 开启后，除 `MODEL_<NAME>_DIR` 外，自动注入只读元信息环境变量：
     - `MODEL_<NAME>_VERSION`
     - `MODEL_<NAME>_DIGEST`
     - `MODEL_<NAME>_RECOMMENDED_TP`（如存在）
     - `MODEL_<NAME>_MAX_MODEL_LEN`（如存在）
     - `MODEL_<NAME>_TRUST_REMOTE_CODE`（`"true"` / `"false"`）
   - 推理入口镜像（vLLM / SGLang 包装脚本）即可零硬编码读取推荐配置启动服务。

#### 3.5.3 涉及变更与验收标准
- **新增/修改文件**：`cmd/kubectl-modeldock/main.go`、`api/v1alpha1/annotations.go`、`internal/mounts/mounts.go`、`internal/webhook/v1/pod_webhook.go`、`Makefile`、`.github/workflows/release.yml`（随 Release 分发多平台二进制）。
- **验收标准**：
  - `kubectl modeldock usage` 与 `doctor` 具备单元测试并在真实集群验证通过；
  - `injectServingEnv` 开启与关闭时的 Pod 注入行为均有 Webhook 单测与 envtest 覆盖。

---

### F6（P1）：模型级细粒度准入策略（Model ACL / 许可门禁）

#### 3.6.1 背景与目标
某些商业授权模型（如 Llama 特定协议、内部合规模型）仅允许签署协议或带特定标签的租户 Namespace 挂载，但为每个此类模型单独划分物理 NFS 导出成本过高。

#### 3.6.2 技术方案

1. **在 `ClusterModelSpec` 新增可选 `accessPolicy` 字段**：
   ```yaml
   spec:
     accessPolicy:
       namespaceSelector:              # 可选：进一步收窄允许通过 Webhook 挂载该模型的 Namespace
         matchLabels:
           compliance.scclabs.dev/llama-approved: "true"
       requireLicenseAcceptance: false # 可选：要求 Pod 注解显式声明接受许可
   ```
2. **Webhook 准入校验**：
   - Pod Mutating Webhook 解析 `ClusterModel` 时，若存在 `accessPolicy.namespaceSelector`，检查目标 Namespace 是否匹配，不匹配则拒绝挂载并给出明确提示；
   - 在通配池挂载（`"pool": "*"`）或整池挂载场景下，**明确文档与警告提示**：`accessPolicy` 是**准入层软控制**（适用于规范化的平台工作负载与推理网关），不能替代独立 `ClusterModelPool` 的存储层硬隔离。需要防恶意租户直接浏览文件时，仍必须放入独立 Pool。

#### 3.6.3 涉及变更与验收标准
- **新增/修改文件**：`api/v1alpha1/clustermodel_types.go`、`internal/webhook/v1/pod_webhook.go`、`docs/architecture.md`、`docs/crd.md`。
- **验收标准**：
  - 未配置 `accessPolicy` 时行为与现有版本 100% 一致；
  - 配置后未匹配 Namespace 挂载被拒绝，匹配 Namespace 正常注入。

---

### F7（P2）：多集群元数据同步与 GitOps 导出（Catalog Sync）

#### 3.7.1 背景与目标
在多集群共享同一套底层全闪存储（或通过存储层异步复制到多地域集群）的场景下，平台需要在多个集群中保持 `ClusterModel` 目录、版本、`digest` 与 `defaultVersion` 一致。

#### 3.7.2 技术方案

1. **GitOps 清单导出（轻量优先）**：
   - 新增 `modeldock-publish export --out catalog/`：将当前集群已 `Ready` 的 `ClusterModel` 导出为清洗掉 `status`/`resourceVersion`/`uid` 的声明式 YAML（按池与模型分文件），支持直接纳入 GitOps 仓库由 ArgoCD / Flux 分发到目标集群。
2. **目标集群就绪门禁（可选）**：
   - 对于异步复制的存储后端，目标集群在同步 `ClusterModel` 后，可结合 `F2` 的 `verify` 能力确认本地挂载路径中对应版本目录与 `digest` 已复制完成，再将其置为 `Ready`（或引入只读校验控制器避免 Pod 挂载到尚未同步完的空目录）。

#### 3.7.3 涉及变更与验收标准
- **新增/修改文件**：`cmd/modeldock-publish/main.go`、`internal/publish/export.go`。
- **验收标准**：导出 YAML 可直接 `kubectl apply` 到全新集群且通过全部 CRD/Webhook 校验。

---

### F8（P2）：大模型缓存预热与拓扑感知调度辅助

#### 3.8.1 背景与目标
对于 100B~671B 级大模型，即使在全闪共享文件系统上，首次冷加载仍可能经历几十秒的客户端缓存预热与元数据读取。在推理弹性扩容场景下，希望能提前将热点模型预热到目标 GPU 节点并引导 Pod 优先调度到已预热节点。

#### 3.8.2 技术方案

1. **新增 `ModelWarmup` CRD（可选组件）**：
   - 指定 `modelRef`（`name` + `version`）、`nodeSelector`（目标 GPU 节点池）与 `mode`（`PageCache` / `JuiceFSWarmup` / `CustomCommand`）；
   - 控制器在匹配节点上调度轻量一次性 Pod（挂载只读 Shadow PVC，按并发分片读取权重文件触发内核 Page Cache 或 CSI 客户端本地缓存预热），完成后为节点打上带过期时间的标注或标签（如 `modeldock.scclabs.dev/warmed-<hash>=true`）。
2. **Pod Webhook 软亲和注入（可选开关）**：
   - 当 Pod 挂载了已预热的模型版本时，Webhook 可选向 Pod 注入低权重 `preferredDuringSchedulingIgnoredDuringExecution` 节点亲和规则，优先调度到已预热节点，不阻塞调度。

#### 3.8.3 涉及变更与验收标准
- 预热 Pod 严格只读挂载 Shadow PVC，遵循最小权限；
- 节点亲和始终为 `Preferred`（软亲和），绝不因预热未完成导致业务 Pod Pending。

---

## 4. 分阶段实施路线图（Roadmap）

```text
Phase 1（第 1~6 周）：生产运维闭环与声明式发布
  ├── F1：业务 Prometheus 指标 + ServiceMonitor + PrometheusRule
  ├── F2：modeldock-publish gc / verify + 活跃 Pod 引用追踪
  └── F3：S3/OCI 下载后端 + ModelSyncJob CRD 声明式发布控制器

Phase 2（第 7~13 周）：多租户私有模型与开发运维体验
  ├── F4：Model CRD（Namespaced）+ TenantManaged 池隔离落地 + promote
  ├── F5：kubectl-modeldock 插件 + ServingProfile 环境变量按需注入
  └── F6：ClusterModel 细粒度 accessPolicy 准入策略

Phase 3（按业务规模演进）：多集群与超大规模加速
  ├── F7：GitOps Catalog 导出与多集群元数据同步
  └── F8：大模型缓存预热（ModelWarmup）与拓扑感知软亲和调度
```

---

## 5. 跨功能工程约束与交付校验清单

每个功能 PR 合并前均需满足以下检查项：

- [ ] **API 与依赖隔离**：`cd api && go mod tidy`，确认 `api/go.mod` 未引入 `controller-runtime`、云厂商 SDK 等重依赖。
- [ ] **生成物同步**：修改 `*_types.go` 或 kubebuilder 标记后执行 `make manifests generate`，确认 `git diff` 中 `config/` 与 `charts/modeldock/templates/crds/` 同步更新且无手改痕迹。
- [ ] **只读与不可变回归**：新增 CRD/Webhook 不得破坏 Shadow PV/PVC 只读约束、`Ready` 版本不可删/不可回退约束与 `ValidatingAdmissionPolicy` 防护。
- [ ] **日志规范**：新增控制器与 Webhook 日志遵循 Kubernetes 规范（首字母大写、结尾无句号、明确资源类型、键值对成对平衡）。
- [ ] **全量本地校验**：
  ```bash
  make fmt vet
  make lint
  make test
  make helm-lint
  ```
- [ ] **真实集群验证**：涉及控制器、Webhook 或存储交互的功能，补充 `hack/e2e/run.sh` 用例并通过 `make test-e2e`。
- [ ] **文档同步**：同步更新 `README.md`、`docs/architecture.md`、`docs/crd.md`、`docs/deployment.md`、`docs/development.md`。
