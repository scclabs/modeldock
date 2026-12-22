# 架构、存储与 Pod 挂载机制

`modeldock` 是基于全闪共享文件系统的 Kubernetes 公共模型中心，将共享存储上已发布的模型目录以只读 Shadow PV/PVC 投影到租户 Namespace，工作负载通过 Pod 注解按模型版本或整池挂载权重，无需拉取、解包或在节点上落盘。

## 整体机制

| 组件 | 作用 |
|---|---|
| `ClusterModelPoolReconciler` | 为每个匹配 `namespaceSelector` 的 Namespace 创建一套只读 Shadow PV/PVC（`pv-modeldock-<pool>-<ns>` / `modeldock-pool-<pool>`），修复漂移、回收不再匹配的 Namespace，并用 finalizer 保护删除 |
| `ClusterModelReconciler` | 解析模型的 `poolRef` 与 `baseModelRef`，统计可挂载版本，写入 `Ready` / `PoolResolved` / `BaseModelResolved` 条件 |
| Pod Mutating Webhook | 读取 `modeldock.scclabs.dev/mounts` 注解，注入只读 PVC Volume、按 `subPath` 的只读挂载与环境变量；不创建任何对象，Shadow PVC 尚未投影时 Pod 保持 Pending |
| 准入 Webhook | 校验 `ClusterModelPool` / `ClusterModel` 的字段组合、池引用、基座引用与版本不可变规则 |
| `ValidatingAdmissionPolicy` | 拒绝租户修改/删除受管 PV/PVC、抢占 `modeldock-pool-*` / `pv-modeldock-*` 名称，以及非只读挂载受管 Shadow PVC 的 Pod |
| `modeldock-publish` | 从 HuggingFace / ModelScope 断点续传下载到 `staging/`，严格预检、计算摘要、可选硬链接去重，原子 `rename` 到 `published/`，维护 `current` 软链并回写 `ClusterModel` |

### 可见性边界与只读防线

- **可见性边界**：Shadow PV 的根目录就是可见性边界。拿到某个 Shadow PVC 的租户能看到该 PV 指向的整个目录树，`subPath` 只用于组织目录，不是访问控制手段。因此池的 `source` 必须只指向 `published/`；需要隔离的模型放到独立 Pool 并用 `namespaceSelector` 区分。
- **只读防线以后端为准**：后端导出本身应设为只读，Kubernetes 侧的 `ReadOnlyMany`、`ro` 挂载选项、`Retain` 回收策略与准入策略只是纵深防御。租户 Namespace 应启用 PSA `baseline` 或 `restricted`。

## 存储布局

```text
<pool root>/
├── staging/<model>/<version>/      # 下载与预检区，租户不可见
├── blobs/sha256/<hex>              # 可选：按文件 sha256 硬链接去重，租户不可见
└── published/                      # 池的 source 只指向这一层
    └── <model>/
        ├── <version>/              # 不可变；发布后只读
        └── current -> <version>    # 指向 spec.defaultVersion
```

`ClusterModel` 的名称同时是模型目录名，版本目录固定为 `published/<metadata.name>/<version>`，挂载时以 `subPath: <name>/<version>` 暴露。

## Pod 挂载注解

```yaml
metadata:
  annotations:
    modeldock.scclabs.dev/mounts: |
      [
        {"name": "qwen3-32b-instruct", "version": "v1", "mountPath": "/models/base"},
        {"name": "finance-qwen3-lora", "mountPath": "/models/lora-finance"}
      ]
```

`mounts` 是 `MountRequest` 的 JSON 数组（最多 64 项，未知字段直接拒绝），每项字段如下：

| 字段 | 说明 |
|---|---|
| `kind` | `ClusterModel`（默认）或 `Model`（仅在当前 Namespace 内查找，不跨命名空间或隐式回退） |
| `name` | `ClusterModel` 或 `Model` 名；与 `pool` 二选一 |
| `version` | 省略时用 `spec.defaultVersion`；不能是 `current`；不能与 `pool` 同时出现 |
| `pool` | 挂载整个公共池根目录；`*` 表示当前 Namespace 可见的全部公共池（不可与 `kind: Model` 组合） |
| `mountPath` | 必填绝对路径，必须 `path.Clean` 后不变，不含 `\`、`:`、NUL，且不能落在 `/`、`/bin`、`/etc`、`/usr`、`/var/run` 等系统路径或其子路径下 |
| `containerNames` | 限定注入容器（不可为空或重复）；为空注入全部普通容器，initContainer 只有显式列出才注入 |
| `injectServingEnv` | 可选布尔值（默认 `false`）；开启后额外注入 `MODEL_<NAME>_VERSION`、`_DIGEST`、`_RECOMMENDED_ENGINE`、`_RECOMMENDED_TP`、`_MAX_MODEL_LEN`、`_TRUST_REMOTE_CODE` |

### 注入结果

- 每个池一个只读 PVC Volume `modeldock-pool-<pool>`，Pod 中已有同名但指向其他 PVC 的 Volume 时拒绝；
- 每个模型一个只读 `volumeMount`，`subPath` 为 `<model>/<version>`；池挂载时 `subPath` 为空；
- 环境变量值为挂载路径：模型 `MODEL_<NAME>_DIR`、池 `MODELDOCK_POOL_<POOL>_DIR`；`"pool": "*"` 额外设置 `MODELDOCK_MODELS_DIR=<mountPath>`，并为每个可见池挂载到 `<mountPath>/<pool>`；
- 注解 `modeldock.scclabs.dev/injected: "true"`、`modeldock.scclabs.dev/resolved`（已解析挂载的 JSON）与标签 `modeldock.scclabs.dev/has-mounts: "true"`（用于增量活跃引用追踪与 `kubectl modeldock usage`）；
- 若挂载的 `ClusterModel` 版本存在已完成的 `ModelWarmup`，自动注入低权重 `preferredDuringSchedulingIgnoredDuringExecution` 软节点亲和（不阻塞调度）。

### 拒绝与告警规则

- **会拒绝的情况**：模型不存在、无 `defaultVersion`、版本不存在、版本为 `Preparing`、池不存在/非 `Public`/删除中/未被 `namespaceSelector` 选中、Namespace 被排除、挂载路径重叠（含与容器已有挂载重叠）、同一模型或环境变量重复、`containerNames` 找不到或重复、LoRA 与所挂载基座版本不一致、创建时预填 `injected`/`resolved` 注解、或直接挂载受管 PVC 但未设 `readOnly: true`。
- **只给告警的情况**：基座未挂载、`Deprecated` 版本、pickle 权重。

Webhook 只在 Pod 带 `mounts` 注解时触发（`matchConditions`），排除 Namespace 不经过 Webhook，`failurePolicy: Fail`，`sideEffects: None`，默认超时 5 秒。

## 相关文档

- [CRD 参考](crd.md)
- [安装、配置与发布工具](deployment.md)
- [运维、开发与测试](development.md)
