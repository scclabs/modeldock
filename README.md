# modeldock

基于全闪共享文件系统的 Kubernetes 公共模型中心。`modeldock` 将共享存储上已发布的模型目录以只读 Shadow PV/PVC 投影到租户 Namespace，工作负载只需一个 Pod 注解即可按模型版本（含基座 + LoRA 组合）或整池挂载权重，无需拉取、解包或在节点上落盘。最低 Kubernetes 1.30。

## 核心能力

- **Shadow PV/PVC 投影与自愈**：按 `namespaceSelector` 为租户 Namespace 投影只读 `modeldock-pool-<pool>` PVC（支持 `Public` 共享池与 `TenantManaged` 按 `{namespace}` 隔离根目录的私有池），自动修复漂移与 `Released` 状态，并通过 `ValidatingAdmissionPolicy` 防护卷与 `ephemeralContainers` 篡改。
- **Pod Webhook 无侵入注入**：读取 `modeldock.scclabs.dev/mounts` 注解，支持 `ClusterModel`、租户私有 `Model`（含基座 + LoRA 组合）与整池/通配池挂载，支持 `accessPolicy` 准入与许可门禁、`injectServingEnv` 推理契约环境变量注入与 `ModelWarmup` 软亲和调度。
- **声明式同步与发布流水线**：提供 `ModelSyncJob` CRD 与 `modeldock-publish` CLI，支持 HuggingFace / ModelScope / S3 / OCI 断点续传下载、严格安全预检、摘要校验（`verify`）、去重与回收（`gc`）、租户模型晋升（`promote`）、GitOps 导出（`export`）与缓存预热（`warmup`）。
- **可观测性与运维插件**：内置业务 Prometheus 指标、`ServiceMonitor`、`PrometheusRule` 与 `kubectl-modeldock` 插件（`list`/`describe`/`usage`/`mount-snippet`/`doctor`）。

## CRD 概览

| 资源 | Group / Version | 简称 | 作用域 | 说明 |
|---|---|---|---|---|
| `ClusterModelPool` | `modeldock.scclabs.dev/v1alpha1` | `cmpool` | Cluster | 声明共享存储源（NFS/CSI，支持 `Public` / `TenantManaged`）与 `namespaceSelector`，管理 Shadow PV/PVC 投影 |
| `ClusterModel` | `modeldock.scclabs.dev/v1alpha1` | `cmodel` | Cluster | 声明公共模型版本、基座引用、`accessPolicy`、`servingProfile`、活跃引用追踪与 `Ready`/`Deprecated` 状态 |
| `Model` | `modeldock.scclabs.dev/v1alpha1` | `model` | Namespaced | 声明租户命名空间级私有模型（绑定 `TenantManaged` 池，严格按命名空间隔离） |
| `ModelSyncJob` | `modeldock.scclabs.dev/v1alpha1` | `msync` | Namespaced | 在管理员命名空间声明式编排多源下载、预检、去重与发布流水线 |
| `ModelWarmup` | `modeldock.scclabs.dev/v1alpha1` | `mwarmup` | Cluster | 声明式预热节点 Page Cache / CSI 客户端缓存并打标签，供 Webhook 注入软亲和调度 |

## 快速开始

```bash
helm install modeldock oci://ghcr.io/scclabs/charts/modeldock \
  --namespace modeldock-system --create-namespace
```

验证安装：

```bash
kubectl -n modeldock-system get deploy modeldock
kubectl get cmpool,cmodel
kubectl -n modeldock-system logs deploy/modeldock | tail
```

## 文档索引

| 文档 | 内容 |
|---|---|
| [docs/architecture.md](docs/architecture.md) | 核心组件机制、可见性边界、存储布局与 Pod 挂载注解契约 |
| [docs/crd.md](docs/crd.md) | `ClusterModelPool` 与 `ClusterModel` 规格、投影行为、准入与不可变规则 |
| [docs/deployment.md](docs/deployment.md) | 前置条件、Helm 安装、Chart/管理器参数与 `modeldock-publish` CLI |
| [docs/development.md](docs/development.md) | 运维排障命令、目录结构、本地开发校验、`e2e` 与发布流程 |

## 许可证

Apache License 2.0，详见 [LICENSE](LICENSE)。
