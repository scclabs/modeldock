# 安装、配置与发布工具

## 前置条件

- Kubernetes ≥ 1.30；
- 一块全闪共享文件系统（NFS 导出或 CSI 驱动，如 `nfs.csi.k8s.io`、`csi.juicefs.com`），导出应只读；
- 工作负载 Namespace 启用 PSA `baseline`/`restricted`。

## Helm 安装

```bash
helm install modeldock oci://ghcr.io/scclabs/charts/modeldock \
  --namespace modeldock-system --create-namespace
```

Chart 安装五个 CRD、管理器 Deployment（默认 2 副本 + `--leader-elect`）、Service、Mutating/Validating Webhook 配置、Webhook 证书、`ValidatingAdmissionPolicy`、算子与平台管理员 RBAC（manager / admin）以及可选 PDB。默认由内置 cert-controller 生成、轮转自签证书并注入 `caBundle`；设置 `webhook.certManager.enabled=true` 改用 cert-manager。

> 租户与模型目录（`ClusterModelPool` / `ClusterModel` / `Model`）的只读或使用 RBAC 不内置在 `modeldock` Chart 中，请按需在外部 RBAC 体系中配置（例如通过 `workspace` Chart 的 `rbac.extraAggregatedRoles` 或独立的 `ClusterRole` / `RoleBinding`）。

验证安装：

```bash
kubectl -n modeldock-system get deploy modeldock
kubectl get cmpool,cmodel
kubectl -n modeldock-system logs deploy/modeldock | tail
```

## 部署参数（`charts/modeldock/values.yaml`）

| 参数 | 默认值 | 说明 |
|---|---|---|
| `replicaCount` | `2` | 管理器副本数；所有副本都服务 Webhook，各自持有证书 |
| `image.repository` / `image.tag` / `image.pullPolicy` | `ghcr.io/scclabs/modeldock` / Chart `appVersion` / `IfNotPresent` | 同一镜像包含 `/manager` 与 `/modeldock-publish` |
| `crds.install` | `true` | 是否随 Chart 安装 CRD |
| `crds.keep` | `true` | 给 CRD 加 `helm.sh/resource-policy: keep`，卸载不会删除池与模型 |
| `webhook.port` / `webhook.timeoutSeconds` | `9443` / `5` | Webhook 端口与超时 |
| `webhook.certManager.enabled` | `false` | `true` 时由 cert-manager 签发证书，控制器关闭证书轮转 |
| `systemExcludedNamespaces` | `kube-system`、`kube-public`、`kube-node-lease` | 永不投影、永不变异的 Namespace；发布所在 Namespace 总会被追加 |
| `admissionPolicy.enabled` | `true` | 部署保护受管 PV/PVC 的 `ValidatingAdmissionPolicy` |
| `admissionPolicy.exemptGroups` | `[system:masters]` | 仍可修改/删除受管卷的组（控制器与 kube-system ServiceAccount 始终放行） |
| `syncNamespace` | `""`（默认 release Namespace） | 允许运行 `ModelSyncJob` 的管理员命名空间 |
| `metrics.enabled` / `metrics.port` | `false` / `8443` | 控制器指标（HTTPS + authn/authz，开启时自动创建 `metrics-reader` ClusterRole 与 Service） |
| `metrics.serviceMonitor.enabled` / `metrics.prometheusRule.enabled` | `false` / `false` | 渲染 Prometheus Operator `ServiceMonitor` 与内置 `PrometheusRule` 告警 |
| `logLevel` | `info` | `--zap-log-level` |
| `pdb.enabled` / `pdb.minAvailable` | `true` / `1` | 仅在 `replicaCount > 1` 时渲染 |
| `resources` | requests `100m`/`128Mi`，limits `500m`/`256Mi` | 管理器资源 |
| `priorityClassName`、`podAnnotations`、`podLabels`、`nodeSelector`、`tolerations`、`affinity`、`imagePullSecrets`、`serviceAccount.*`、`nameOverride`、`fullnameOverride` | 空 | 常规部署参数；未设置 `affinity` 时默认按主机反亲和 |

## 管理器参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--leader-elect` | `false`（Chart 开启） | Lease 名 `modeldock.scclabs.dev` |
| `--health-probe-bind-address` | `:8081` | `/healthz`、`/readyz`（证书未就绪时 readyz 失败） |
| `--metrics-bind-address` / `--metrics-secure` / `--enable-http2` | `0` / `true` / `false` | 指标与 HTTP/2 |
| `--webhook-port` / `--webhook-cert-path` | `9443` / `/tmp/k8s-webhook-server/serving-certs` | Webhook 监听 |
| `--excluded-namespaces` | `kube-system,kube-public,kube-node-lease` | 逗号分隔的排除列表 |
| `--cert-rotation` | `true` | 关闭时需由 cert-manager 提供证书；开启时要求 `POD_NAMESPACE` |
| `--cert-secret` / `--cert-service-name` | `modeldock-webhook-cert` / `modeldock-webhook` | Chart 会传入实际名称 |
| `--mutating-webhook-configuration` / `--validating-webhook-configuration` | `modeldock-mutating` / `modeldock-validating` | 需要注入 `caBundle` 的配置名 |
| `--kube-api-qps` / `--kube-api-burst` | `100` / `200` | Kubernetes API 客户端速率限制 |
| `--pool-concurrency` / `--model-concurrency` | `2` / `4` | `ClusterModelPool` 与 `ClusterModel`/`Model` 控制器最大并发 reconcile 数 |
| `--publish-image` | `MODELDOCK_PUBLISH_IMAGE` | `ModelSyncJob` 与 `ModelWarmup` 默认使用的发布镜像 |
| `--sync-namespace` | `POD_NAMESPACE` | 允许运行 `ModelSyncJob` 的命名空间 |
| `--max-concurrent-syncs-per-pool` | `2` | 单个池同时运行的 `ModelSyncJob` 最大并发数 |
| `--zap-log-level` | `info` | 日志级别 |

环境变量 `ENABLE_WEBHOOKS=false` 可关闭全部 Webhook（`make run` 使用），此时只能直接挂载 Shadow PVC。

## `modeldock-publish` CLI

```text
modeldock-publish download    (--out DIR | --root DIR --model NAME --version V)
                             [--provider HuggingFace|ModelScope|S3|OCI] [--repo-id ORG/REPO]
                             [--bucket BUCKET --prefix PREFIX --region REGION]
                             [--revision REV] [--endpoint URL] [--include GLOBS] [--exclude GLOBS] [--concurrency N]
modeldock-publish inspect     --dir DIR [--artifact-type T] [--allow-unsafe-formats] [--digest=false]
modeldock-publish publish     --root DIR --model NAME --version V [--register] [--set-default]
                             [--dedup] [--allow-unsafe-formats] [--include-training-states]
modeldock-publish set-default --root DIR --model NAME --version V
modeldock-publish deprecate   --model NAME --version V
modeldock-publish gc          --root DIR [--dry-run=true] [--staging-ttl 24h] [--blob-grace 1h] [--prune-unregistered] [--namespace NS]
modeldock-publish verify      --root DIR [--model NAME] [--version V] [--pool POOL] [--concurrency N]
modeldock-publish promote     --from-root DIR --to-root DIR --namespace NS --model NAME --version V --to-pool POOL
                             [--to-model NAME] [--to-version V] [--set-default] [--dedup]
modeldock-publish export      --out DIR [--pool POOL] [--model NAME]
modeldock-publish warmup      --dir DIR [--concurrency N]
```

## `kubectl-modeldock` 运维插件

```text
kubectl modeldock list          [--pool POOL] [--category CAT] [--ready-only] [-n NS]
kubectl modeldock describe      <model>[:version] [-n NS]
kubectl modeldock usage         <model>[:version] [-n NS]
kubectl modeldock mount-snippet <model>[:version] [--mount-path /models/base] [--lora NAME[:V]] [--inject-serving-env]
kubectl modeldock doctor        [pool]
```

- `--root` 是包含 `staging/`、`published/`、`blobs/` 的池根目录，必须在运行处可写；集群访问使用 `KUBECONFIG` 或 Pod 内 ServiceAccount，需要 chart 中 `<release>-admin` 的权限。`--skip-api` 只操作文件系统。
- `download`：从 HuggingFace（可用 `HF_ENDPOINT` 镜像）或 ModelScope 拉取，按 sha256 / 大小校验，中断后从 `*.part` 续传，已完整文件跳过；Token 取 `--token`、`HF_TOKEN` 或 `MODELSCOPE_API_TOKEN`。
- `inspect`：输出 JSON 报告（大小、文件数、分片数、`servingProfile`、`loraSpec`、可选 `digest`）。
- `publish`：严格预检 → 计算内容摘要 → 可选去重 → 原子 `rename` 到 `published/` → 可选更新 `current` 软链 → 回写 `ClusterModel` 版本（`state: Ready`、`digest`、`size`、`fileCount`、`shardCount`、`servingProfile`、`loraSpec`）。模型必须已存在，除非用 `--register` 添加版本。
- 摘要算法：对版本目录内所有常规文件按路径排序，对 `<sha256>  <size>  <path>` 行取 sha256，得到 `sha256:<hex>`。
- `--dedup`：把每个权重文件硬链接进 `blobs/sha256/<hex>`，相同分片跨版本零拷贝复用；后端不支持硬链接时告警并回退为普通文件。
- `set-default`：更新 `current` 软链并要求目标版本可挂载；`deprecate`：只改 CR 状态。
- 严格预检（发布目录对租户原样可见，因此默认拒绝而不是跳过）：pickle 权重（除非 `--allow-unsafe-formats`）、优化器/调度器/RNG 等训练状态文件（除非 `--include-training-states`）、软链逃逸、越界路径、`model.safetensors.index.json` 分片缺失或大小不符。通过后解析 `config.json`、`tokenizer_config.json`、`adapter_config.json` 与 safetensors 头，生成 `servingProfile`（参数规模、精度、最小显存、上下文长度、ChatTemplate、推荐引擎与 TP）。

示例 Job 见 [`config/samples/job-publish.yaml`](../config/samples/job-publish.yaml)：下载与发布拆成两个容器（镜像为 distroless，无 shell），以只读--可写挂载共享池根目录。
