# 运维、开发与测试

## 常用运维命令

```bash
kubectl get cmpool                      # 池、投影数、Ready
kubectl get cmodel                      # 池、类型、默认版本、可挂载数
kubectl describe cmpool public-models   # 条件与 Event
kubectl -n ws-demo get pvc modeldock-pool-public-models
kubectl -n ws-demo get pv $(kubectl -n ws-demo get pvc modeldock-pool-public-models -o jsonpath='{.spec.volumeName}')
kubectl -n ws-demo get pod <pod> -o jsonpath='{.metadata.annotations.modeldock\.scclabs\.dev/resolved}'
```

## 常见状态与处理

| 现象 | 原因 / 处理 |
|---|---|
| 池 `Degraded=True`，`ProjectionFailed` | 查看池 Event 中列出的 Namespace；常见原因：同名 PV/PVC 已存在且非 modeldock 管理、PV 源不一致、PVC 绑定了别的 PV |
| 池 `DeletionBlocked/ModelsReferencePool` | 先删除或迁移引用该池的 `ClusterModel` |
| 池 `DeletionBlocked/ClaimsInUse` | 有 Pod 仍挂载 Shadow PVC，停止工作负载后再删除 |
| Namespace 无 Shadow PVC | 检查 `namespaceSelector` 标签、Namespace 是否在排除列表、是否处于 Terminating |
| Pod 一直 Pending | Shadow PVC 尚未投影或未 Bound；Webhook 不创建资源，检查池状态与 PVC 事件 |
| Pod 创建被拒绝 | 拒绝信息来自 Webhook 或 `ValidatingAdmissionPolicy`，按消息修正注解、池选择或权限 |
| 模型 `Ready=False/NoReadyVersion` | 所有版本仍为 `Preparing`；用 `modeldock-publish publish` 发布 |
| 模型 `BaseModelNotFound` 等 | 修正 `baseModelRef`；已有对象的 `baseModelRef` 不可变，需重建模型 |
| PV 报“exists and is not managed by modeldock” | 同名 PV 由其他组件创建；删除它或改用新池名 |

Webhook 证书问题：默认 cert-controller 需要读取/更新发布 Namespace 中的 `<fullname>-webhook-cert` Secret 和两个 WebhookConfiguration；`readyz` 在证书就绪前失败属于预期。使用 cert-manager 时需先安装 cert-manager 并设置 `webhook.certManager.enabled=true`。

## 本地开发

### 目录结构

```text
cmd/main.go                    Manager（控制器、Webhook、证书轮转）
cmd/modeldock-publish/          download / inspect / publish / set-default / deprecate
api/                           独立 Go module：CRD 类型、注解契约、生成的 DeepCopy
internal/controller/           池投影与模型状态
internal/webhook/v1/           Pod 挂载注入
internal/webhook/v1alpha1/     Pool / Model 校验
internal/{naming,selection,projector,mounts}/  命名、Namespace 选择、PV/PVC 构造、注解解析
internal/modelmeta/            元数据探测与安全预检
internal/publish/              发布、摘要、去重、CR 回写
internal/hub/                  HuggingFace / ModelScope 下载
config/                        controller-gen 生成的 CRD/RBAC/Webhook 与 samples
charts/modeldock/               Helm Chart（hack/sync-chart.sh 从 config/ 同步）
hack/e2e/                      真实集群 e2e 脚本
```

### 常用命令

| 命令 | 作用 |
|---|---|
| `make manifests generate` | 由标记生成 CRD、RBAC、Webhook 清单并同步进 Chart |
| `make fmt vet` / `make lint` / `make lint-config` | 格式化、静态检查与 linter 配置校验 |
| `make test` | 单元测试与 envtest（首次运行需联网下载控制面二进制） |
| `make build` | 构建 `bin/manager` 与 `bin/modeldock-publish` |
| `make run` | 本地运行管理器（`ENABLE_WEBHOOKS=false`） |
| `make helm-lint` | 校验并渲染 Chart |
| `make helm-deploy HELM_ARGS=...` | 安装/升级 Chart |
| `make test-e2e` | 在已安装 modeldock 的当前集群运行 `hack/e2e/run.sh` |

`api/` 是独立 module，根 [`go.mod`](../go.mod) 通过 `replace => ./api` 引用；`api/` 只依赖 `k8s.io/api` 与 `k8s.io/apimachinery`，不要引入 controller-runtime。生成的 `config/crd/bases/*`、`config/rbac/role.yaml`、`config/webhook/manifests.yaml`、`**/zz_generated.*.go` 与 `charts/modeldock/templates/crds/*` 不可手改，CI 会校验它们与源码一致。

## 端到端测试

`hack/e2e/run.sh` 只操作带 `E2E_PREFIX`（默认 `mde2e`）前缀的对象，覆盖：基座 + LoRA 同池挂载、通配池挂载与隔离边界、准入拒绝（含 LoRA 基座版本不匹配）、`ValidatingAdmissionPolicy` 保护与 `Released` 自愈、标签移除、Namespace 删除、模型引用时阻止删池，以及 `modeldock-publish` 拒绝 pickle 权重与软链逃逸并写入 digest / `ServingProfile` / `LoRASpec`。

需要：已安装 modeldock；一个 RWX StorageClass（`E2E_STORAGE_CLASS`，默认 `shared-nfs`）；cluster-admin（含 impersonate 权限）。

| 变量 | 默认值 | 含义 |
|---|---|---|
| `MODELDOCK_NAMESPACE` | `modeldock-system` | 发布命名空间 |
| `MODELDOCK_IMAGE` | 已安装 Deployment 的镜像 | 运行 `modeldock-publish` 的镜像 |
| `E2E_STORAGE_CLASS` | `shared-nfs` | 测试用 csi-driver-nfs StorageClass |
| `E2E_BUSYBOX_IMAGE` | `busybox:1.36` | 测试 Pod 镜像 |
| `E2E_TIMEOUT` | `180` | 每个条件等待秒数 |
| `E2E_KEEP` | `0` | `1` 保留资源便于排查 |

## 发布

发布 GitHub Release（标签 `v<major>.<minor>.<patch>`）触发 [`.github/workflows/release.yml`](../.github/workflows/release.yml)，用 buildx 构建多架构（`linux/amd64,linux/arm64`）单镜像 `ghcr.io/scclabs/modeldock:<version>`（含 `/manager` 与 `/modeldock-publish`），并发布 Chart `oci://ghcr.io/scclabs/charts/modeldock:<version>`（`version` 与 `appVersion` 均为标签版本）。发布前需同步更新 [`charts/modeldock/Chart.yaml`](../charts/modeldock/Chart.yaml) 的版本。
