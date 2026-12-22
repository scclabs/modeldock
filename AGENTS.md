# modeldock — 开发与 Agent 指南

`modeldock` 是基于全闪共享文件系统的 Kubernetes 模型中心（`modeldock.scclabs.dev/v1alpha1`：`ClusterModelPool` / `ClusterModel`）。完整架构、配置与运维说明见 [README.md](./README.md) 及 [docs/](./docs/)。

## 硬性规则

- **严禁直接修改自动生成文件**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`config/webhook/manifests.yaml`、`**/zz_generated.*.go`、`charts/modeldock/templates/crds/*`。修改 `*_types.go` 或 kubebuilder 标记后运行 `make manifests generate`（自动同步 Chart）。
- **`api/` 是独立 module**：根 `go.mod` 通过 `replace => ./api` 引用；`api/` 只依赖 `k8s.io/api` 与 `k8s.io/apimachinery`，禁止引入 `controller-runtime` 等重依赖。
- **只读与不可变契约**：Shadow PV/PVC 永远只读；已 `Ready` 的版本目录与 `digest` 不可变，Webhook 禁止删除 `Ready` 版本或回退为 `Preparing`。
- **`modeldock-publish` 严格预检**：发布目录原样暴露给租户，训练状态文件、pickle 权重（除非显式允许）与软链逃逸一律报错拒绝，不得静默跳过。
- **Kubernetes 日志规范**：日志首字母大写、结尾不加句号、明确资源类型、键值对成对平衡。

## 校验命令

```bash
go test ./...      # 单元测试（含 envtest 时用 make test）
make lint          # golangci-lint
make helm-lint     # 校验并渲染 Helm Chart
make test-e2e      # 真实集群 e2e（见 README.md）
```
