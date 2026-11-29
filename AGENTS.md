# modelhub — 开发与 Agent 指南

`modelhub` 是面向 Harbor（OCI v1.1 Artifact / CNCF ModelPack）的中立模型注册表与 CAS 模型缓存分发 Kubernetes 算子（API Group：`modelhub.scclabs.dev/v1alpha1`，提供 `ModelRepository`、`ModelArtifact`、`ModelExport` 与 `ModelCache`）。

## 项目结构

```
cmd/                           Manager、modelhub-exporter 与 modelhub-puller 入口
api/v1alpha1/                  CRD Schema（ModelRepository/ModelArtifact/ModelExport/ModelCache）与 zz_generated.*
internal/controller/           控制器调谐逻辑（Harbor 集成、导出任务、CAS 共享存储预热与清理）
internal/harbor/               Harbor v2 API 客户端与项目/Robot 凭据管理
internal/webhook/              准入校验 Webhook
pkg/                           ModelPack 规范解析、CAS 路径与公共辅助函数
config/                        Kustomize CRD、RBAC 与示例清单
charts/modelhub/               Helm Chart（支持 --system-namespace 默认随 .Release.Namespace）
Dockerfile*                    Makefile/CI 构建三组件（modelhub、modelhub-exporter、modelhub-puller）
```

## 核心开发规则

- **严禁直接修改自动生成文件**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`**/zz_generated.*.go`。修改 `*_types.go` 或标记后运行 `make manifests generate` 并同步更新 Chart 清单。
- **Harbor Robot 查询与命名契约**：查询项目级 Robot 时必须传入 `Level=project,ProjectID=<id>`，并以 `<prefix>+<shortName>`（`+` 分隔符）校验匹配现有机器人账号，防止重复创建冲突。
- **遵循 Kubernetes 日志规范**：日志首字母大写、结尾不加句号、明确指明资源类型、键值对成对平衡。

## 常用校验命令

```bash
make test          # 运行单元测试与 envtest 集成测试
make lint          # 运行 golangci-lint
make helm-lint     # 校验 Helm Chart
make helm-template # 渲染默认模板
```

## 发布工作流

推送 `v<major>.<minor>.<patch>` 标签将触发 `.github/workflows/release.yml`，构建多架构镜像（`modelhub`、`modelhub-exporter`、`modelhub-puller`）及 OCI Helm Chart `oci://ghcr.io/scclabs/charts/modelhub:<version>`。
