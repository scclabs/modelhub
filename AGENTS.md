# modelhub — 开发与 Agent 指南

`modelhub` 是基于全闪共享文件系统的 Kubernetes 模型中心（API Group：`modelhub.scclabs.dev/v1alpha1`，提供集群级 `ClusterModelPool` 与 `ClusterModel`）。控制器把共享存储的 `published/` 目录投影为租户 Namespace 中的只读 Shadow PV/PVC，Pod Webhook 依据 `modelhub.scclabs.dev/mounts` 注解注入挂载与环境变量。设计见 `docs/design.md`。

## 项目结构

```
cmd/main.go                    Manager（控制器、Webhook、cert-controller）
cmd/modelhub-publish/          download / inspect / publish / set-default / deprecate 命令行
api/v1alpha1/                  独立 Go module：CRD 类型、注解契约与 zz_generated.*
internal/controller/           Pool 投影（Shadow PV/PVC、Released 自愈、回收）与 ClusterModel 状态
internal/webhook/v1/           Pod 挂载注入与准入拒绝
internal/webhook/v1alpha1/     ClusterModelPool / ClusterModel 校验
internal/{naming,selection,projector,mounts}/  命名、Namespace 选择、PV/PVC 构造、注解解析
internal/modelmeta/            safetensors/config/adapter 解析与安全预检
internal/publish/              staging → published 发布、内容摘要、硬链接去重、CR 回写
internal/hub/                  HuggingFace / ModelScope 下载器
config/                        controller-gen 生成的 CRD/RBAC/Webhook 与 samples
charts/modelhub/               Helm Chart（hack/sync-chart.sh 从 config/ 同步）
hack/e2e/                      真实集群 e2e 脚本
```

## 核心开发规则

- **严禁直接修改自动生成文件**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`config/webhook/manifests.yaml`、`**/zz_generated.*.go`、`charts/modelhub/crds/*`。修改 `*_types.go` 或 kubebuilder 标记后运行 `make manifests generate`，它会同步更新 Chart。
- **`api/` 是独立 module**：根 `go.mod` 通过 `replace => ./api` 引用；api 只依赖 `k8s.io/api` 与 `k8s.io/apimachinery`，不要引入 controller-runtime 等重依赖。
- **只读与不可变契约**：Shadow PV/PVC 永远只读；已 `Ready` 的版本目录与 `digest` 不可变，Webhook 禁止删除 Ready 版本或回退为 `Preparing`。
- **`modelhub-publish` 预检必须是严格模式**：发布目录原样暴露给所有租户，训练状态文件、pickle 权重（除非显式允许）与软链逃逸一律报错而不是跳过。
- **遵循 Kubernetes 日志规范**：日志首字母大写、结尾不加句号、明确指明资源类型、键值对成对平衡。

## 常用校验命令

```bash
make test          # 单元测试与 envtest 集成测试
make lint          # golangci-lint
make helm-lint     # 校验并渲染 Helm Chart
make test-e2e      # 真实集群 e2e（需已安装 modelhub，见 hack/e2e/README.md）
```

## 发布工作流

推送 `v<major>.<minor>.<patch>` 标签触发 `.github/workflows/release.yml`，构建多架构单镜像 `ghcr.io/scclabs/modelhub`（含 `/manager` 与 `/modelhub-publish`）及 OCI Helm Chart `oci://ghcr.io/scclabs/charts/modelhub:<version>`。
