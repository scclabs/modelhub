# modelhub

基于全闪共享文件系统的 Kubernetes 公共模型中心。`modelhub` 将共享存储上已发布的模型目录以只读 Shadow PV/PVC 投影到租户 Namespace，工作负载只需一个 Pod 注解即可按模型版本（含基座 + LoRA 组合）或整池挂载权重，无需拉取、解包或在节点上落盘。最低 Kubernetes 1.30。

## 核心能力

- **Shadow PV/PVC 投影与自愈**：按 `namespaceSelector` 为租户 Namespace 投影只读 `modelhub-pool-<pool>` PVC，自动修复标签、`mountOptions`、`Retain` 与 `Released` 状态漂移，并通过 `ValidatingAdmissionPolicy` 防护租户篡改。
- **Pod Webhook 无侵入注入**：读取 `modelhub.scclabs.dev/mounts` 注解，注入只读 `volumeMount` 与环境变量（`MODEL_<NAME>_DIR`、`MODELHUB_POOL_<POOL>_DIR`），并校验 LoRA 与基座版本一致性。
- **`modelhub-publish` 发布流水线**：支持 HuggingFace / ModelScope 断点续传下载、pickle/训练状态/软链逃逸预检、内容摘要计算、`blobs/sha256/` 硬链接去重与原子发布。

## CRD 概览

| 资源 | Group / Version | 简称 | 作用域 | 说明 |
|---|---|---|---|---|
| `ClusterModelPool` | `modelhub.scclabs.dev/v1alpha1` | `cmpool` | Cluster | 声明共享存储源（NFS/CSI）与 `namespaceSelector`，管理 Shadow PV/PVC 投影 |
| `ClusterModel` | `modelhub.scclabs.dev/v1alpha1` | `cmodel` | Cluster | 声明模型版本、基座引用、`servingProfile` 与 `Ready`/`Deprecated` 状态 |

## 快速开始

```bash
helm install modelhub oci://ghcr.io/scclabs/charts/modelhub \
  --version 0.2.1 --namespace modelhub-system --create-namespace
```

验证安装：

```bash
kubectl -n modelhub-system get deploy modelhub
kubectl get cmpool,cmodel
kubectl -n modelhub-system logs deploy/modelhub | tail
```

## 文档索引

| 文档 | 内容 |
|---|---|
| [docs/architecture.md](docs/architecture.md) | 核心组件机制、可见性边界、存储布局与 Pod 挂载注解契约 |
| [docs/crd.md](docs/crd.md) | `ClusterModelPool` 与 `ClusterModel` 规格、投影行为、准入与不可变规则 |
| [docs/deployment.md](docs/deployment.md) | 前置条件、Helm 安装、Chart/管理器参数与 `modelhub-publish` CLI |
| [docs/development.md](docs/development.md) | 运维排障命令、目录结构、本地开发校验、`e2e` 与发布流程 |

## 许可证

Apache License 2.0，详见 [LICENSE](LICENSE)。
