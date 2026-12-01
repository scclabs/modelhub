# modelhub

基于**全闪共享文件系统**的 Kubernetes 模型中心。`modelhub` 把共享存储上已发布的模型目录以**只读 PVC** 的形式按需投影到租户 Namespace，开发机（DevBox）、训练任务（TrainJob）与推理服务（InferSvc）通过一个 Pod 注解即可挂载指定模型版本，**无需拉取、解包或在节点上落盘大体积权重**。

设计与取舍详见 [docs/design.md](docs/design.md)。本项目的投影与挂载机制与姊妹项目 datadock 保持一致。

## 核心能力

| 能力 | 说明 |
|---|---|
| `ClusterModelPool` | 描述一块共享存储（NFS / CSI 卷，如 csi-driver-nfs、JuiceFS）上的 `published/` 根目录，按 `namespaceSelector` 自动在匹配的 Namespace 中创建只读 Shadow PV/PVC `modelhub-pool-<pool>` |
| `ClusterModel` | 模型目录：分类、产物类型（`FullWeight` / `LoRAAdapter` / `DraftModel`）、基座引用 `baseModelRef`、版本状态机（`Preparing → Ready → Deprecated`）、内容摘要 `digest`、`ServingProfile`、`LoRASpec` 与训练血缘 |
| Pod 挂载 Webhook | 读取 `modelhub.scclabs.dev/mounts` 注解，注入单个只读 PVC Volume、按 `subPath` 的只读挂载与 `MODEL_<NAME>_DIR` / `MODELHUB_POOL_<POOL>_DIR` / `MODELHUB_MODELS_DIR` 环境变量；拒绝 `Preparing` 版本、越权 Namespace，以及与基座版本不一致的 LoRA 组合 |
| 防护 | `ValidatingAdmissionPolicy` 禁止租户删除/篡改 Shadow PVC 或抢占 `modelhub-pool-*` 名称；控制器自动修复 `Released` PV 并回收不再匹配的 Namespace |
| `modelhub-publish` | 从 HuggingFace / ModelScope 断点续传下载到 `staging/`，严格预检（拦截 pickle 权重、训练状态文件与软链逃逸），计算内容摘要，可选按 sha256 硬链接去重至 `blobs/`，原子 `rename` 到 `published/`，维护 `current` 软链并回写 `ClusterModel` |

## 存储布局

```
<pool root>/
├── staging/<model>/<version>/      # 下载与预检区，租户不可见
├── blobs/sha256/<hex>              # 可选：权重硬链接去重，租户不可见
└── published/                      # ClusterModelPool 只投影这一层
    └── <model>/
        ├── <version>/              # 不可变；发布后只读
        └── current -> <version>    # 指向 defaultVersion
```

## 快速上手

```bash
# 1. 安装（CRD、Webhook 证书由 chart 与 cert-controller 管理）
helm install modelhub oci://ghcr.io/scclabs/charts/modelhub \
  --namespace modelhub-system --create-namespace

# 2. 声明共享存储池与模型
kubectl apply -f config/samples/pool-csi-nfs.yaml
kubectl apply -f config/samples/model-base.yaml -f config/samples/model-lora.yaml

# 3. 在挂载了池根目录（可写）的 Job 中下载并发布
kubectl apply -f config/samples/job-publish.yaml
```

工作负载只需添加注解：

```yaml
metadata:
  annotations:
    modelhub.scclabs.dev/mounts: |
      [
        {"name": "qwen3-32b-instruct", "version": "v1", "mountPath": "/models/base"},
        {"name": "finance-qwen3-lora", "mountPath": "/models/lora-finance"}
      ]
spec:
  containers:
    - name: vllm
      args: [--model=$(MODEL_QWEN3_32B_INSTRUCT_DIR), --enable-lora,
             --lora-modules=finance=$(MODEL_FINANCE_QWEN3_LORA_DIR)]
```

开发机可用 `{"pool": "*", "mountPath": "/models"}` 浏览所有可见池。更多示例见 [config/samples](config/samples)（`pod-devbox.yaml`、`pod-trainjob.yaml`、`pod-infersvc.yaml`）。

## `modelhub-publish`

```text
modelhub-publish download    --root /pool --model M --version V --repo-id Qwen/Qwen3-32B [--provider ModelScope]
modelhub-publish inspect     --dir DIR [--artifact-type LoRAAdapter]
modelhub-publish publish     --root /pool --model M --version V [--register] [--set-default] [--dedup]
modelhub-publish set-default --root /pool --model M --version V
modelhub-publish deprecate   --model M --version V
```

`--root` 是包含 `staging/`、`published/` 与 `blobs/` 的池根目录；运行该命令的 ServiceAccount 需要绑定 chart 中的 `<release>-admin` ClusterRole。

## 开发

```bash
make test          # 单元测试与 envtest
make lint          # golangci-lint
make helm-lint     # 校验并渲染 Helm Chart
make test-e2e      # 在已安装 modelhub 的真实集群上运行 hack/e2e/run.sh
```

## 镜像与发布

单一镜像 `ghcr.io/scclabs/modelhub` 同时包含 `/manager` 与 `/modelhub-publish`；Helm Chart 发布于 `oci://ghcr.io/scclabs/charts/modelhub`。推送 `v<major>.<minor>.<patch>` 标签触发发布。

## License

Apache License 2.0
