# modelhub

基于全闪共享文件系统的 Kubernetes 公共模型中心。`modelhub` 把共享存储上已发布的模型目录以只读 Shadow PVC 投影到租户 Namespace，工作负载只需一个 Pod 注解即可按模型版本或整池挂载权重，无需拉取、解包或在节点上落盘。

API Group：`modelhub.scclabs.dev/v1alpha1`，两个集群级 CRD：`ClusterModelPool`（简称 `cmpool`）与 `ClusterModel`（简称 `cmodel`）。最低 Kubernetes 1.30（依赖 Webhook `matchConditions`、`ValidatingAdmissionPolicy` 与 CRD CEL 规则）。

## 目录

- [整体机制](#整体机制)
- [存储布局](#存储布局)
- [安装](#安装)
- [ClusterModelPool](#clustermodelpool)
- [ClusterModel](#clustermodel)
- [Pod 挂载注解](#pod-挂载注解)
- [modelhub-publish](#modelhub-publish)
- [运维与排障](#运维与排障)
- [开发](#开发)
- [发布](#发布)

## 整体机制

| 组件 | 作用 |
|---|---|
| `ClusterModelPoolReconciler` | 为每个匹配 `namespaceSelector` 的 Namespace 创建一套只读 Shadow PV/PVC（`pv-modelhub-<pool>-<ns>` / `modelhub-pool-<pool>`），修复漂移、回收不再匹配的 Namespace，并用 finalizer 保护删除 |
| `ClusterModelReconciler` | 解析模型的 `poolRef` 与 `baseModelRef`，统计可挂载版本，写入 `Ready` / `PoolResolved` / `BaseModelResolved` 条件 |
| Pod Mutating Webhook | 读取 `modelhub.scclabs.dev/mounts` 注解，注入只读 PVC Volume、按 `subPath` 的只读挂载与环境变量；不创建任何对象，Shadow PVC 尚未投影时 Pod 保持 Pending |
| 准入 Webhook | 校验 `ClusterModelPool` / `ClusterModel` 的字段组合、池引用、基座引用与版本不可变规则 |
| `ValidatingAdmissionPolicy` | 拒绝租户修改/删除受管 PV/PVC，或抢占 `modelhub-pool-*` 名称 |
| `modelhub-publish` | 从 HuggingFace / ModelScope 断点续传下载到 `staging/`，严格预检、计算摘要、可选硬链接去重，原子 `rename` 到 `published/`，维护 `current` 软链并回写 `ClusterModel` |

**可见性边界**：Shadow PV 的根目录就是可见性边界。拿到某个 Shadow PVC 的租户能看到该 PV 指向的整个目录树，`subPath` 只用于组织目录，不是访问控制手段。因此池的 `source` 必须只指向 `published/`；需要隔离的模型放到独立 Pool 并用 `namespaceSelector` 区分。

**只读防线以后端为准**：后端导出本身应设为只读，K8s 侧的 `ReadOnlyMany`、`ro` 挂载选项、`Retain` 回收策略与准入策略只是纵深防御。租户 Namespace 应启用 PSA `baseline` 或 `restricted`。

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

## 安装

**前置条件**

- Kubernetes ≥ 1.30；
- 一块全闪共享文件系统（NFS 导出或 CSI 驱动，如 `nfs.csi.k8s.io`、`csi.juicefs.com`），导出应只读；
- 工作负载 Namespace 启用 PSA `baseline`/`restricted`。

```bash
helm install modelhub oci://ghcr.io/scclabs/charts/modelhub \
  --version 0.2.0 --namespace modelhub-system --create-namespace
```

Chart 安装两个 CRD、管理器 Deployment（默认 2 副本 + `--leader-elect`）、Service、Mutating/Validating Webhook 配置、Webhook 证书、`ValidatingAdmissionPolicy`、RBAC（manager / model-viewer / admin）与可选 PDB。默认由内置 cert-controller 生成、轮转自签证书并注入 `caBundle`；设置 `webhook.certManager.enabled=true` 改用 cert-manager。

验证：

```bash
kubectl -n modelhub-system get deploy modelhub
kubectl get cmpool,cmodel
kubectl -n modelhub-system logs deploy/modelhub | tail
```

### 部署参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `replicaCount` | `2` | 管理器副本数；所有副本都服务 Webhook，各自持有证书 |
| `image.repository` / `image.tag` / `image.pullPolicy` | `ghcr.io/scclabs/modelhub` / Chart `appVersion` / `IfNotPresent` | 同一镜像包含 `/manager` 与 `/modelhub-publish` |
| `crds.install` | `true` | 是否随 Chart 安装 CRD |
| `crds.keep` | `true` | 给 CRD 加 `helm.sh/resource-policy: keep`，卸载不会删除池与模型 |
| `webhook.port` / `webhook.timeoutSeconds` | `9443` / `5` | Webhook 端口与超时 |
| `webhook.certManager.enabled` | `false` | `true` 时由 cert-manager 签发证书，控制器关闭证书轮转 |
| `systemExcludedNamespaces` | `kube-system`、`kube-public`、`kube-node-lease` | 永不投影、永不变异的 Namespace；发布所在 Namespace 总会被追加 |
| `admissionPolicy.enabled` | `true` | 部署保护受管 PV/PVC 的 `ValidatingAdmissionPolicy` |
| `admissionPolicy.exemptGroups` | `[system:masters]` | 仍可修改/删除受管卷的组（控制器与 kube-system ServiceAccount 始终放行） |
| `rbac.modelViewer.bindAuthenticated` | `false` | 把只读 ClusterRole 绑定到 `system:authenticated` |
| `rbac.modelViewer.aggregateToWorkspaceMember` | `true` | 给只读 ClusterRole 打 `workspace.scclabs.dev/aggregate-to-member=view` 以便聚合 |
| `metrics.enabled` / `metrics.port` | `false` / `8443` | 控制器指标（HTTPS + authn/authz） |
| `logLevel` | `info` | `--zap-log-level` |
| `pdb.enabled` / `pdb.minAvailable` | `true` / `1` | 仅在 `replicaCount > 1` 时渲染 |
| `resources` | requests `100m`/`128Mi`，limits `500m`/`256Mi` | 管理器资源 |
| `priorityClassName`、`podAnnotations`、`podLabels`、`nodeSelector`、`tolerations`、`affinity`、`imagePullSecrets`、`serviceAccount.*`、`nameOverride`、`fullnameOverride` | 空 | 常规部署参数；未设置 `affinity` 时默认按主机反亲和 |

### 管理器参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--leader-elect` | `false`（Chart 开启） | Lease 名 `modelhub.scclabs.dev` |
| `--health-probe-bind-address` | `:8081` | `/healthz`、`/readyz`（证书未就绪时 readyz 失败） |
| `--metrics-bind-address` / `--metrics-secure` / `--enable-http2` | `0` / `true` / `false` | 指标与 HTTP/2 |
| `--webhook-port` / `--webhook-cert-path` | `9443` / `/tmp/k8s-webhook-server/serving-certs` | Webhook 监听 |
| `--excluded-namespaces` | `kube-system,kube-public,kube-node-lease` | 逗号分隔的排除列表 |
| `--cert-rotation` | `true` | 关闭时需由 cert-manager 提供证书；开启时要求 `POD_NAMESPACE` |
| `--cert-secret` / `--cert-service-name` | `modelhub-webhook-cert` / `modelhub-webhook` | Chart 会传入实际名称 |
| `--mutating-webhook-configuration` / `--validating-webhook-configuration` | `modelhub-mutating` / `modelhub-validating` | 需要注入 `caBundle` 的配置名 |
| `--zap-log-level` | `info` | 日志级别 |

环境变量 `ENABLE_WEBHOOKS=false` 可关闭全部 Webhook（`make run` 使用），此时只能直接挂载 Shadow PVC。

## ClusterModelPool

```yaml
apiVersion: modelhub.scclabs.dev/v1alpha1
kind: ClusterModelPool
metadata:
  name: public-models            # DNS label，≤49 字符
spec:
  displayName: 平台全闪公共模型池
  capacity: 200Ti                # 写入 Shadow PV/PVC 的名义容量，不分配存储
  namespaceSelector:             # 必填；{} 选择除排除列表外的所有 Namespace
    matchLabels:
      workspace.scclabs.dev/enabled: "true"
  storageClassName: modelhub-static   # 仅用于隔离动态 Provisioner，无需真实存在
  mountOptions: [nfsvers=4.1, nconnect=8, rsize=1048576]
  source:
    nfs: {server: 10.0.0.10, path: /allflash/modelhub/public/published}
    # 或 csi:
    #   driver: nfs.csi.k8s.io
    #   volumeHandleTemplate: "modelhub-{pool}-{namespace}"
    #   volumeAttributes: {server: 10.0.0.10, share: /allflash/modelhub/public/published}
    #   nodePublishSecretRef: {name: juicefs-public-readonly, namespace: modelhub-system}
```

### spec

| 字段 | 说明 |
|---|---|
| `purpose` | 当前只支持 `Public`（默认），`TenantManaged` 预留；不可变 |
| `displayName` | ≤256 字符，展示用 |
| `namespaceSelector` | 必填的 `LabelSelector`；`{}` 表示所有未被排除的 Namespace；终止中的 Namespace 永不选择 |
| `capacity` | 必填，写入 PV/PVC 的容量；不可变 |
| `storageClassName` | 默认 `modelhub-static`；不可变；无需真实 StorageClass |
| `mountOptions` | ≤32 项；默认追加 `ro` 并去掉 `rw`；已存在挂载不回溯 |
| `disableROMountOption` | 驱动不接受 `ro` 时关闭追加 |
| `source` | 必填且不可变，`csi` 与 `nfs` 二选一 |

`source.csi`：`driver`（必填）、`volumeHandleTemplate`（默认 `modelhub-{pool}-{namespace}`，必须含 `{namespace}` 以保证每个 Namespace 句柄唯一）、`fsType`、`volumeAttributes`、`nodePublishSecretRef`、`nodeStageSecretRef`（应指向算子 Namespace 中的只读凭据，kubelet 读取，租户无需访问）。`source.nfs`：`server` 与 `path`（必须以 `/` 开头，指向 `published/`）。

### 投影出的资源

| 资源 | 名称 | 说明 |
|---|---|---|
| PV | `pv-modelhub-<pool>-<namespace>` | 超过 253 字符时截断并追加 8 位哈希；`ReadOnlyMany`，`Retain`，`Filesystem`，预绑定到对应 PVC |
| PVC | `modelhub-pool-<pool>`（每个 Namespace） | `ReadOnlyMany`，`volumeName` 指向 PV；被删除后自动重建 |

两者都打 `modelhub.scclabs.dev/managed=true`、`modelhub.scclabs.dev/pool`、`modelhub.scclabs.dev/namespace` 标签，并以 OwnerReference 指向池。控制器还会：

- 修复标签、`mountOptions`、`Retain` 与 `claimRef` 漂移；
- 对已 `Released` 的 PV 清除过期 `claimRef.uid`/`resourceVersion`，让重建的 PVC 能重新绑定；
- 拒绝接管非 modelhub 管理或源已变化的 PV（报错要求手工删除重建）；
- 删除不再匹配 `namespaceSelector` 的 Namespace 中的 PVC/PV；
- 通过 finalizer `modelhub.scclabs.dev/pool-protection` 阻止删除：仍有 `ClusterModel` 引用（`DeletionBlocked/ModelsReferencePool`）或仍有 Shadow PVC（`DeletionBlocked/ClaimsInUse`，等待使用中的 Pod 释放）时不清除。

### status

| 字段 | 说明 |
|---|---|
| `projectedNamespaces` | 已 Bound 的 Namespace 数 |
| `failedNamespaces` | 最多 20 个投影失败的 Namespace，原因见 Event |
| `conditions` | `Ready`（`Projected` / `InvalidSpec` / `ProjectionFailed`）、`Degraded`、`DeletionBlocked` |

## ClusterModel

```yaml
apiVersion: modelhub.scclabs.dev/v1alpha1
kind: ClusterModel
metadata:
  name: qwen3-32b-instruct      # DNS label，≤63；同时是 published/ 下的目录名
spec:
  displayName: Qwen3-32B-Instruct (BF16)
  category: LLM                 # LLM | VLM | Embedding | Reranker | Audio | Custom
  tags: [qwen, chat]
  poolRef: public-models        # 不可变
  artifactType: FullWeight      # FullWeight | LoRAAdapter | DraftModel，不可变
  defaultVersion: v1
  versions:
    - version: v1
      state: Ready              # Preparing（默认）| Ready | Deprecated
      digest: sha256:...
      servingProfile: {...}
      lineage: {...}
```

LoRA / Draft 模型必须设置 `baseModelRef: {name, version}`（指向 `FullWeight` 模型的具体版本，不可变），`FullWeight` 必须不设置。

### spec.versions[]（`ModelVersion`）

| 字段 | 说明 |
|---|---|
| `version` | 必填，`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`，`current` 保留 |
| `state` | `Preparing`（默认，不可挂载）/ `Ready` / `Deprecated`（可挂载，Webhook 给出告警） |
| `digest` | `sha256:<64 hex>`，发布后不可变 |
| `size`、`fileCount`、`shardCount` | 展示用；由 `modelhub-publish` 写入 |
| `unsafeSerialization` | 目录含 pickle 权重（`.bin`/`.pt`/`.pth`/`.ckpt`/`.pkl`）时为 true，挂载时告警 |
| `servingProfile` | 推理契约：`architecture`、`parameterSize`、`precision`、`serializationFormat`、`requiresTrustRemoteCode`、`minVRAMGiB`、`maxPositionEmbeddings`、`hasChatTemplate`、`recommendedEngine`、`recommendedTensorParallel`、`recommendedExtraArgs` |
| `loraSpec` | `rank`、`alpha`、`targetModules`（来自 `adapter_config.json`） |
| `lineage` | `sourceType`（`TrainTask`/`DevBox`/`HuggingFace`/`ModelScope`/`Quantization`/`Manual`）、`trainTaskRef`、`parentModelRef`、`externalRevision`、`evaluations`（≤64） |

### 准入与不可变规则

- `poolRef` 必须指向存在、`Public`、未在删除中的池；`baseModelRef` 必须指向存在且为 `FullWeight` 的模型版本（基座版本未就绪仅告警）。
- `artifactType`、`poolRef`、`baseModelRef`（含“有/无”）不可变；`spec.defaultVersion` 必须引用非 `Preparing` 版本。
- 已 `Ready` 的版本不能删除（先改为 `Deprecated`），不能回退为 `Preparing`，`digest` 不能变化。
- 模型不能把自己作为基座。

### status

`readyVersions` 统计 `Ready` + `Deprecated` 版本数；`conditions` 为 `PoolResolved`（`PoolNotFound`/`PoolNotPublic`/`PoolDeleting`）、`BaseModelResolved`（`BaseModelNotFound`/`BaseModelNotFullWeight`/`BaseVersionNotFound`/`BaseVersionNotReady`）与 `Ready`（`NoReadyVersion`）。

## Pod 挂载注解

```yaml
metadata:
  annotations:
    modelhub.scclabs.dev/mounts: |
      [
        {"name": "qwen3-32b-instruct", "version": "v1", "mountPath": "/models/base"},
        {"name": "finance-qwen3-lora", "mountPath": "/models/lora-finance"}
      ]
```

`mounts` 是 `MountRequest` 的 JSON 数组（最多 64 项，未知字段直接拒绝），每项：

| 字段 | 说明 |
|---|---|
| `kind` | 只能用 `ClusterModel`（默认）；`Model` 预留 |
| `name` | `ClusterModel` 名；与 `pool` 二选一 |
| `version` | 省略时用 `spec.defaultVersion`；不能是 `current`；不能与 `pool` 同时出现 |
| `pool` | 挂载整个池根目录；`*` 表示当前 Namespace 可见的全部公共池 |
| `mountPath` | 必填绝对路径，必须 `path.Clean` 后不变，不含 `\`、`:`、NUL，且不能是 `/`、`/bin`、`/etc` 等系统路径 |
| `containerNames` | 限定注入容器；为空注入全部普通容器，initContainer 只有显式列出才注入 |

注入结果：

- 每个池一个只读 PVC Volume `modelhub-pool-<pool>`，Pod 中已有同名但指向其他 PVC 的 Volume 时拒绝；
- 每个模型一个只读 `volumeMount`，`subPath` 为 `<model>/<version>`；池挂载时 `subPath` 为空；
- 环境变量值为挂载路径：模型 `MODEL_<NAME>_DIR`、池 `MODELHUB_POOL_<POOL>_DIR`；`"pool": "*"` 额外设置 `MODELHUB_MODELS_DIR=<mountPath>`，并为每个可见池挂载到 `<mountPath>/<pool>`；
- 注解 `modelhub.scclabs.dev/injected: "true"` 与 `modelhub.scclabs.dev/resolved`（已解析挂载的 JSON，含池、版本、`artifactType`、`digest`、`subPath`）。

会拒绝的情况：模型不存在、无 `defaultVersion`、版本不存在、版本为 `Preparing`、池不存在/非 `Public`/删除中/未被 `namespaceSelector` 选中、Namespace 被排除、挂载路径重叠（含与容器已有挂载重叠）、同一模型或环境变量重复、`containerNames` 找不到容器、LoRA 与所挂载基座版本不一致。基座未挂载、`Deprecated` 版本、pickle 权重只给告警。

Webhook 只在 Pod 带 `mounts` 注解时触发（`matchConditions`），排除 Namespace 不经过 Webhook，`failurePolicy: Fail`，`sideEffects: None`，默认超时 5 秒。

## modelhub-publish

```text
modelhub-publish download    (--out DIR | --root DIR --model NAME --version V) --repo-id ORG/REPO
                             [--provider HuggingFace|ModelScope] [--revision REV] [--endpoint URL]
                             [--include GLOBS] [--exclude GLOBS] [--concurrency N]
modelhub-publish inspect     --dir DIR [--artifact-type T] [--allow-unsafe-formats] [--digest=false]
modelhub-publish publish     --root DIR --model NAME --version V [--register] [--set-default]
                             [--dedup] [--allow-unsafe-formats] [--include-training-states]
modelhub-publish set-default --root DIR --model NAME --version V
modelhub-publish deprecate   --model NAME --version V
```

- `--root` 是包含 `staging/`、`published/`、`blobs/` 的池根目录，必须在运行处可写；集群访问使用 `KUBECONFIG` 或 Pod 内 ServiceAccount，需要 chart 中 `<release>-admin` 的权限。`--skip-api` 只操作文件系统。
- `download`：从 HuggingFace（可用 `HF_ENDPOINT` 镜像）或 ModelScope 拉取，按 sha256 / 大小校验，中断后从 `*.part` 续传，已完整文件跳过；Token 取 `--token`、`HF_TOKEN` 或 `MODELSCOPE_API_TOKEN`。
- `inspect`：输出 JSON 报告（大小、文件数、分片数、`servingProfile`、`loraSpec`、可选 `digest`）。
- `publish`：严格预检 → 计算内容摘要 → 可选去重 → 原子 `rename` 到 `published/` → 可选更新 `current` 软链 → 回写 `ClusterModel` 版本（`state: Ready`、`digest`、`size`、`fileCount`、`shardCount`、`servingProfile`、`loraSpec`）。模型必须已存在，除非用 `--register` 添加版本。
- 摘要算法：对版本目录内所有常规文件按路径排序，对 `<sha256>  <size>  <path>` 行取 sha256，得到 `sha256:<hex>`。
- `--dedup`：把每个权重文件硬链接进 `blobs/sha256/<hex>`，相同分片跨版本零拷贝复用；后端不支持硬链接时告警并回退为普通文件。
- `set-default`：更新 `current` 软链并要求目标版本可挂载；`deprecate`：只改 CR 状态。
- 严格预检（发布目录对租户原样可见，因此默认拒绝而不是跳过）：pickle 权重（除非 `--allow-unsafe-formats`）、优化器/调度器/RNG 等训练状态文件（除非 `--include-training-states`）、软链逃逸、越界路径、`model.safetensors.index.json` 分片缺失或大小不符。通过后解析 `config.json`、`tokenizer_config.json`、`adapter_config.json` 与 safetensors 头，生成 `servingProfile`（参数规模、精度、最小显存、上下文长度、ChatTemplate、推荐引擎与 TP）。

示例 Job 见 [config/samples/job-publish.yaml](config/samples/job-publish.yaml)：下载与发布拆成两个容器（镜像为 distroless，无 shell），以只读--可写挂载共享池根目录。

## 运维与排障

### 常用命令

```bash
kubectl get cmpool                      # 池、投影数、Ready
kubectl get cmodel                      # 池、类型、默认版本、可挂载数
kubectl describe cmpool public-models   # 条件与 Event
kubectl -n ws-demo get pvc modelhub-pool-public-models
kubectl -n ws-demo get pv $(kubectl -n ws-demo get pvc modelhub-pool-public-models -o jsonpath='{.spec.volumeName}')
kubectl -n ws-demo get pod <pod> -o jsonpath='{.metadata.annotations.modelhub\.scclabs\.dev/resolved}'
```

### 常见状态与处理

| 现象 | 原因 / 处理 |
|---|---|
| 池 `Degraded=True`，`ProjectionFailed` | 查看池 Event 中列出的 Namespace；常见原因：同名 PV/PVC 已存在且非 modelhub 管理、PV 源不一致、PVC 绑定了别的 PV |
| 池 `DeletionBlocked/ModelsReferencePool` | 先删除或迁移引用该池的 `ClusterModel` |
| 池 `DeletionBlocked/ClaimsInUse` | 有 Pod 仍挂载 Shadow PVC，停止工作负载后再删除 |
| Namespace 无 Shadow PVC | 检查 `namespaceSelector` 标签、Namespace 是否在排除列表、是否处于 Terminating |
| Pod 一直 Pending | Shadow PVC 尚未投影或未 Bound；Webhook 不创建资源，检查池状态与 PVC 事件 |
| Pod 创建被拒绝 | 拒绝信息来自 Webhook 或 `ValidatingAdmissionPolicy`，按消息修正注解、池选择或权限 |
| 模型 `Ready=False/NoReadyVersion` | 所有版本仍为 `Preparing`；用 `modelhub-publish publish` 发布 |
| 模型 `BaseModelNotFound` 等 | 修正 `baseModelRef`；已有对象的 `baseModelRef` 不可变，需重建模型 |
| PV 报“exists and is not managed by modelhub” | 同名 PV 由其他组件创建；删除它或改用新池名 |

Webhook 证书问题：默认 cert-controller 需要读取/更新发布 Namespace 中的 `<fullname>-webhook-cert` Secret 和两个 WebhookConfiguration；`readyz` 在证书就绪前失败属于预期。使用 cert-manager 时需先安装 cert-manager 并设置 `webhook.certManager.enabled=true`。

## 开发

```text
cmd/main.go                    Manager（控制器、Webhook、证书轮转）
cmd/modelhub-publish/          download / inspect / publish / set-default / deprecate
api/                           独立 Go module：CRD 类型、注解契约、生成的 DeepCopy
internal/controller/           池投影与模型状态
internal/webhook/v1/           Pod 挂载注入
internal/webhook/v1alpha1/     Pool / Model 校验
internal/{naming,selection,projector,mounts}/  命名、Namespace 选择、PV/PVC 构造、注解解析
internal/modelmeta/            元数据探测与安全预检
internal/publish/              发布、摘要、去重、CR 回写
internal/hub/                  HuggingFace / ModelScope 下载
config/                        controller-gen 生成的 CRD/RBAC/Webhook 与 samples
charts/modelhub/               Helm Chart（hack/sync-chart.sh 从 config/ 同步）
hack/e2e/                      真实集群 e2e 脚本
```

| 命令 | 作用 |
|---|---|
| `make manifests generate` | 由标记生成 CRD、RBAC、Webhook 清单并同步进 Chart |
| `make fmt vet` / `make lint` / `make lint-config` | 格式化、静态检查与 linter 配置校验 |
| `make test` | 单元测试与 envtest（首次运行需联网下载控制面二进制） |
| `make build` | 构建 `bin/manager` 与 `bin/modelhub-publish` |
| `make run` | 本地运行管理器（`ENABLE_WEBHOOKS=false`） |
| `make helm-lint` | 校验并渲染 Chart |
| `make helm-deploy HELM_ARGS=...` | 安装/升级 Chart |
| `make test-e2e` | 在已安装 modelhub 的当前集群运行 `hack/e2e/run.sh` |

`api/` 是独立 module，根 `go.mod` 通过 `replace => ./api` 引用；`api/` 只依赖 `k8s.io/api` 与 `k8s.io/apimachinery`，不要引入 controller-runtime。生成的 `config/crd/bases/*`、`config/rbac/role.yaml`、`config/webhook/manifests.yaml`、`**/zz_generated.*.go` 与 `charts/modelhub/templates/crds/*` 不可手改，CI 会校验它们与源码一致。

### 端到端测试

`hack/e2e/run.sh` 只操作带 `E2E_PREFIX`（默认 `mhe2e`）前缀的对象，覆盖：基座 + LoRA 同池挂载、通配池挂载与隔离边界、准入拒绝（含 LoRA 基座版本不匹配）、`ValidatingAdmissionPolicy` 保护与 `Released` 自愈、标签移除、Namespace 删除、模型引用时阻止删池，以及 `modelhub-publish` 拒绝 pickle 权重与软链逃逸并写入 digest / `ServingProfile` / `LoRASpec`。

需要：已安装 modelhub；一个 RWX StorageClass（`E2E_STORAGE_CLASS`，默认 `shared-nfs`）；cluster-admin（含 impersonate 权限）。

| 变量 | 默认值 | 含义 |
|---|---|---|
| `MODELHUB_NAMESPACE` | `modelhub-system` | 发布命名空间 |
| `MODELHUB_IMAGE` | 已安装 Deployment 的镜像 | 运行 `modelhub-publish` 的镜像 |
| `E2E_STORAGE_CLASS` | `shared-nfs` | 测试用 csi-driver-nfs StorageClass |
| `E2E_BUSYBOX_IMAGE` | `busybox:1.36` | 测试 Pod 镜像 |
| `E2E_TIMEOUT` | `180` | 每个条件等待秒数 |
| `E2E_KEEP` | `0` | `1` 保留资源便于排查 |

## 发布

推送 `v<major>.<minor>.<patch>` 标签触发 [`.github/workflows/release.yml`](.github/workflows/release.yml)，用 buildx 构建多架构（`linux/amd64,linux/arm64`）单镜像 `ghcr.io/scclabs/modelhub:<version>`（含 `/manager` 与 `/modelhub-publish`），并发布 Chart `oci://ghcr.io/scclabs/charts/modelhub:<version>`（`version` 与 `appVersion` 均为标签版本）。发布前同步 `charts/modelhub/Chart.yaml` 的版本。

## License

Apache License 2.0，详见 [LICENSE](LICENSE)。
