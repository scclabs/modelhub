# CRD 参考

API Group 为 `modelhub.scclabs.dev/v1alpha1`，提供两个集群级 CRD：`ClusterModelPool`（简称 `cmpool`）与 `ClusterModel`（简称 `cmodel`）。最低要求 Kubernetes 1.30（依赖 Webhook `matchConditions`、`ValidatingAdmissionPolicy` 与 CRD CEL 规则）。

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
| `mountOptions` | ≤32 项；默认追加 `ro` 并去掉 `rw`（未开启 `disableROMountOption` 时准入拒绝显式 `rw`）；已存在挂载不回溯 |
| `disableROMountOption` | 驱动不接受 `ro` 时关闭追加 |
| `source` | 必填且不可变，`csi` 与 `nfs` 二选一 |

- `source.csi`：`driver`（必填）、`volumeHandleTemplate`（默认 `modelhub-{pool}-{namespace}`，必须含 `{namespace}` 以保证每个 Namespace 句柄唯一）、`fsType`、`volumeAttributes`、`nodePublishSecretRef`、`nodeStageSecretRef`（若设置则 `name` 与 `namespace` 均必填，应指向算子 Namespace 中的只读凭据，kubelet 读取，租户无需访问）。
- `source.nfs`：`server` 与 `path`（必须为以 `/` 开头的规范绝对路径，不可含 `..`，指向 `published/`）。

### 投影出的资源

| 资源 | 名称 | 说明 |
|---|---|---|
| `PersistentVolume` | `pv-modelhub-<pool>-<namespace>` | 超过 253 字符时截断并追加 8 位哈希；`ReadOnlyMany`，`Retain`，`Filesystem`，预绑定到对应 PVC |
| `PersistentVolumeClaim` | `modelhub-pool-<pool>`（每个 Namespace） | `ReadOnlyMany`，`volumeName` 指向 PV；被删除后自动重建 |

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
- 已 `Ready` 的版本不能删除（先改为 `Deprecated`），不能回退为 `Preparing`，`digest` 不能变化，已标记的 `unsafeSerialization: true` 不能清除。
- 模型不能把自己作为基座。

### status

`readyVersions` 统计 `Ready` + `Deprecated` 版本数；`conditions` 为 `PoolResolved`（`PoolNotFound`/`PoolNotPublic`/`PoolDeleting`）、`BaseModelResolved`（`BaseModelNotFound`/`BaseModelNotFullWeight`/`BaseVersionNotFound`/`BaseVersionNotReady`）与 `Ready`（`NoReadyVersion`）。
