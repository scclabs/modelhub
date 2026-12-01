# ModelHub 设计与首期实施方案

> 状态：v0.2 已落地（全闪共享存储架构，对齐 `datadock` 范式，替代 v0.1.0 Harbor OCI 架构）；真实集群 e2e 待在开发集群上验证

## 0. 架构演进要点（相对 v0.1.0 Harbor 方案）

v0.1.0 原型基于「Harbor OCI ModelPack + `modelhub-exporter` 流式推送 + `modelhub-puller` 拉取到 CAS PVC/NVMe」设计。但在 70B ～ 671B（140 GB ～ 1+ TB）超大模型场景下，该架构在数据面与接入面存在结构性瓶颈，因此在具备**全闪共享文件系统**的环境中演进为本方案（v0.2）：

1. **消除 Harbor 大权重写入与 GC 瓶颈**：拉取可通过 Harbor HTTP 307 重定向直连 S3，但推送（`POST → 16 MiB 串行 PATCH → PUT`）必须穿过 Ingress/Nginx 与 Harbor Registry 进程。一个 700 GB 模型约产生 4.4 万次 PATCH 且无断点续传，默认 Bearer Token 仅 5 分钟有效期，极大增加超时调优与 Harbor GC 压力，且易与业务容器镜像相互抢占。
2. **消除「全闪 → Harbor → 全闪」无效双重搬运**：原架构导出端读两遍（开启分块读三遍）上传 Harbor，消费前又通过 `modelhub-puller` 拉回全闪 CAS PVC，一次导出 + 预热白白耗费数十分钟，最终仍占用全闪空间。
3. **取消复杂脆弱的 Worker 本地缓存运维**：`NodeLocalNVMe` / `ImageVolume` 在 TB 级模型下受限于单机 NVMe 容量与 kubelet `DiskPressure` 驱逐，且需要补齐 DaemonSet 预热、Dragonfly P2P、缓存感知调度与节点级 LRU 淘汰；全闪共享文件系统天然支持全集群多节点同时只读直挂。
4. **对齐兄弟项目 `datadock` 的零侵入投影与挂载契约**：用 `ClusterModelPool` + `ClusterModel` + Pod Mutating Webhook 替代原有的「手工建 `ModelCache` → 轮询 Ready → 读取 `mountSpec` → 拼接 `subPath` 与计数标签」，让 `devbox`、`trainjob`、`infersvc` 仅需一行 Pod Annotation 即可无侵入挂载。

### 修订与增强清单

| # | 修订 / 增强 | 原因与参考来源 |
|---|---|---|
| 1 | Pod Webhook 改用 `matchConditions` 按 Annotation 过滤，`failurePolicy: Fail` | 参考 `datadock`：`objectSelector` 只能匹配 label，无法按 Annotation 过滤，且不误伤无关 Pod |
| 2 | 明确「PV 根目录 = 可见性边界」，分离 `staging/`、`published/` 与可选 `blobs/` | 参考 `datadock`：Shadow PVC 位于租户空间，租户可绕过 Webhook 直接挂载 PVC 根目录 |
| 3 | CSI `volumeHandleTemplate` 渲染，并附存储驱动兼容性矩阵 | 参考 `datadock`：部分 CSI 驱动对 `volumeHandle` 有固定语义；FUSE 类驱动会按 Namespace 增加 mount pod |
| 4 | 自愈逻辑补充 `Released` PV 的 `claimRef.uid` 与 `resourceVersion` 清理 | 参考 `datadock`：Shadow PVC 重建后无法重新绑定带旧 UID 的 `Released` PV |
| 5 | 名称长度、字符集约束改由 CEL 在 CRD 层强制 | 参考 `datadock`：Pod Volume 名必须是 DNS label（≤63 字符），Pool 名限 49 字符（`modelhub-pool-` 占 14 字符） |
| 6 | `namespaceSelector` 改为必填，系统排除列表外置到启动参数 | 参考 `datadock`：区分「未填写」与 `{}`，空选择器结合排除列表可安全投影全集群业务 Namespace |
| 7 | Pool 后端与 `ClusterModel` 不可变约束由 CEL 与 Webhook 共同保证 | 参考 `datadock`：PV 数据源不可修改；已发布版本目录与类型、基座引用关系必须保持不可变 |
| 8 | Webhook 不在准入阶段创建任何资源 | 参考 `datadock`：避免副作用、`dryRun` 处理、多副本竞争和准入超时问题 |
| 9 | 引入 `ValidatingAdmissionPolicy` 保护托管的 PV/PVC | 参考 `datadock`：防止租户删除或篡改 Shadow PVC，或抢先创建 `modelhub-pool-*` 同名 PVC |
| 10 | 支持「按模型版本挂载」与「整池挂载（`{"pool": ...}`）」双粒度 | 参考 `datadock`：满足训练/推理强可复现固定版本与 `devbox` 整池浏览的差异化诉求 |
| 11 | 测试拆分为单元测试、`envtest` 与真实集群 `e2e` 三层 | 参考 `datadock`：`envtest` 不运行 `kube-controller-manager`，无法完成 PV 绑定、GC 和 Namespace 删除 |
| 12 | 规划二期租户私有模型、训练归档与 S3 冷热分层，首期预留扩展点 | 参考 `datadock`：保证后续扩充 `Model` / `ModelGrant` / 冷分层时不破坏首期 API |
| 13 | 保留并内聚 `modelmeta` 安全预检与元数据自动探测 | ModelHub 领域增强：拦截符号链接逃逸、默认禁用 Pickle（`.bin`/`.pt`）、剔除优化器状态、校验分片完整性 |
| 14 | 在 `ModelVersion` 上保留 `ServingProfile` 与 `LoRASpec` 运行时契约 | ModelHub 领域增强：供 `infersvc` 自动推导推理引擎、TP 并行度、最小显存、ChatTemplate 与 LoRA Rank |
| 15 | 一等公民支持 `ArtifactType`（`FullWeight`/`LoRAAdapter`/`DraftModel`）与 `baseModelRef` | ModelHub 领域增强：强绑定 LoRA/Draft 模型与其基座，防止不兼容加载打挂共享推理实例 |
| 16 | `modelhub-publish` 内置外部 Hub 直拉与可选同盘分片硬链接去重 | ModelHub 领域增强：支持从 HuggingFace/ModelScope 直下 `staging/`；多微调版本共享未改分片时零拷贝复用 |

---

## 1. 项目定位与边界

- **项目名称**：`modelhub`
- **代码仓库**：`https://github.com/scclabs/modelhub`
- **Go Module**：`github.com/scclabs/modelhub`（独立 API 子模块：`github.com/scclabs/modelhub/api`，仅依赖 `k8s.io/api`、`k8s.io/apimachinery`）
- **CRD API Group**：`modelhub.scclabs.dev`，版本 `v1alpha1`
- **最低 Kubernetes 版本**：**1.30**（依赖 Webhook `matchConditions`、`ValidatingAdmissionPolicy`、CRD CEL 转换规则，这些能力在 1.30 均为 GA）

**首期目标**：面向多租户 AI 训推平台提供**公共模型资产**（开源/平台基座权重、公共量化/微调模型、公共 LoRA 适配器与投机采样 DraftModel）的以下能力：

1. 统一声明与纳管公共模型池与版本元数据（含 `ServingProfile`、`LoRASpec`、安全与血缘契约）；
2. 自动将全闪共享存储只读 PVC 投影到各租户 Namespace（Shadow PV/PVC）；
3. 对任意 Workload（`devbox`、`trainjob`、`infersvc`、原生 Pod）通过 Annotation 无侵入地注入只读挂载与环境变量；
4. 发布阶段通过独立工具 `modelhub-publish` 完成外部模型下载、安全预检、元数据解析与原子发布。

挂载支持两种粒度：**按模型版本挂载**（`trainjob`、`infersvc` 推荐）与 **整池挂载**（`devbox` 推荐）。

### 1.1 核心设计原则

1. **以 Pod Annotation 作为多仓库之间的松耦合契约**：`devbox`、`trainjob`、`infersvc` 等上游 Workload 仓库只需写入 `modelhub.scclabs.dev/mounts` Annotation，无需引入 `modelhub` 的 Go 依赖；`api/` 作为独立轻量子模块，仅由需要强类型契约的中心控制面（如 `infersvc` 读取 `ServingProfile`）按需引用。
2. **按存储池投影**：每个租户 Namespace 针对每个公共池只投影 **1 套**只读 Shadow PV/PVC（`modelhub-pool-<pool>`）。新增模型或新版本不会增加 PV/PVC 数量，各个模型版本通过 `subPath` 区分，彻底消除大规模租户 × 模型下的 PVC 膨胀。
3. **PV 根目录就是可见性边界（安全模型基石）**：
   - 拿到某个 Shadow PVC 的租户，就能看到该 PV 指向的整个目录树。`subPath` **只用于组织目录，不是访问控制手段**。
   - 因此公共池的 PV 根目录**只指向 `published/`**，其中只存放「所有被投影租户都获权读取」的公共模型；下载中的临时目录（`staging/`）和去重物理块目录（`blobs/`）位于 `published/` 之外，绝不暴露给租户 PV。
   - 有访问范围限制的模型（如部分团队专有基座或受限商用权重的模型），必须拆到独立的 `ClusterModelPool`（通过 `namespaceSelector` 隔离），或使用二期的租户自管 `Model` + `ModelGrant`（按模型版本投影）。
4. **只读防线以后端为准**：后端存储导出设为只读（如 NFS export `ro` 或存储层只读凭证）是**必需项**。Kubernetes 侧的多层只读设置（`readOnly: true`、`ro` 挂载选项、`Retain` 回收策略、`ValidatingAdmissionPolicy`）作为纵深防御。租户 Namespace 必须启用 Pod Security Admission（PSA）的 `baseline` 或 `restricted` 级别，防止特权容器在节点侧重新挂载为读写。
5. **控制器只读，数据面写入单独处理**：`modelhub` 控制器自身不挂载、也不写入存储介质。模型下载、预检、去重、目录原子 `rename` 与 `current` 软链维护统一由持有读写挂载的独立发布工具 `cmd/modelhub-publish`（CLI 或运维 Job）完成。

### 1.2 与强化学习（RLHF / GRPO / Agentic RL）的协同边界

强化学习场景同时存在「模型资产慢路径」与「在线 Rollout 快路径」两类截然不同的需求，ModelHub 严格划清职责边界：

| 协同环节 | 频率与延迟要求 | 是否经过 ModelHub | 承载机制 |
|---|---|---|---|
| **RL 初始基座加载**（Actor / Critic / Reference / Rollout 初始权重） | 任务启动时 1 次 | **是（慢路径）** | 训练与推理 Pod 同时以固定版本挂载同一 `ClusterModel`（或二期 `Model`），确保权重 100% 一致 |
| **RL 在线 Step 权重刷新**（GRPO/PPO 每步策略同步至 Rollout 引擎） | 数十秒～数分钟 1 次，要求秒级完成 | **否（快路径旁路）** | 由 `trainjob` Actor 与 `infersvc` Rollout 池通过 **NCCL / RDMA / NIXL** 直接同步显存权重，严禁写入模型库或刷写 CR |
| **RL 里程碑与最终策略模型发布** | 每数百步或训练收敛后 | **是（慢路径）** | 二期由 `ModelPublishJob` 将筛选后的 Milestone Checkpoint 校验并发布为不可变版本 |

---

## 2. 存储目录布局与发布约定

```text
<存储根>/public/
├── staging/                                # 写入区：外部下载、校验、转换专用，不在任何 PV 可见范围内
│   └── qwen3-32b-instruct/
│       └── v1/
├── blobs/                                  # （可选）文件级物理块池，不在任何 PV 可见范围内，用于同盘硬链接去重
│   └── sha256/
│       └── 5d9f3a...                       # chmod 0444 的不可变分片实体
└── published/                              # 公共池的 PV 根目录只指向这里
    ├── qwen3-32b-instruct/
    │   ├── v1/
    │   │   ├── config.json
    │   │   ├── tokenizer.json
    │   │   ├── model.safetensors.index.json
    │   │   └── model-00001-of-00016.safetensors
    │   └── current -> v1                   # 相对路径软链，指向 defaultVersion，由发布工具维护
    └── finance-qwen3-lora/
        ├── r32-v1/
        │   ├── adapter_config.json
        │   └── adapter_model.safetensors
        └── current -> r32-v1
```

### 2.1 目录与路径约定

- **路径由约定推导，不允许自由填写**：模型版本路径固定为 `<ClusterModel.metadata.name>/<version>`。CRD 中不提供自由 `subPath` 字段。模型名（DNS label）与版本号（`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`）的字符集保证每段路径均以字母或数字开头，从结构上杜绝 `.`、`..` 或绝对路径穿越。
- **保留版本号 `current`**：`current` 仅作为 `published/<model>/current -> <defaultVersion>` 相对路径软链存在，方便在 `devbox` 整池挂载中浏览默认版本；CRD 与 Webhook 禁止将 `current` 作为版本号登记或请求挂载（训练/推理必须解析或固定具体版本以保证可复现）。
- **可选 `--dedup` 同盘硬链接去重**：当同一基座派生出多个全量微调或量化版本、且部分 `safetensors` 分片未改动时，发布工具开启 `--dedup` 后会计算分片 SHA256（或优先复用外部 Hub 返回的 LFS OID），将唯一物理文件落入 `blobs/sha256/<hex>`（权限 `0444`），再硬链接回版本目录；若遇到跨文件系统（`EXDEV`）或不支持硬链接的存储后端，自动降级为常规目录发布。由于 `blobs/` 位于 `published/` 之外，租户无法通过 PV 访问他人未发布分片。

### 2.2 发布工具 `cmd/modelhub-publish`

`modelhub-publish` 运行在持有全闪存储读写挂载的运维节点或导入 Job 中（与 `manager` 打包在同一镜像 `/modelhub-publish`），负责文件系统操作、安全元数据探测与 `ClusterModel` CR 更新。

| 子命令 | 核心职责 |
|---|---|
| `download` | 复用原 `internal/hub`（源自 `pkg/exporter/hub_client.go`）从 HuggingFace（含 `HF_ENDPOINT` 镜像）或 ModelScope 并发拉取模型文件直落 `staging/<name>/<version>`，支持断点和 LFS SHA256 校验，默认自动跳过 `.git/` 与优化器状态 |
| `inspect` | 对任意本地目录只读执行 `modelmeta` 安全扫描与元数据探测，以 JSON 输出 `ServingProfile`、`LoRASpec`、总字节数、文件数、分片数与目录级 SHA256 Digest，便于预检或 CI 校验 |
| `publish` | 执行完整发布流水线：<br>1. **预检与安全扫描**：调用 `internal/modelmeta` 校验目录完整性；<br>2. **可选去重**：若启用 `--dedup`，在同文件系统下将权重硬链接归并至 `blobs/sha256/`；<br>3. **原子发布**：在同一文件系统内执行 `os.Rename(staging/<name>/<version>, published/<name>/<version>)`，若目标已存在则拒绝覆盖（不可变保证）；<br>4. **维护默认版本**：如传 `--set-default`，原子更新 `published/<name>/current -> <version>`；<br>5. **同步 CR 状态**：自动填充该版本的 `size`、`fileCount`、`shardCount`、`digest`、`unsafeSerialization`、`servingProfile`、`loraSpec`，并将 `state` 置为 `Ready`（`--register` 时自动追加新条目） |
| `set-default` | 校验目标版本已发布，原子更新 `current` 软链并更新 `ClusterModel.spec.defaultVersion` |
| `deprecate` | 将指定版本的 `state` 更新为 `Deprecated`（已发布目录保持只读不变，新 Pod 注入时返回 Warning） |

### 2.3 发布期安全与元数据预检（`internal/modelmeta`）

复用并迁移原 `pkg/modelmeta/inspector.go` 的全部验证能力，在 `publish` 阶段强制拦截风险文件并提取结构化元数据：

1. **路径与符号链接逃逸防御**：递归遍历目录时对每一项执行 `EvalSymlinks` + `filepath.Rel`，任何指向版本目录外部的软链直接拒绝发布。
2. **权重格式与索引完整性校验**：
   - 默认拒绝包含任意代码执行风险的 Pickle 格式（`.bin`、`.pt`、`.pth`、`.ckpt`、`.pkl`），除非管理员显式指定 `--allow-unsafe-formats`（此时会将版本标记为 `unsafeSerialization: true`）；
   - 默认过滤/拒绝训练器状态冗余文件（`optimizer.pt`、`scheduler.pt`、`rng_state*.pth`、`zero_pp_rank_*`、`wandb/**`），除非显式传 `--include-training-states`；
   - 校验 `.safetensors` 文件头长度与 JSON 合法性；若存在 `model.safetensors.index.json`，校验 `weight_map` 声明的所有分片文件均存在且非空。
3. **自动元数据提取**：
   - 从 `config.json` 提取 `architecture`、`maxPositionEmbeddings`、量化/精度（`BF16`/`FP16`/`FP8`/`INT4-AWQ`/`INT4-GPTQ`）、是否包含 `auto_map`（置位 `requiresTrustRemoteCode`），并估算参数量 `parameterSize`；
   - 从 `tokenizer_config.json` 与 `chat_template.jinja` 判断 `hasChatTemplate`；
   - 对 `LoRAAdapter` 强制要求存在 `adapter_config.json`，提取 `rank`、`alpha`、`targetModules`；
   - 结合总权重大小自动估算 `minVRAMGiB` 与 `recommendedTensorParallel`。

---

## 3. 架构与核心工作流

```text
┌────────────────────────────── 运维发布侧 (读写挂载) ───────────────────────────────┐
│  1. 本地/外部模型拉取至 <存储根>/public/staging/<model>/<version>                    │
│  2. modelhub-publish publish: 安全预检 → 可选 blobs 去重 → rename 至 published/    │
│     → 更新 ClusterModel CR (state=Ready, 自动回填 ServingProfile/LoRASpec/Digest)  │
└───────────────────────────────────────┬────────────────────────────────────────────┘
                                        │ Watch ClusterModelPool / Namespace / PV / PVC
                                        ▼
┌────────────────────── ModelHub 控制面 (modelhub-system, 只读原则) ──────────────────┐
│  ├─ ClusterModelPoolReconciler ──▶ 为匹配 Namespace 投影只读 Shadow PV / PVC        │
│  ├─ ClusterModelReconciler     ──▶ 校验 Pool 与 BaseModel 可用性，更新 ReadyVersions│
│  └─ Pod Mutating Webhook       ──▶ 解析 Annotation 注入只读 Volume / Mount / Env    │
└───────────────────────────────────────┬────────────────────────────────────────────┘
                                        │ 只读挂载 Shadow PVC (modelhub-pool-<pool>)
                                        ▼
┌────────────────────────────── 下游消费侧 (全闪零拷贝直挂) ──────────────────────────┐
│  1. devbox   : 整池挂载 {"pool": "*", "mountPath": "/models"}，即时浏览新发布模型   │
│  2. trainjob : 固定版本 {"name": "qwen3-32b-instruct", "version": "v1", ...}       │
│  3. infersvc : 固定版本（支持基座 + LoRA 组合挂载），读取 ServingProfile 自动配参   │
└────────────────────────────────────────────────────────────────────────────────────┘
```

### 3.1 资源投影链路（`ClusterModelPoolReconciler`）

1. 平台管理员在全闪共享存储上按第 2 节准备目录，创建 `ClusterModelPool`（只指向 `published/`）以及若干 `ClusterModel`。
2. 对于匹配 `spec.namespaceSelector`、处于 Active 状态（`DeletionTimestamp == nil`）、且不在系统排除列表中的 Namespace，控制器创建：
   - **Shadow PV**：`pv-modelhub-{pool}-{namespace}`。设置 `Retain`、`ReadOnlyMany`，通过 `claimRef`（不填 `uid`）预绑定到下面的 PVC。CSI 后端的 `volumeHandle` 按模板渲染，保证在各 Namespace 之间唯一。
   - **Shadow PVC**：`modelhub-pool-{pool}`，通过 `volumeName` 精确绑定上述 PV。
3. 当 Namespace 不再匹配、被删除，或 Pool 被删除时，控制器先删除 PVC（受 Kubernetes 自带的 `kubernetes.io/pvc-protection` 保护，正在使用的 Pod 退出后才会真正释放），PVC 消失后再回收 `Released` / `Available` 状态的 PV。由于回收策略是 `Retain`，全闪存储上的底层模型文件不受任何影响。

### 3.2 挂载注入链路（Pod Mutating Webhook）

1. 上层 Workload 在 Pod Template 中写入 Annotation：

   ```yaml
   metadata:
     annotations:
       modelhub.scclabs.dev/mounts: |
         [
           {"name": "qwen3-32b-instruct", "version": "v1", "mountPath": "/models/base"},
           {"name": "finance-qwen3-lora", "version": "r32-v1", "mountPath": "/models/lora"}
         ]
   ```

2. Webhook 仅拦截携带 `modelhub.scclabs.dev/mounts` Annotation 的 Pod 创建请求（通过 `matchConditions` 精准过滤）。处理步骤：
   1. 幂等检查（`injected: "true"` 直接放行），解析 JSON 请求列表并校验语法；
   2. 逐项解析 `ClusterModel` / `ClusterModelPool`、版本状态与当前 Namespace 权限；若存在 `Deprecated` 或 `unsafeSerialization: true`，写入 Admission Warnings；若同 Pod 挂载 `LoRAAdapter`/`DraftModel` 与基座，校验基座版本与 `baseModelRef` 一致性；
   3. 校验 `mountPath` 合法性（绝对路径、非系统目录、无相互嵌套或与现有容器挂载冲突）；
   4. 按 Pool 合并 Pod Volume（同池下同时挂载基座和 LoRA 时仅注入 1 个 PVC Volume），按请求注入只读 `VolumeMount`（固定模型带 `subPath: <name>/<version>`，整池不带 `subPath`）及环境变量；
   5. 写入 `modelhub.scclabs.dev/injected: "true"` 与 `modelhub.scclabs.dev/resolved` 审计记录。
3. Webhook **不在准入阶段创建任何 PV/PVC**（见 7.4 节）。

### 3.3 按场景推荐的挂载方式

| 场景 | 推荐挂载方式 | 原因 |
|---|---|---|
| `devbox` 交互开发 | 整池挂载 `{"pool": "*", "mountPath": "/models"}` | 方便探索所有可用公共模型；Pod 运行期间新发布的模型即时可见 |
| `trainjob` SFT / RL 基座加载 | 按模型挂载，显式指定 `name` + `version` | 保证训练复现性，不会因默认版本变更而悄悄切换基座 |
| `infersvc` 在线推理 / LoRA 服务 | 按模型挂载，显式指定 `name` + `version`（支持基座 + LoRA 组合） | 配合 `ClusterModel.spec.versions[].servingProfile` 精准确定引擎参数，Pod 扩缩容版本严格一致 |

---

## 4. 仓库目录结构与 v0.1.0 存量代码迁移

### 4.1 目标目录结构

对齐 `datadock` 的多模块 Kubebuilder 工程布局：

```text
modelhub/
├── api/
│   ├── go.mod                            # module github.com/scclabs/modelhub/api（仅依赖 k8s.io/api、k8s.io/apimachinery）
│   └── v1alpha1/
│       ├── groupversion_info.go
│       ├── common_types.go               # ArtifactType、ServingProfile、LoRASpec、LineageSpec
│       ├── clustermodelpool_types.go
│       ├── clustermodel_types.go
│       ├── annotations.go                # Annotation/Label 常量、MountRequest 与 ResolvedMount 结构
│       └── zz_generated.deepcopy.go
├── cmd/
│   ├── main.go                           # Controller + Webhook + cert-controller + Healthz
│   └── modelhub-publish/main.go          # 模型下载、预检与原子发布工具（需要读写挂载）
├── internal/
│   ├── naming/                           # 命名、哈希、环境变量名规则
│   ├── selection/                        # Namespace 选择与系统排除列表
│   ├── projector/                        # (Pool, Namespace) -> Shadow PV/PVC，纯函数
│   ├── mounts/                           # Annotation 解析、mountPath 与路径重叠校验
│   ├── modelmeta/                        # 迁移自 pkg/modelmeta：Safetensors/Config/LoRA 解析与安全拦截
│   ├── hub/                              # 迁移自 pkg/exporter/hub_client.go：HF/ModelScope 文件列举与下载
│   ├── publish/                          # staging -> published 原子发布、可选 blobs 去重、current 软链、CR 更新
│   ├── controller/
│   │   ├── clustermodelpool_controller.go
│   │   └── clustermodel_controller.go
│   └── webhook/
│       ├── v1/pod_webhook.go             # Pod Mutating Webhook
│       └── v1alpha1/                     # ClusterModelPool / ClusterModel Validating Webhook
├── charts/modelhub/
│   ├── Chart.yaml
│   ├── values.yaml
│   └── templates/
│       ├── crds/                         # 由 hack/sync-chart.sh 从 config/crd/bases 生成
│       ├── clusterrole-manager.yaml      # 由 hack/sync-chart.sh 从 config/rbac/role.yaml 生成
│       ├── deployment.yaml
│       ├── pdb.yaml
│       ├── rbac.yaml                     # 绑定、cert-controller 权限、model-viewer / admin
│       ├── webhook.yaml                  # Service、证书 Secret（或 cert-manager）、两份 WebhookConfiguration
│       └── admissionpolicy.yaml          # ValidatingAdmissionPolicy（保护托管的 PV/PVC）
├── config/
│   ├── crd/bases/                        # make manifests 生成
│   ├── rbac/role.yaml                    # make manifests 生成
│   ├── webhook/manifests.yaml            # make manifests 生成（仅供参考，Chart 中的 Webhook 配置手写）
│   └── samples/
├── hack/
│   ├── sync-chart.sh
│   └── e2e/run.sh                        # 在真实集群上运行的 e2e
├── docs/design.md
├── Dockerfile                            # 单镜像多阶段构建，同时打包 /manager 与 /modelhub-publish
├── Makefile
├── go.mod                                # replace github.com/scclabs/modelhub/api => ./api
└── README.md
```

**多模块注意事项**（对齐 `datadock`）：

- `controller-gen crd/object` 在 `api/` 目录内执行；`rbac/webhook` 在根模块执行。`make manifests` 会自动运行 `hack/sync-chart.sh` 将 CRD 和 RBAC 同步进 `charts/modelhub/templates/`。
- `api/` 子模块独立发布 `api/vX.Y.Z` Git Tag，供 `infersvc` 等控制面项目轻量引用。
- 携带 `+kubebuilder` 标记的注释内**禁止使用 `''` 空单引号**（`gofmt` 会将其替换为排版引号并破坏 CEL 表达式），统一使用 `size(x) == 0`。

### 4.2 v0.1.0 存量文件迁移处置清单

| 现有路径（v0.1.0） | 处置方式 | 说明 |
|---|---|---|
| `pkg/modelmeta/inspector.go` 及单测 | **复用迁移** | 移入 `internal/modelmeta`，保持全部 safetensors header、index 完整性、pickle 拦截、训练状态过滤与 `ServingProfile`/`LoRASpec` 解析逻辑 |
| `pkg/exporter/hub_client.go` | **复用改造** | 抽离其 HuggingFace / ModelScope 目录树与文件下载能力至 `internal/hub`，去掉 OCI 流式推 Harbor 逻辑，改为直接并发写入本地 `staging/` |
| `api/v1alpha1/common_types.go` | **复用精简** | 保留 `ModelCategory`、`ArtifactType`、`ServingProfile`、`LoRASpec`、`LineageSpec`、`TrainTaskReference`、`EvaluationRecord` 等领域类型；移除 Harbor 常量与字段 |
| `pkg/harbor/`、`pkg/oci/`、`pkg/puller/`、`pkg/exporter/exporter.go` | **移除** | 不再通过 Harbor OCI ModelPack 进行主数据面搬运 |
| `internal/harborwebhook/` | **移除** | 不再依赖 Harbor 事件同步模型元数据 |
| 原 4 套控制器与 CRD（`ModelRepository`/`ModelArtifact`/`ModelExport`/`ModelCache`） | **移除/重构** | 替换为 `ClusterModelPool` 与 `ClusterModel` 及对应控制器与 Webhook |
| `cmd/modelhub-exporter/`、`cmd/modelhub-puller/`、`Dockerfile.exporter`、`Dockerfile.puller` | **移除** | 统一收口为单镜像内的 `/manager` 与 `/modelhub-publish` |
| `internal/ui/` | **暂缓评估** | 首期模型浏览优先由平台统一控制台 `kubeport` 消费 `ClusterModel` CR 呈现，或待 API 稳定后再评估是否保留轻量只读看板，不阻塞首期落地 |

---

## 5. API 定义（`modelhub.scclabs.dev/v1alpha1`）

### 5.1 `ClusterModelPool`

- 作用域：`Cluster`；简称：`cmpool`
- 名称约束：DNS label，**不超过 49 字符**（`modelhub-pool-` 前缀占 14 字符，加上池名后作为 Pod Volume 名不能超过 63 字符）

```go
// +kubebuilder:resource:scope=Cluster,shortName=cmpool
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Purpose",type=string,JSONPath=`.spec.purpose`
// +kubebuilder:printcolumn:name="Projected",type=integer,JSONPath=`.status.projectedNamespaces`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 49",message="pool name must be a DNS label of at most 49 characters"
type ClusterModelPool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`
	Spec              ClusterModelPoolSpec   `json:"spec"`
	Status            ClusterModelPoolStatus `json:"status,omitzero"`
}

type PoolPurpose string

const (
	PoolPurposePublic        PoolPurpose = "Public"
	PoolPurposeTenantManaged PoolPurpose = "TenantManaged" // 二期预留，首期 Webhook 拒绝
)

type ClusterModelPoolSpec struct {
	// Purpose 池的用途，不可变。首期仅支持 Public。
	// +kubebuilder:default=Public
	// +kubebuilder:validation:Enum=Public;TenantManaged
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="purpose is immutable"
	// +optional
	Purpose PoolPurpose `json:"purpose,omitempty"`

	// +kubebuilder:validation:MaxLength=256
	// +optional
	DisplayName string `json:"displayName,omitempty"`

	// NamespaceSelector 必填，决定向哪些 Namespace 投影。
	// 空选择器 {} 表示所有非排除 Namespace。
	// +required
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector"`

	// Capacity 名义容量，只写入 Shadow PV/PVC，不触发底层分配；不可变。
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="capacity is immutable"
	// +required
	Capacity resource.Quantity `json:"capacity"`

	// StorageClassName 用于隔离集群默认动态 Provisioner，无需真实创建同名 StorageClass；不可变。
	// +kubebuilder:default=modelhub-static
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storageClassName is immutable"
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`

	// MountOptions 附加挂载参数（如 nconnect=8,rsize=1048576），可修改，对新建挂载生效。
	// 控制器始终追加 "ro"（除非 disableROMountOption 为 true）。
	// +kubebuilder:validation:MaxItems=32
	// +listType=atomic
	// +optional
	MountOptions         []string `json:"mountOptions,omitempty"`
	DisableROMountOption bool     `json:"disableROMountOption,omitempty"`

	// Source 后端存储定义，不可变（PV 的数据源字段不可修改；迁移请新建 Pool）。
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="source is immutable"
	// +required
	Source PoolVolumeSource `json:"source"`
}

// +kubebuilder:validation:XValidation:rule="has(self.csi) != has(self.nfs)",message="exactly one of csi or nfs must be set"
type PoolVolumeSource struct {
	CSI *CSIPoolSource `json:"csi,omitempty"`
	NFS *NFSPoolSource `json:"nfs,omitempty"`
}

type CSIPoolSource struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +required
	Driver string `json:"driver"`

	// VolumeHandleTemplate 渲染后作为 PV 的 volumeHandle，支持 {pool}、{namespace}。
	// 必须包含 {namespace} 以避免 kubelet 全局挂载点冲突。
	// +kubebuilder:default="modelhub-{pool}-{namespace}"
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:XValidation:rule="self.contains('{namespace}')",message="volumeHandleTemplate must contain {namespace}"
	// +optional
	VolumeHandleTemplate string `json:"volumeHandleTemplate,omitempty"`

	FSType           string            `json:"fsType,omitempty"`
	VolumeAttributes map[string]string `json:"volumeAttributes,omitempty"`

	// Secret 统一放在运维 Namespace 中，由 kubelet 读取，租户无权读取。必须是只读凭证。
	NodePublishSecretRef *corev1.SecretReference `json:"nodePublishSecretRef,omitempty"`
	NodeStageSecretRef   *corev1.SecretReference `json:"nodeStageSecretRef,omitempty"`
}

type NFSPoolSource struct {
	// +kubebuilder:validation:MinLength=1
	// +required
	Server string `json:"server"`
	// Path 必须指向 published/ 目录。
	// +kubebuilder:validation:Pattern=`^/`
	// +required
	Path string `json:"path"`
}

type ClusterModelPoolStatus struct {
	ObservedGeneration  int64    `json:"observedGeneration,omitempty"`
	ProjectedNamespaces int32    `json:"projectedNamespaces"`
	// FailedNamespaces 最多列出 20 个投影失败的 Namespace，详细原因见 Event。
	// +listType=atomic
	// +optional
	FailedNamespaces []string `json:"failedNamespaces,omitempty"`
	// Conditions: Ready, Degraded, DeletionBlocked.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}
```

### 5.2 `ClusterModel`

- 作用域：`Cluster`；简称：`cmodel`
- 名称约束：DNS label，不超过 63 字符（不允许 `.`，确保与环境变量 `MODEL_<NAME>_DIR` 一一映射）

```go
// +kubebuilder:resource:scope=Cluster,shortName=cmodel
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Pool",type=string,JSONPath=`.spec.poolRef`
// +kubebuilder:printcolumn:name="Type",type=string,JSONPath=`.spec.artifactType`
// +kubebuilder:printcolumn:name="Default-Version",type=string,JSONPath=`.spec.defaultVersion`
// +kubebuilder:printcolumn:name="Ready-Versions",type=integer,JSONPath=`.status.readyVersions`
// +kubebuilder:printcolumn:name="Category",type=string,JSONPath=`.spec.category`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="model name must be a DNS label"
type ClusterModel struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`
	Spec              ClusterModelSpec   `json:"spec"`
	Status            ClusterModelStatus `json:"status,omitzero"`
}

// +kubebuilder:validation:XValidation:rule="!has(self.defaultVersion) || size(self.defaultVersion) == 0 || self.versions.exists(v, v.version == self.defaultVersion && (has(v.state) ? v.state : 'Preparing') != 'Preparing')",message="defaultVersion must reference a version that is not Preparing"
// +kubebuilder:validation:XValidation:rule="(has(self.artifactType) ? self.artifactType : 'FullWeight') == 'FullWeight' ? !has(self.baseModelRef) : has(self.baseModelRef)",message="baseModelRef must be set if and only if artifactType is LoRAAdapter or DraftModel"
// +kubebuilder:validation:XValidation:rule="(!has(oldSelf.baseModelRef) && !has(self.baseModelRef)) || (has(oldSelf.baseModelRef) && has(self.baseModelRef) && self.baseModelRef == oldSelf.baseModelRef)",message="baseModelRef is immutable"
type ClusterModelSpec struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +required
	DisplayName string `json:"displayName"`

	// +kubebuilder:validation:MaxLength=4096
	// +optional
	Description string `json:"description,omitempty"`

	// +kubebuilder:default=LLM
	// +optional
	Category ModelCategory `json:"category,omitempty"`

	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=63
	// +listType=set
	// +optional
	Tags []string `json:"tags,omitempty"`

	// PoolRef 所属的 ClusterModelPool，不可变。
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=49
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="poolRef is immutable"
	// +required
	PoolRef string `json:"poolRef"`

	// ArtifactType 区分 FullWeight / LoRAAdapter / DraftModel，不可变。
	// +kubebuilder:default=FullWeight
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="artifactType is immutable"
	// +optional
	ArtifactType ArtifactType `json:"artifactType,omitempty"`

	// BaseModelRef 当 ArtifactType 为 LoRAAdapter 或 DraftModel 时必填，不可变（由 Spec 级 CEL 约束）。
	// +optional
	BaseModelRef *ModelReference `json:"baseModelRef,omitempty"`

	// DefaultVersion 挂载省略 version 时使用；publish --set-default 会同步维护 current 软链。
	// +kubebuilder:validation:MaxLength=63
	// +optional
	DefaultVersion string `json:"defaultVersion,omitempty"`

	// Versions 以 version 为键的 map 列表。
	// +listType=map
	// +listMapKey=version
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	// +required
	Versions []ModelVersion `json:"versions"`
}

// ModelReference 引用一个具体的基座模型及版本。
type ModelReference struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +required
	Name string `json:"name"`

	// Version 显式锁定的基座版本，不可为空或 current。
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`
	// +kubebuilder:validation:XValidation:rule="self != 'current'",message="'current' is reserved"
	// +required
	Version string `json:"version"`
}

// ModelVersionState 版本生命周期状态。
// +kubebuilder:validation:Enum=Preparing;Ready;Deprecated
type ModelVersionState string

const (
	VersionStatePreparing  ModelVersionState = "Preparing"  // 已登记，尚未原子发布，禁止挂载
	VersionStateReady      ModelVersionState = "Ready"      // 已发布且通过安全预检，允许挂载
	VersionStateDeprecated ModelVersionState = "Deprecated" // 已弃用，仍允许挂载但 Webhook 返回 Warning
)

// ModelVersion 描述一个不可变的模型版本目录（路径固定为 <name>/<version>）。
type ModelVersion struct {
	// Version 版本号；保留字 current 不可用。
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="self != 'current'",message="'current' is reserved"
	// +required
	Version string `json:"version"`

	// State 由 modelhub-publish 在原子 rename 完成后置为 Ready。
	// +kubebuilder:default=Preparing
	// +optional
	State ModelVersionState `json:"state,omitempty"`

	// Digest 目录内容的确定性 sha256 摘要，由 modelhub-publish 计算写入。
	// +kubebuilder:validation:Pattern=`^sha256:[a-f0-9]{64}$`
	// +optional
	Digest string `json:"digest,omitempty"`

	// Size 人类可读大小（如 64.5GiB），用于控制台展示。
	// +kubebuilder:validation:MaxLength=32
	// +optional
	Size string `json:"size,omitempty"`

	// +kubebuilder:validation:Minimum=0
	// +optional
	FileCount int64 `json:"fileCount,omitempty"`

	// +kubebuilder:validation:Minimum=0
	// +optional
	ShardCount int32 `json:"shardCount,omitempty"`

	// UnsafeSerialization 当包含 .bin/.pt/.pth/.ckpt/.pkl 时为 true。
	// +optional
	UnsafeSerialization bool `json:"unsafeSerialization,omitempty"`

	// ServingProfile 推理运行时契约（由 modelhub-publish 自动探测填充，支持人工微调）。
	// +optional
	ServingProfile *ServingProfile `json:"servingProfile,omitempty"`

	// LoRASpec 当 ArtifactType=LoRAAdapter 时由 adapter_config.json 自动解析填充。
	// +optional
	LoRASpec *LoRASpec `json:"loraSpec,omitempty"`

	// Lineage 来源、父模型与评测记录。
	// +optional
	Lineage *LineageSpec `json:"lineage,omitempty"`
}

func (v ModelVersion) Mountable() bool {
	return v.State == VersionStateReady || v.State == VersionStateDeprecated
}

const (
	ModelConditionPoolResolved      = "PoolResolved"
	ModelConditionBaseModelResolved = "BaseModelResolved"
	ModelConditionReady             = "Ready"
)

type ClusterModelStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	ReadyVersions      int32 `json:"readyVersions"`
	// Conditions: PoolResolved, BaseModelResolved, Ready.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}
```

> 注：`ClusterModelSpec.BaseModelRef` 在 `ArtifactType == FullWeight` 时禁止填写；同时在 `ClusterModel` 的 `oldSelf` 不可变校验中，由于 CEL 对可选结构体指针的直接比较在某些情况下需兼容缺失，可通过 `!has(oldSelf.baseModelRef) && !has(self.baseModelRef) || (has(oldSelf.baseModelRef) && has(self.baseModelRef) && self.baseModelRef == oldSelf.baseModelRef)` 实现精确不可变语义，同时避免空单引号。

### 5.3 Pod Annotation 契约（`api/v1alpha1/annotations.go`）

```go
const (
	// AnnotationMounts 挂载请求 JSON 数组。
	AnnotationMounts = "modelhub.scclabs.dev/mounts"
	// AnnotationInjected Webhook 已完成注入，保证幂等。
	AnnotationInjected = "modelhub.scclabs.dev/injected"
	// AnnotationResolved 解析后的实际挂载清单（JSON），用于审计、血缘追溯和复现。
	AnnotationResolved = "modelhub.scclabs.dev/resolved"

	// 托管 Shadow PV/PVC 的标签（不使用 app.kubernetes.io/managed-by，避免与租户标签混淆）。
	LabelManaged  = "modelhub.scclabs.dev/managed" // 取值 "true"
	LabelPool     = "modelhub.scclabs.dev/pool"
	LabelTargetNS = "modelhub.scclabs.dev/namespace"

	FinalizerPoolProtection = "modelhub.scclabs.dev/pool-protection"
	ReservedVersionCurrent  = "current"
	PoolWildcard            = "*"
)

type MountKind string

const (
	MountKindClusterModel MountKind = "ClusterModel" // 默认值
	MountKindModel        MountKind = "Model"        // 二期预留，首期 Webhook 拒绝
)

// MountRequest 是 AnnotationMounts 数组中的一项；Name 与 Pool 必须二选一。
type MountRequest struct {
	// Kind 默认为 ClusterModel。不做「先查 Namespace 内、再查集群级」的隐式回退，
	// 防止二期引入租户 Model 后用同名模型冒充公共基座。
	Kind MountKind `json:"kind,omitempty"`

	Name    string `json:"name,omitempty"`
	Version string `json:"version,omitempty"` // 为空时使用 defaultVersion；两者皆空则拒绝

	// Pool 整池挂载。取值 "*" 表示挂载当前 Namespace 可用的全部公共池至 <mountPath>/<pool>。
	Pool string `json:"pool,omitempty"`

	// MountPath 容器内绝对路径。
	MountPath string `json:"mountPath"`

	// ContainerNames 为空时注入 spec.containers 中全部容器；initContainers 仅在显式列出时注入。
	ContainerNames []string `json:"containerNames,omitempty"`
}

// ResolvedMount 是 AnnotationResolved 数组中的一项，记录版本、类型与内容摘要以便审计与复现。
type ResolvedMount struct {
	Kind         string `json:"kind"`                   // Pool | ClusterModel
	Name         string `json:"name,omitempty"`
	Version      string `json:"version,omitempty"`
	ArtifactType string `json:"artifactType,omitempty"` // FullWeight | LoRAAdapter | DraftModel
	Digest       string `json:"digest,omitempty"`
	Pool         string `json:"pool"`
	SubPath      string `json:"subPath,omitempty"`
	MountPath    string `json:"mountPath"`
}
```

**注入的环境变量**：

| 挂载类型 | 环境变量 | 值 |
|---|---|---|
| 按模型挂载 | `MODEL_<NAME>_DIR`（名称中的 `-` 和 `.` 替换为 `_` 并转大写） | `mountPath` |
| 整池挂载 | `MODELHUB_POOL_<POOL>_DIR` | `mountPath`（`"*"` 时为 `<mountPath>/<pool>`） |
| 使用了 `"*"` | 额外注入 `MODELHUB_MODELS_DIR` | `mountPath` |

若容器中已显式定义同名环境变量，保留用户定义，不覆盖。

---

## 6. 控制器实现细则

### 6.1 命名规则（`internal/naming`）

| 对象 | 名称规则 | 约束 |
|---|---|---|
| Shadow PVC | `modelhub-pool-{pool}` | 由 Pool 名 49 字符上限保证总长 ≤ 63 字符 |
| Pod Volume | `modelhub-pool-{pool}` | DNS label，≤ 63 字符 |
| Shadow PV | `pv-modelhub-{pool}-{namespace}` | DNS subdomain ≤ 253 字符；保留「超长截断并附加 8 位 SHA256 哈希」兜底 |
| `volumeHandle` | 按 `volumeHandleTemplate` 渲染（默认 `modelhub-{pool}-{namespace}`） | 在各 Namespace 之间全局唯一 |
| 环境变量 | `MODEL_<NAME>_DIR` / `MODELHUB_POOL_<POOL>_DIR` / `MODELHUB_MODELS_DIR` | `-`/`.` 转 `_` 后全大写 |

### 6.2 Shadow PV / PVC 规格（`internal/projector`）

`internal/projector` 为纯函数包，输入为`（后端源、目标 Namespace、只读标志、名称、标签）`，输出 Shadow PV 与 Shadow PVC 对象；首期由 `ClusterModelPool` 调用，二期按租户 `Model` 投影时复用同一函数。

**Shadow PV**：

| 字段 | 取值 |
|---|---|
| `persistentVolumeReclaimPolicy` | `Retain` |
| `accessModes` | `[ReadOnlyMany]` |
| `storageClassName` | `pool.Spec.StorageClassName`（默认 `modelhub-static`） |
| `mountOptions` | `pool.Spec.MountOptions` 去重移除 `rw` 后追加 `ro`（`disableROMountOption=true` 时不追加） |
| `claimRef` | `{apiVersion: "v1", kind: "PersistentVolumeClaim", namespace: <ns>, name: modelhub-pool-<pool>}`，**不填 `uid`** |
| `csi` | `readOnly: true`，`volumeHandle` 按模板渲染，原样复制 `fsType`、`volumeAttributes`、`nodePublishSecretRef`、`nodeStageSecretRef` |
| `nfs` | `readOnly: true`，复制 `server` 与 `path` |
| 标签 | `modelhub.scclabs.dev/managed=true`、`modelhub.scclabs.dev/pool=<pool>`、`modelhub.scclabs.dev/namespace=<ns>` |
| `ownerReferences` | 指向 `ClusterModelPool`（`BlockOwnerDeletion: false`，作为兜底；实际清理由 Finalizer 顺序执行） |

**Shadow PVC**：

| 字段 | 取值 |
|---|---|
| `accessModes` | `[ReadOnlyMany]` |
| `storageClassName` | 以 `*string` **显式设置**（不可为 nil，防止被集群 DefaultStorageClass 准入插件篡改） |
| `volumeName` | 对应 Shadow PV 名称 |
| `resources.requests.storage` | `pool.Spec.Capacity` |
| 标签与 `ownerReferences` | 与 Shadow PV 一致 |

### 6.3 `ClusterModelPoolReconciler` 协调逻辑

- **Watch 范围**：`ClusterModelPool`；`Namespace`（仅在 labels 或 `DeletionTimestamp` 变化时入队全部 Pool）；带 `modelhub.scclabs.dev/managed=true` 标签的 PV 和 PVC（按 `pool` 标签映射回 Pool）；`ClusterModel`（按 `spec.poolRef` 字段索引映射回 Pool，用于删除解阻）。
- **每次协调步骤**：
  1. **计算期望集合**：列出匹配 `namespaceSelector` 的 Namespace，排除系统列表及 `DeletionTimestamp != nil` 的 Namespace。
  2. **期望集合内的每个 Namespace**：
     - 创建或修正 PV 和 PVC。`mountOptions`、标签发生漂移时自动 Patch；不可变字段（`PersistentVolumeSource`）冲突时不强行重建，记录 Error 并将其纳入 `FailedNamespaces` 与 Event。
     - **同名非托管 PVC 冲突**：通过 `IsAlreadyExists` 或标签校验发现存在无 `managed=true` 标签的同名对象时，不接管、不覆盖，记录 Event 并放入 `FailedNamespaces`。
     - **`Released` 状态自愈**：PV 的 `claimRef.uid` 非空且与当前 PVC 的 UID 不一致（或 PVC 被删待重建）时，仅清空 `claimRef.uid` 和 `claimRef.resourceVersion`，保留 `namespace`/`name` 防止其他 PVC 抢绑。
  3. **孤儿回收**：对于不再匹配期望集合的 Namespace，先删除其托管 PVC（利用 `kubernetes.io/pvc-protection` 等待在运行 Pod 退出）；PVC 彻底消失后，删除对应的 `Released` / `Available` 托管 PV。Namespace 被删除后残留的 `Released` PV 同样由此路径自动清理。
  4. **Pool 删除（Finalizer `modelhub.scclabs.dev/pool-protection`）**：
     - 若仍有 `ClusterModel` 通过 `spec.poolRef` 引用该 Pool，设置 `DeletionBlocked=True`（Reason: `ModelsReferencePool`）并等待（不依赖 Validating Webhook 拦截 Delete，避免 Webhook 不可用时死锁删除）；
     - 否则先删全部托管 PVC，待在用 PVC 全部释放后再删全部 PV，最后移除 Finalizer。
  5. **更新 Status**：`observedGeneration`、`projectedNamespaces`、`failedNamespaces`（最多 20 个）、`Conditions`（`Ready` / `Degraded` / `DeletionBlocked`）。

### 6.4 `ClusterModelReconciler` 协调逻辑

- 校验 `spec.poolRef` 指向的 `ClusterModelPool` 存在、`purpose == Public` 且未被删除，更新 `PoolResolved` Condition。
- 若 `spec.artifactType != FullWeight`，校验 `spec.baseModelRef` 指向的 `ClusterModel` 存在、为 `FullWeight` 类型且目标版本处于可挂载状态（`Ready` 或 `Deprecated`），更新 `BaseModelResolved` Condition（`FullWeight` 模型该 Condition 置为 `True` / `NotApplicable`）。
- 统计 `Ready` 与 `Deprecated` 版本数写入 `status.readyVersions`，综合计算 `Ready` Condition。
- **不直接挂载或访问存储文件系统**，目录存在性与完整性由 `modelhub-publish` 负责。

### 6.5 运行时配置

- **高可用**：2 副本运行，开启 `--leader-elect`；所有副本同时对外提供 Webhook 服务，配置 PDB（`minAvailable: 1`）与可选 `priorityClassName`。
- **缓存裁剪**：Manager 通过 `cache.Options.ByObject` 仅缓存带 `modelhub.scclabs.dev/managed=true` 标签的 PV 和 PVC（`APIReader` 绕过缓存用于排查），Namespace 全量缓存。
- **启动参数**：`--excluded-namespaces`（默认 `kube-system,kube-public,kube-node-lease`，Helm Chart 自动追加 Release Namespace）。

---

## 7. Webhook 实现细则

### 7.1 Pod `MutatingWebhookConfiguration`

```yaml
webhooks:
  - name: pod-mutator.modelhub.scclabs.dev
    rules:
      - operations: ["CREATE"]
        apiGroups: [""]
        apiVersions: ["v1"]
        resources: ["pods"]
    matchConditions:
      - name: has-mounts-annotation
        expression: >-
          has(object.metadata.annotations) &&
          'modelhub.scclabs.dev/mounts' in object.metadata.annotations
    namespaceSelector:
      matchExpressions:
        - key: kubernetes.io/metadata.name
          operator: NotIn
          values: [kube-system, kube-public, kube-node-lease, modelhub-system]
    failurePolicy: Fail          # 仅影响携带 modelhub.scclabs.dev/mounts 注解的 Pod
    sideEffects: None
    timeoutSeconds: 5
    reinvocationPolicy: Never
    admissionReviewVersions: ["v1"]
```

### 7.2 Pod 注入流程（`internal/webhook/v1/pod_webhook.go`）

1. 若 `modelhub.scclabs.dev/injected == "true"`，直接放行。
2. **统一使用 `req.Namespace`**：使用 `generateName` 创建的 Pod 在准入期 `pod.Namespace` 可能为空。
3. **解析与逐项校验**：
   - 解析 `modelhub.scclabs.dev/mounts` JSON 数组（允许上限如 64 条，禁止未知字段）；
   - `pool` 与 `name` 必须二选一；首期拒绝 `kind: Model` 或 `purpose != Public` 的池；
   - **按模型挂载**：`ClusterModel` 必须存在；版本解析为 `version` 或回退 `defaultVersion`（禁用 `current`，两者皆空拒绝）；版本状态必须是 `Ready` 或 `Deprecated`（`Deprecated` 返回 Admission Warning；`unsafeSerialization == true` 返回安全告警 Warning）；
   - **LoRA/Draft 基座一致性校验**：若同 Pod 同时挂载了 `LoRAAdapter`/`DraftModel` 模型和 `FullWeight` 模型，检查 `baseModelRef` 与所挂载基座的名称及版本是否一致；若仅挂载了 LoRA 而未在请求中挂载其基座模型，且基座是不同模型，返回清晰提示或校验（具体由 `infersvc` 或调用方按需叠加基座请求）；若同 Pod 显式同时挂载了同一基座的不同版本则直接拒绝；
   - **整池挂载**：Pool 必须存在且为 `Public`；`"*"` 展开为当前 Namespace 所有匹配的公共池，依次挂在 `<mountPath>/<pool>`；
   - **Namespace 匹配**：当前 Namespace 必须满足所需 Pool 的 `namespaceSelector` 且不在排除列表，否则拒绝并写明原因；
   - **Shadow PVC 未就绪直接放行**：Pod 停在 `Pending`，等池控制器完成投影后由调度器自动调度。
4. **校验 `mountPath` 与冲突**：
   - 绝对路径、`path.Clean(p) == p`，不含 `\x00`、`\`、`:`；
   - 禁止挂载到系统目录：`/`、`/bin`、`/sbin`、`/usr`、`/etc`、`/lib`、`/lib64`、`/proc`、`/sys`、`/dev`、`/run`、`/var/run`；
   - Pod 请求之间以及与目标容器现有 `volumeMounts` 之间，不允许路径相同或互相嵌套；
   - 同名模型重复请求、环境变量名冲突、`containerNames` 指定了不存在的容器、或 Pod 中已存在同名但不同 PVC 的 Volume，一律拒绝。
5. **注入**：
   - 每个 Pool 仅注入 1 个 `Volume`（`modelhub-pool-<pool>`，引用 `modelhub-pool-<pool>` PVC，`readOnly: true`）；
   - 为目标容器（默认全部 `spec.containers`，`initContainers` 仅显式列出时注入）添加只读 `VolumeMount` 与环境变量；
   - 写入 `modelhub.scclabs.dev/injected` 与 `modelhub.scclabs.dev/resolved`。

### 7.3 CRD Validating Webhook

- **`ClusterModelPool`**：首期拒绝 `purpose == TenantManaged`；校验 `namespaceSelector` 语法有效；校验 `volumeHandleTemplate` 仅使用 `{pool}` 和 `{namespace}` 占位符；校验 `capacity > 0`。
- **`ClusterModel`**：创建/更新时校验 `poolRef` 存在且为 `Public`（未删除）；若指定 `baseModelRef`，校验目标 `ClusterModel` 存在且为 `FullWeight`、目标版本存在；**处于 `Ready` 状态的版本不允许直接删除或退回 `Preparing`**（如需下线必须先置为 `Deprecated`）。

### 7.4 为什么不在 Webhook 中创建资源

与 `datadock` 一致：在准入阶段创建 PV/PVC 会引入持久化副作用，需要处理 `dryRun` 请求，显著拉长 API Server 准入延迟，且多副本 Webhook 并发时容易发生竞争。未就绪的 Shadow PVC 会让 Pod 保持在 `Pending` 并随控制器投影完成自动恢复调度，把副作用留给控制器异步收敛更稳健。

---

## 8. 安全模型与 RBAC

### 8.1 纵深防御层次

| 层次 | 措施 | 是否必需 |
|---|---|---|
| 存储后端 | NFS export 设为 `ro`，或使用只读凭证（JuiceFS/CephFS） | **必需** |
| 目录布局 | Shadow PV 根目录只指向 `published/`（隔离 `staging/` 与 `blobs/`） | **必需** |
| Pod 安全 | 租户 Namespace 启用 PSA `baseline` 或 `restricted`（禁止特权容器重挂读写） | **必需** |
| PV/PVC | `Retain`、`ReadOnlyMany`、CSI/NFS `readOnly: true`、`mountOptions` 追加 `ro` | 默认开启 |
| Pod 挂载 | Volume 与 VolumeMount 均设为 `readOnly: true` | 默认开启 |
| 托管对象保护 | `ValidatingAdmissionPolicy` 保护托管 PV/PVC 与保留 PVC 名称 | 默认开启 |
| 模型文件校验 | `modelmeta` 拦截符号链接逃逸，默认禁止 Pickle（`.bin`/`.pt`）权重发布 | 默认开启 |

### 8.2 `ValidatingAdmissionPolicy`（随 Helm Chart 部署）

- **规则 1（保护托管对象）**：针对带有 `modelhub.scclabs.dev/managed=true` 标签的 PV 和 PVC，其 `UPDATE` 与 `DELETE` 操作仅允许以下主体发起：
  - `modelhub` 控制器的 ServiceAccount；
  - `system:serviceaccount:kube-system:*`（`pvc-protection-controller`、`persistent-volume-binder`、`namespace-controller`、`generic-garbage-collector`）；
  - `system:kube-controller-manager`；
  - `admissionPolicy.exemptGroups` 中的管理员组（默认 `system:masters`）。
- **规则 2（防止抢注名称）**：`CREATE` 名称以 `modelhub-pool-` 开头的 PVC，仅允许 `modelhub` 控制器的 ServiceAccount 发起。

### 8.3 RBAC 设计

- `modelhub-manager`：控制器使用。读写 `ClusterModelPool`、`ClusterModel` 及其 status/finalizers；增删改查托管 PV/PVC；读取 `Namespace`；创建 `Event`。
- `modelhub-model-viewer`：只读查看 `ClusterModelPool` 与 `ClusterModel`（`get/list/watch`）。因属集群级资源，需通过 `ClusterRoleBinding` 授权（Helm 提供 `rbac.modelViewer.bindAuthenticated` 开关，也可打上 `workspace.scclabs.dev/aggregate-to-member: view` 标签自动聚合进租户只读角色）。
- `modelhub-admin`：供平台管理员、发布 Job 及控制台后端增删改查 `ClusterModelPool` 与 `ClusterModel`。

---

## 9. 全闪共享存储驱动兼容性与大模型性能考量

### 9.1 存储驱动兼容性矩阵

> 带「待实测」标记的条目需要在目标环境完成 `e2e` 验证后更新。

| 后端 | 首期接入方式 | `volumeHandle` | 大模型场景注意事项 |
|---|---|---|---|
| 标准 NFS / VAST NFS / GPFS CES NFS | `source.nfs`（in-tree NFS PV） | 不适用 | 节点需安装 NFS 客户端；内核复用同一 export 连接，无每租户额外挂载进程；建议在 `mountOptions` 配置 `nconnect=8,rsize=1048576` 提升单节点读大权重吞吐 |
| `csi-driver-nfs` | `source.csi` | 模板可用 | 通过 `volumeAttributes` 传 `server`/`share`，同样可配置 `nconnect` 等挂载参数 |
| CephFS CSI（静态卷） | `source.csi` | 模板可用 | 需 `staticVolume: "true"` 与 `rootPath` 指向 `published/`；优先使用 kernel ceph 驱动；若用 `ceph-fuse`，每个 PV/Namespace 会产生一个进程 |
| JuiceFS CSI（静态卷） | `source.csi` | 模板可用 | **按 Namespace 区分 `volumeHandle` 后，同一节点上每个租户 Namespace 会启动独立 mount pod 与缓存**；在百 GB 级模型并发读取时需提前评估节点内存与本地缓存盘配额，待实测 mount pod 共享配置 |
| IBM Spectrum Scale (GPFS) CSI | 首期改用 CES NFS | 有固定语义（`0;2;<clusterId>;<fsUid>;;;<path>`） | 首期不直接走 GPFS CSI，二期评估 |
| AWS FSx for Lustre CSI | 首期不支持 | 固定为文件系统 ID | 二期评估 |
| 其他 Lustre / WEKA / VAST CSI | 待实测 | 待实测 | 需验证同一节点多 PV 只读挂载同一目录树的行为 |

### 9.2 大模型并发加载性能边界

- **多副本扩容带宽核算**：全闪共享存储虽消除了中间拷贝，但非无限带宽。以 671B（~700 GB）模型并发扩容 16 个推理节点为例，瞬时聚合读流量约 11.2 TB。平台规划存储池时需保证全闪网络上联与客户端 `nconnect`/并发度匹配扩容 SLA。
- **整池挂载与元数据扫描**：在 `devbox` 使用整池挂载时，由于只暴露 `published/` 目录，避免在根目录下堆放大量零散小文件或未经归并的 checkpoint 碎片，防止目录遍历卡顿。

---

## 10. 与平台其他组件的协作

| 组件 | 集成方式 | 代码侵入度 |
|---|---|---|
| `workspace`（租户管理） | 保留现有租户 Namespace 标签（如 `workspace.scclabs.dev/enabled: "true"` 或 `workspace.scclabs.dev/name`），与 Pool `namespaceSelector` 对齐，并配置 PSA 标签 | 零修改 |
| `devbox` | CRD 中增加 `models` 字段，默认生成整池挂载 `{"pool": "*", "mountPath": "/models"}` 写入 Pod Annotation | 约 20 行，无跨仓 Go 依赖 |
| `trainjob` | CRD 中增加 `models []{name, version, mountPath}` 字段，写入 Pod Annotation（强制固定 `version`） | 约 20 行，无跨仓 Go 依赖 |
| `infersvc` | 通过 Pod Annotation 声明基座 + LoRA 挂载；控制面可按需引入轻量 `github.com/scclabs/modelhub/api` 读取 `ClusterModel` 的 `servingProfile`（`recommendedEngine`、`recommendedTensorParallel`、`minVRAMGiB`、`requiresTrustRemoteCode`）与 `loraSpec` 做资源调度与兼容校验 | Annotation 约 20 行；可选引入轻量 `api/` 模块 |
| `kubeport`（控制台） | 通过 K8s API 读取 `ClusterModel` 与 `ClusterModelPool` 展示模型广场、参数规模、推荐引擎与版本列表 | 标准 CRD CRUD |

---

## 11. Helm Chart 与发布

### 11.1 `charts/modelhub/values.yaml` 草案

```yaml
replicaCount: 2

image:
  repository: ghcr.io/scclabs/modelhub
  pullPolicy: IfNotPresent
  tag: ""                         # 默认使用 Chart appVersion

crds:
  install: true
  keep: true                      # 设置 helm.sh/resource-policy: keep，卸载时保留 CRD 与资源

webhook:
  port: 9443
  timeoutSeconds: 5
  certManager:
    enabled: false                # false 时使用内置 open-policy-agent/cert-controller 自签轮换并注入 caBundle

systemExcludedNamespaces:         # Release 所在 Namespace 会自动追加
  - kube-system
  - kube-public
  - kube-node-lease

admissionPolicy:
  enabled: true                   # 部署第 8 节中的 ValidatingAdmissionPolicy（K8s >= 1.30）
  exemptGroups:
    - system:masters

rbac:
  modelViewer:
    bindAuthenticated: false

metrics:
  enabled: false                  # :8443 HTTPS + authn/authz
  port: 8443

priorityClassName: ""
pdb:
  enabled: true
  minAvailable: 1

resources:
  requests: { cpu: 100m, memory: 128Mi }
  limits:   { cpu: 500m, memory: 256Mi }
```

### 11.2 关键构建与发布约定

- **证书方案**：默认使用 `open-policy-agent/cert-controller` 自动签发并轮换证书至 `<release>-webhook-cert` Secret，并注入 `MutatingWebhookConfiguration` 与 `ValidatingWebhookConfiguration` 的 `caBundle`；证书未就绪前 `/readyz` 不通过。也支持切换为 `cert-manager`。
- **不在 Chart 中内嵌 Pool CR**：CRD 与 CR 同批安装会导致 Helm 无法映射未注册 Kind，且池创建时 Webhook 尚未就绪；`ClusterModelPool` 在 Chart 安装完成后通过 `kubectl apply` 或 GitOps 部署。
- **单镜像交付**：`Dockerfile` 基于 `gcr.io/distroless/static:nonroot` 同时打包 `/manager` 与 `/modelhub-publish` 静态二进制；GitHub Release 发布 Tag 时构建多架构镜像与同版本 OCI Chart `oci://ghcr.io/scclabs/charts/modelhub`。

---

## 12. 可观测性

- **Prometheus 指标**（首期暴露 `controller-runtime` 内置指标；以下自定义指标列入后续迭代）：
  - `modelhub_pool_projected_namespaces{pool}`
  - `modelhub_pool_projection_errors_total{pool,reason}`
  - `modelhub_webhook_requests_total{result}`
  - `modelhub_webhook_denied_total{reason}`
  - `modelhub_webhook_duration_seconds`
- **Event**：在 `ClusterModelPool` 上记录投影失败（`ProjectionFailed`）与删除阻塞（`ModelsReferencePool` / `ClaimsInUse`）；Webhook 拒绝时返回包含模型名、版本、Namespace 与原因的明确报错。
- **Status Conditions**：`ClusterModelPool` 报告 `Ready`、`Degraded`、`DeletionBlocked`；`ClusterModel` 报告 `PoolResolved`、`BaseModelResolved`、`Ready`。
- **日志规范**：遵循 Kubernetes 日志风格（首字母大写、结尾不加句号、明确资源类型、键值对成对平衡）。

---

## 13. 测试策略

| 层次 | 范围 | 说明 |
|---|---|---|
| **单元测试** | `naming`（长度截断与环境变量名）、`selection`、`projector`（PV/PVC 对象与 `mountOptions`）、`mounts`（JSON 解析、路径规范与重叠检测）、`modelmeta`（safetensors/config/adapter 解析与安全拦截）、`publish`（`staging → published` 原子发布、硬链接去重与软链维护） | 表驱动测试 |
| **`envtest`** | CRD CEL 规则（名称长度、不可变字段、`baseModelRef` 与 `artifactType` 联动、`current` 保留字、`defaultVersion` 校验）、控制器生成的 Shadow PV/PVC 对象结构与 `Released` 自愈、Pod 与 CRD Webhook 注入和拒绝逻辑 | 注意：`envtest` **不运行** `kube-controller-manager`，不会自动绑定 PV 或触发 `pvc-protection`/Namespace GC，相关状态需在测试中显式构造 |
| **`e2e`（真实集群）** | `hack/e2e/run.sh`：在真实集群上申请全闪测试目录，由 `modelhub-publish` 预检并发布模型，投影至带 e2e 标签的测试 Namespace 验证完整闭环 | 所有资源带 `$E2E_PREFIX` 前缀并自动清理，不影响生产租户 |

**`e2e` 必须覆盖的 8 个核心场景**：

1. **同池多模型与基座+LoRA 组合挂载**：断言 Pod 中仅注入 1 个 Volume，同时注入 2 个不同 `subPath` 的只读 `VolumeMount` 和 2 个 `MODEL_*_DIR` 环境变量，容器内均可读。
2. **整池挂载与隔离边界**：容器内可见 `<model>/<version>` 与 `current` 软链，不可见 `staging/` 与 `blobs/` 目录，执行 `touch` 写入返回只读错误。
3. **准入拒绝场景**：挂载 `Preparing` 版本、不存在的模型或版本、越权在未匹配 Namespace 中挂载、或 `LoRAAdapter` 与同 Pod 基座版本冲突时，Pod 创建被清晰拒绝。
4. **VAP 防护与 `Released` 自愈**：普通租户删除或修改 Shadow PVC、或抢先创建 `modelhub-pool-*` PVC 被 `ValidatingAdmissionPolicy` 拒绝；管理员删除 Shadow PVC 后，控制器自动清空旧 PV 的 `claimRef.uid` 并重建 PVC 重新绑定。
5. **标签移除回收**：移除 Namespace 匹配标签后，运行中 Pod 期间 PVC 停在 `Terminating`，Pod 退出后 PVC 与 PV 被自动回收。
6. **Namespace 删除回收**：删除已投影的测试 Namespace 后，残留的 `Released` PV 被控制器自动清理。
7. **Pool 删除阻塞**：仍有 `ClusterModel` 引用 Pool 时删除 Pool，报告 `DeletionBlocked` 且 Shadow PVC 保留；删除 `ClusterModel` 后 Pool、PVC、PV 一并清理。
8. **`modelhub-publish` 安全与元数据闭环**：包含软链逃逸或未授权 `.bin`/`.pt` 文件的目录被 `publish` 拦截；合规模型发布后自动生成 `ServingProfile` 与 `LoRASpec` 并置位 `Ready`。

---

## 14. 分步执行清单

### Step 1：清理旧方案与搭建多模块脚手架
- [x] 归档或清理 v0.1.0 Harbor/OCI 相关组件（`pkg/harbor`、`pkg/oci`、`pkg/puller`、`pkg/exporter`、`internal/harborwebhook`、`cmd/modelhub-exporter`、`cmd/modelhub-puller`、旧 4 个控制器与 CRD）。
- [x] 建立多模块结构：`api/go.mod`（仅依赖 `k8s.io/api` 与 `k8s.io/apimachinery`）与根 `go.mod`（`replace => ./api`）。
- [x] 更新 `Makefile`（`generate`、`manifests` + `hack/sync-chart.sh`、`test`、`test-e2e`、`lint`、`helm-lint`、`build`、`docker-build`）。

### Step 2：API 定义与生成校验
- [x] 实现 `api/v1alpha1/clustermodelpool_types.go`、`clustermodel_types.go`、`annotations.go` 及精简后的 `common_types.go`。
- [x] 运行 `make generate manifests`，并编写 `envtest` 验证全部 CEL 规则。

### Step 3：基础包、投影器与控制器
- [x] 实现 `internal/naming`、`internal/selection`、`internal/projector`、`internal/mounts` 及对应单元测试。
- [x] 实现 `ClusterModelPoolReconciler`（投影、漂移修复、`Released` 自愈、孤儿清理、Finalizer、`cache.Options.ByObject` 裁剪）与 `ClusterModelReconciler`（`PoolResolved`、`BaseModelResolved`、`Ready`）。
- [x] 重构 `cmd/main.go`（leader election、`--excluded-namespaces`、`cert-controller`/cert-manager 集成与就绪探针）。

### Step 4：Webhook 与准入策略
- [x] 实现 Pod Mutating Webhook（`internal/webhook/v1/pod_webhook.go`）。
- [x] 实现 `ClusterModelPool` 与 `ClusterModel` Validating Webhook（`internal/webhook/v1alpha1/`）。
- [x] 在 Chart 中配置 `ValidatingAdmissionPolicy`（保护托管 PV/PVC 与 `modelhub-pool-*` 保留前缀）。

### Step 5：模型发布工具 `cmd/modelhub-publish`
- [x] 将 `pkg/modelmeta` 迁入 `internal/modelmeta`，将 `pkg/exporter/hub_client.go` 重构为 `internal/hub`。
- [x] 实现 `internal/publish` 与 `cmd/modelhub-publish`（`download`、`inspect`、`publish`、`set-default`、`deprecate`，支持可选 `--dedup` 硬链接去重与 CR 元数据自动回填）。

### Step 6：测试体系
- [x] 完成单元测试与 `envtest` 集成测试并接入 CI。
- [ ] 编写并跑通 `hack/e2e/run.sh` 覆盖第 13 节 8 个真实集群场景。

### Step 7：Helm Chart、CI/CD 与样例
- [x] 完善 `charts/modelhub/` 与 `Dockerfile`（单镜像同时包含 `/manager` 和 `/modelhub-publish`），通过 `make lint helm-lint`。
- [x] 更新 `.github/workflows/ci.yml` 与 `release.yml`（构建多架构镜像与 OCI Helm Chart）。
- [x] 更新 `README.md` 与 `config/samples/`（NFS Pool、CSI Pool、FullWeight/LoRA `ClusterModel`、`devbox`/`trainjob`/`infersvc` 示例）。

---

## 15. 验收样例

```yaml
# 1a. 公共模型存储池（NFS，指向 published/ 目录）
apiVersion: modelhub.scclabs.dev/v1alpha1
kind: ClusterModelPool
metadata:
  name: public-models
spec:
  displayName: "平台全闪公共模型池"
  capacity: 200Ti
  namespaceSelector:
    matchLabels:
      workspace.scclabs.dev/enabled: "true"
  mountOptions:
    - nconnect=8
    - rsize=1048576
  source:
    nfs:
      server: 10.0.0.10
      path: /allflash/modelhub/public/published
---
# 1b. JuiceFS / CephFS CSI 存储池示例
apiVersion: modelhub.scclabs.dev/v1alpha1
kind: ClusterModelPool
metadata:
  name: public-models-jfs
spec:
  capacity: 200Ti
  namespaceSelector:
    matchLabels:
      workspace.scclabs.dev/enabled: "true"
  source:
    csi:
      driver: csi.juicefs.com
      volumeHandleTemplate: "modelhub-{pool}-{namespace}"
      volumeAttributes:
        subdir: /allflash/modelhub/public/published
      nodePublishSecretRef:
        name: juicefs-public-readonly
        namespace: modelhub-system
---
# 2a. 公共基座模型（由 modelhub-publish 在发布完成后自动回填 ServingProfile 并置为 Ready）
apiVersion: modelhub.scclabs.dev/v1alpha1
kind: ClusterModel
metadata:
  name: qwen3-32b-instruct
spec:
  displayName: "Qwen3-32B-Instruct (BF16)"
  category: LLM
  poolRef: public-models
  artifactType: FullWeight
  defaultVersion: v1
  versions:
    - version: v1
      state: Ready
      digest: "sha256:4b227777d4dd1fc61c6f884f48641d02b4d121d3fd328cb08b5531fcacdabf8a"
      size: 61.4GiB
      fileCount: 21
      shardCount: 16
      servingProfile:
        architecture: Qwen3ForCausalLM
        parameterSize: "32B"
        precision: BF16
        serializationFormat: safetensors
        minVRAMGiB: 71
        maxPositionEmbeddings: 32768
        hasChatTemplate: true
        recommendedEngine: vllm
        recommendedTensorParallel: 2
---
# 2b. 公共 LoRA 适配器（强绑定基座模型版本）
apiVersion: modelhub.scclabs.dev/v1alpha1
kind: ClusterModel
metadata:
  name: finance-qwen3-lora
spec:
  displayName: "金融投研助手 Qwen3-32B LoRA"
  category: LLM
  poolRef: public-models
  artifactType: LoRAAdapter
  baseModelRef:
    name: qwen3-32b-instruct
    version: v1
  defaultVersion: r32-v1
  versions:
    - version: r32-v1
      state: Ready
      size: 512MiB
      fileCount: 2
      shardCount: 1
      loraSpec:
        rank: 32
        alpha: 64
        targetModules: ["q_proj", "k_proj", "v_proj", "o_proj"]
```

```sh
# 运维节点/导入 Job 执行下载与原子发布
modelhub-publish download --provider HuggingFace --repo-id Qwen/Qwen3-32B-Instruct \
  --out /mnt/allflash/public/staging/qwen3-32b-instruct/v1
modelhub-publish publish --root /mnt/allflash/public \
  --model qwen3-32b-instruct --version v1 --dedup --register --set-default
```

```yaml
# 3a. DevBox 整池挂载（自动展开所有匹配公共池至 /models/<pool>）
apiVersion: v1
kind: Pod
metadata:
  name: devbox-demo
  namespace: ws-demo
  annotations:
    modelhub.scclabs.dev/mounts: '[{"pool": "*", "mountPath": "/models"}]'
spec:
  containers:
    - name: dev
      image: python:3.12-slim
      command: ["sh", "-c", "ls /models/public-models/qwen3-32b-instruct/current && sleep 3600"]
---
# 3b. TrainJob 按模型固定版本挂载（保证可复现）
apiVersion: v1
kind: Pod
metadata:
  name: train-worker-0
  namespace: ws-demo
  annotations:
    modelhub.scclabs.dev/mounts: |
      [{"name": "qwen3-32b-instruct", "version": "v1", "mountPath": "/models/qwen3-32b"}]
spec:
  containers:
    - name: trainer
      image: pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime
      command: ["sh", "-c", "echo $MODEL_QWEN3_32B_INSTRUCT_DIR && ls -la /models/qwen3-32b"]
---
# 3c. InferSvc 基座 + LoRA 组合挂载（同池自动合并为单个只读 PVC Volume）
apiVersion: v1
kind: Pod
metadata:
  name: infersvc-vllm-0
  namespace: ws-demo
  annotations:
    modelhub.scclabs.dev/mounts: |
      [
        {"name": "qwen3-32b-instruct", "version": "v1", "mountPath": "/models/base"},
        {"name": "finance-qwen3-lora", "version": "r32-v1", "mountPath": "/models/lora-finance"}
      ]
spec:
  containers:
    - name: vllm
      image: vllm/vllm-openai:v0.8.5
      args:
        - "--model=$(MODEL_QWEN3_32B_INSTRUCT_DIR)"
        - "--enable-lora"
        - "--lora-modules=finance=$(MODEL_FINANCE_QWEN3_LORA_DIR)"
        - "--tensor-parallel-size=2"
```

---

## 16. 二期规划：租户私有模型、训练归档与冷热分层

### 16.1 核心原则

- **按模型版本投影保证隔离**：公共模型可以按池投影；租户私有或跨租户共享的模型绝不能让对方看见整个租户根目录，必须由控制器按模型版本投影（PV 根目录直接指向 `tenants/<ns>/published/<model>/<version>`）。
- **租户永远不能指定后端路径、Server 或 Secret**：托管存储模式下路径由控制器严格推导，禁止租户通过手填路径越权访问其他租户权重。
- **挂载契约显式区分 `kind`**：使用租户模型时必须显式写入 `"kind": "Model"`，绝不隐式回退查找，防止同名私有模型冒充公共基座。

### 16.2 API 草案（二期）

```yaml
# 1. 租户私有模型（Namespaced）
apiVersion: modelhub.scclabs.dev/v1alpha1
kind: Model
metadata:
  name: my-sft-qwen3
  namespace: ws-alpha
spec:
  artifactType: FullWeight
  baseModelRef:                        # 若为 LoRAAdapter，可引用 ClusterModel 或本/授权 Namespace Model
    kind: ClusterModel
    name: qwen3-32b-instruct
    version: v1
  storage:                             # 二选一
    managed:
      poolRef: tenant-allflash         # purpose: TenantManaged 的 ClusterModelPool
    # pvcRef:                          # 自带存储：仅限本 Namespace 内已有 PVC
    #   name: team-checkpoints
    #   subPath: models/my-sft-qwen3
  versions:
    - version: step-2000
      state: Sealed                    # Uploading -> Sealed -> Deprecated -> Archived
---
# 2. 跨 Namespace 授权共享（参考 Gateway API ReferenceGrant）
apiVersion: modelhub.scclabs.dev/v1alpha1
kind: ModelGrant
metadata:
  name: share-sft-to-ws-beta
  namespace: ws-alpha
spec:
  models: ["my-sft-qwen3"]
  to:
    - namespace: ws-beta
---
# 3. 声明式模型发布/归档任务（替代原 Harbor ModelExport）
apiVersion: modelhub.scclabs.dev/v1alpha1
kind: ModelPublishJob
metadata:
  name: publish-step-2000
  namespace: ws-alpha
spec:
  targetModel: my-sft-qwen3
  version: step-2000
  source:
    pvcSource:                         # 从训练任务/DevBox PVC 导入；若与托管池在同一全闪集群，优先走同盘硬链接/reflink 零拷贝
      claimName: train-checkpoints
      subPath: task-98a7c1/run-01/global_step_2000
    # externalHubSource: ...           # 或从 HuggingFace/ModelScope 导入
  lineage:
    sourceType: TrainTask
    trainTaskRef:
      name: grpo-finance-run04
      taskID: task-98a7c1
      runID: run-01
      globalStep: 2000
```

**二期挂载方式**：

```json
{"kind": "Model", "name": "my-sft-qwen3", "version": "step-2000", "mountPath": "/models/sft"}
{"kind": "Model", "namespace": "ws-alpha", "name": "my-sft-qwen3", "version": "step-2000", "mountPath": "/models/sft"}
```

### 16.3 租户模型生命周期

1. **上传 / 导入（`Uploading`）**：
   - 手工上传：控制器在所有方 Namespace 投影临时**可写** PVC 指向 `tenants/<ns>/staging/<model>/<version>` 供 `devbox` 写入；
   - 训练/外部归档：创建 `ModelPublishJob` 调度纯 CPU Job，若训练 PVC 与托管池位于同一全闪文件系统池则采用同盘 `hardlink` / `reflink` 实现秒级零拷贝，否则并发拷贝至 `staging/`。
2. **封版（`Sealed`）**：`modelhub-publish` 执行 `modelmeta` 安全校验与元数据提取，回收临时可写 PVC，原子 `rename` 到 `tenants/<ns>/published/<model>/<version>`。此后内容完全只读不可变。
3. **消费**：所有方挂载可复用其租户托管池 PVC；被 `ModelGrant` 授权的其他 Namespace 挂载时，控制器在目标 Namespace **按模型版本**投影只读 Shadow PV/PVC。
4. **撤销授权与晋升**：撤销 `ModelGrant` 后运行中 Pod 受 `pvc-protection` 保护不受影响，新 Pod 被拒绝，旧 Pod 退出后自动回收跨区 PV/PVC；申请成为平台公共模型可通过 `ModelPromotion` 审批后发布进公共池生成 `ClusterModel`。

### 16.4 冷热分层、跨集群同步与配额

- **全闪热层 + S3 冷归档 / 跨集群同步（不回退 Harbor）**：
  - 全闪存储单位容量成本较高。当版本超过冷热阈值进入 `Archived` 时，后台任务使用高并发多线程 S3 客户端（如 multipart 分片直传）将其归档至对象存储并写入 `archiveURI`，随后释放全闪空间；当消费方重新引用已归档版本时，Pod 注入阶段可配合调度拦截（如 `schedulingGates`）等待异步回捞至全闪 `published/` 完成后放行。
  - 若训练集群与在线推理集群物理隔离不共享同一套全闪，同样通过「全闪 → S3 跨区复制 → 目标集群全闪」完成按阶段过滤的跨集群同步，避免再引入 Harbor Registry 单文件串行 PATCH 瓶颈。
- **配额与 RBAC**：
  - 使用 Kubernetes `ResourceQuota` 限制对象数（如 `count/models.modelhub.scclabs.dev`）；容量通过 `TenantManaged` 池绑定的存储目录配额驱动（CephFS quota xattr、JuiceFS 目录配额、GPFS fileset quota、Lustre project quota）强制约束；
  - 提供带有 `workspace.scclabs.dev/aggregate-to-member: edit|view` 标签的聚合 `ClusterRole`，使租户成员自动具备自身 Namespace 下 `Model`、`ModelGrant` 与 `ModelPublishJob` 的管理权限。

### 16.5 首期已预留的扩展点

1. `MountRequest` 中已包含 `kind` 与 `pool` 字段，首期仅实现 `ClusterModel` 与整池挂载，并禁止跨 Kind 隐式回退；
2. `internal/projector` 抽象为「后端路径 → Shadow PV/PVC」，不与「按池投影」死绑，二期可直接复用做租户按模型版本投影；
3. `ClusterModelPool.spec.purpose` 已定义 `Public` 与 `TenantManaged`，首期只接受 `Public`；
4. `staging/`、`blobs/` 与 `published/` 物理分离的目录布局及 `<model>/<version>` 路径推导约定，无缝承接二期 `Sealed` 不可变模型与冷热回捞机制。
