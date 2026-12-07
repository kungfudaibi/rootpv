# RootPV 集群 E2E 测试

本目录包含已部署 RootPV 集群的功能与性能脚本，以及 Kata + QEMU、gVisor、NVIDIA、Ascend、CRI-O 的手工测试清单。
脚本通过 SSH 在控制面执行 kubectl，开发机无需保存 kubeconfig。
测试记录按运行时、存储和版本组合分别解释，不能由一个组合推导全部 runtime 支持。

CRI-O 使用 [部署指南](../../docs/user-guide/cri-o.md) 和 [完整清单](manifests/cri-o.yaml)。
[在线验收记录](results/cri-o-runc-2026-11-16.md) 记录官方 CRI-O + runc 的完整流程和 containerd 回归。
本分支不安装或依赖上游诊断补丁；CRI-O + Kata/gVisor 在独立实验分支维护。
现有 containerd 脚本不能只换 socket 后当作 CRI-O 验收，需检查 storage helper、引用与回收。
EBS PVC 按创建、重建、删除顺序串行测试；无 GPU/NPU 的环境不计硬件用例通过。

## 前提和配置

- Controller、node-agent 与具体 adapter 的就绪标签均可用。
- 原 runtime 能独立运行普通 Pod；Kata 已安装 QEMU、可用的 guest kernel 和共享文件系统。
- 测试节点能拉取镜像，或所选 CRI 后端已缓存同一测试镜像。
- 自动化脚本使用可动态供给的 Filesystem + ReadWriteOnce 块 PVC；手工 Kata 清单另用静态 local PV。
- 文件系统适合 OverlayFS upper/work；存储策略 ConfigMap 的类名配置不等于已实现的强制准入或后端验证。

普通 runc 配置：

```bash
cp tests/e2e/configs/example.env tests/e2e/configs/.ebs-cluster.env
```

Kata + QEMU 配置：

```bash
cp tests/e2e/configs/example-kata-qemu.env tests/e2e/configs/.kata-qemu.env
```

编辑连接信息、节点、镜像、StorageClass 和超时。点开头的本地 env 配置被 Git 忽略；
不得写入 SSH 密码、令牌、镜像仓库密码或 kubeconfig。

| 参数 | runc/default 示例 | Kata QEMU 示例 |
| --- | --- | --- |
| ORIGINAL_RUNTIME_CLASS | 空：使用节点默认 route | kata-qemu |
| EXPECTED_RUNTIME_CLASS | persistent-rootfs-node-default | persistent-rootfs-kata-qemu |
| EXPECTED_RUNTIME_ADAPTER | runc-v2 | kata-qemu-v2 |
| STORAGE_CLASS | 可动态供给的块存储类 | 同样需要动态块存储类 |
| TEST_IMAGE | 可执行 /bin/bash 的固定测试镜像 | 保持两轮镜像一致，符合 Strict |
| RESULTS_DIR | tests/e2e/results | artifacts/e2e/kata-qemu，避免覆盖同日其他组合 |

上表的 Kata ID 假设原 RuntimeClass 和 handler 均名为 kata-qemu；其他名称以生成 catalog 为准。

## 自动化功能测试

```bash
make e2e-functional E2E_CONFIG=tests/e2e/configs/.ebs-cluster.env
make e2e-functional E2E_CONFIG=tests/e2e/configs/.kata-qemu.env
```

每次选择一个配置运行。脚本覆盖：

- Controller、node-agent 和节点就绪；
- 未 opt-in 的默认 runtime 对照；
- 不存在的目标容器被准入拒绝；
- 动态 PVC、RuntimeClass 与 adapter 注入；
- 根目录标记在 Pod 删除重建后保留；
- 测试 Namespace/PVC 清理。

脚本中的普通 Pod 对照未填写 RuntimeClass，因此它验证节点默认 runtime。
Kata 的普通 Pod、多容器、互斥和 rootfsd 重启需要追加专项用例，不能从此脚本结果推导。

脚本只允许 rootpv-e2e- 或 rootpv-test- 前缀的 Namespace。CLEANUP=false 可保留现场，
默认会清理测试资源；不要对保留的写层启动并发写入 Pod。

## Kata 完整 YAML 手工测试

[manifests/kata-qemu.yaml](manifests/kata-qemu.yaml) 包含 Namespace、local PV、PVC、
app 和 sidecar。把模板节点与镜像替换为实际值，在目标节点创建专用目录，并先部署
包含 Kata proxy shim 的 RootPV。完整命令、预期输出和故障检查见
[Kata 使用指南](../../docs/user-guide/kata-qemu.md#完整测试-yaml-与重建验证)。

运行前确认 Kata handler 已 resolved；runtime_digest_unavailable 表示未能生成完整配置摘要，
需按 [Kata 安装要求](../../docs/user-guide/kata-qemu.md#前提与安装)排查。配置错误、socket 凭据和创建回滚
另由 `go test ./internal/node ./internal/katashim` 覆盖；socket 凭据用例仅在 Linux 上执行。

新目录首次运行的 persistent-start-count 为 1；保留 PVC，仅删除 Pod 后重新应用，
计数应变为 2，first-pod-uid 保持旧值，current-pod-uid 改变。sidecar 每轮使用新的普通根文件系统。
清单仅声明 backing PVC volume，目标容器的只读 subPath anchor 由 Webhook 注入。

local PV 为 Retain，删除 Namespace/PV 不会删除节点上的测试数据。
这份可复用清单已检查 YAML 和容器脚本语法；历史集群验证对应的精确组合和用例见
[2026-10-14 Kata 结果](results/kata-qemu-2026-10-14.md)。

## NVIDIA GPU 测试

[manifests/nvidia.yaml](manifests/nvidia.yaml) 使用静态 local PV、一个 GPU app 和未申请 GPU 的 sidecar。
替换节点和镜像后，按 [NVIDIA 指南](../../docs/user-guide/nvidia.md) 检查 GPU 可见性和持久化重建。
完整验收还应包含 CUDA 实算、GPU 重新分配、设备隔离与删除清理。CDI/legacy、驱动版本、MIG/vGPU
分别记录结果；无 MIG 硬件时明确标为未验证。现有通用功能脚本不会自动申请 GPU，不能替代此专项测试。
已完成的组合与边界见 [2026-11-08 NVIDIA 结果](results/nvidia-2026-11-08.md)。

## 性能测试与比较范围

```bash
make e2e-performance E2E_CONFIG=tests/e2e/configs/.ebs-cluster.env
```

脚本测量创建到 Running、根文件系统同步写入、删除清理的时延与吞吐量，
并先执行配置的预热，再执行正式测量。

当前性能脚本的未启用 RootPV 路径使用节点默认 runtime。设置 ORIGINAL_RUNTIME_CLASS=kata-qemu
只会影响 opt-in 路径，不能把默认 runc 与 Kata 的差异称为 Kata 的 RootPV 开销。
Kata 性能基线仍待专门验证：两条路径都须使用同一原 QEMU RuntimeClass、镜像、节点、
写入量和删除流程，并分别记录 VM/runtime 与持久存储成本。

## 结果索引

域名迁移后的检查见 [2026-10-14 本地冒烟](results/domain-migration-2026-10-14.md)。
维护结束后已在 Kubernetes v1.37.1 完成 [新域名集群冒烟](results/domain-smoke-2026-10-14.md)，
覆盖 runc 与 Kata 的启动、持久化重建、sidecar、普通 Kata、非法注解及清理。
此前 Kata 记录对应迁移前的实现。

| 组合 | 证据与范围 |
| --- | --- |
| Kubernetes v1.29 / containerd 2.1 / runc / 动态块 PVC | [功能](results/functional-2026-09-14.md)、[性能](results/performance-2026-09-14.md) |
| Kubernetes v1.34.3（厂商构建）/ containerd 2.1.1 / runc / ext4 local PV | [并发创建与删除](results/concurrency-localpv-2026-11-30.md)：17 个工作节点、单节点 8–32 并发、集群最高 256 并发 |
| 官方 containerd 多版本 / runc | [兼容性](results/compatibility-2026-09-14.md)；仅覆盖记录中的用例 |
| Kubernetes v1.37.1 / 新域名 / runc + Kata QEMU / ext4 local PVC | [迁移后冒烟](results/domain-smoke-2026-10-14.md)：启动、重建、sidecar、准入与清理；不含完整兼容性矩阵 |
| runc 恢复、互斥和升级 | [专项验证](results/special-validation-2026-09-15.md) |
| Kubernetes v1.34.3 / containerd 2.1.1 / Kata 4.2.0 Rust / QEMU 11.0.1 / ext4 local PVC | [Kata 功能](results/kata-qemu-2026-10-14.md)：重建、sidecar、互斥、rootfsd 重启、普通 Kata 与清理 |

Kata 的动态 CSI、节点/VM 故障恢复、性能、设备和其他 runtime 实现仍待验证。
发布覆盖和状态定义以 [兼容性方案](../../docs/design/04-compatibility-validation-plan.md) 为准。

2026-09-03 的历史性能样本为 1 轮预热、每路径 3 轮、每轮 64MiB 同步写入，
详情见 [原始记录](results/performance-2026-09-03.md)。这些 runc 样本不能用于说明 Kata 性能。

## gVisor 测试

[完整清单](manifests/gvisor.yaml)使用原 gvisor RuntimeClass 和双容器，源 handler 假设为 runsc，
adapter ID 为 runsc-v1。先按 [gVisor 指南](../../docs/user-guide/gvisor.md)完成原生运行时与 RootPV 安装，
替换节点、镜像和 local PV 目录后，检查计数由 1 变为 2、首次 UID 保留、sidecar 每轮为新根目录。
模板要求 ROOTPV_ADAPTER=runsc-v1，其他 handler 需同步调整。

动态 PVC 功能脚本配置可从 configs/example-gvisor.sh 复制，但该脚本的普通 Pod/性能基线仍为
节点默认 runtime；不能将 runc 与 gVisor 的差异计为 RootPV 开销。
[在线记录](results/gvisor-online-2026-10-20.md)覆盖真实 Webhook、inventory/catalog、节点 reconcile、
三代重建、独立校验拒绝和 shim 自动退出。初次 [隔离记录](results/gvisor-2026-10-20.md)使用离线准入，
保留其历史边界；[分组定位记录](results/gvisor-shim-lifecycle-2026-10-20.md)说明闲置 shim 的原因。

## Ascend 910C / 950 测试

[manifests/ascend.yaml](manifests/ascend.yaml) 包含静态 local PV、NPU app 和无设备 sidecar。
按 [Ascend 指南](../../docs/user-guide/ascend.md) 替换节点并准备原厂 runtime/plugin、兼容的 A3 镜像。
先验证普通 Pod，再检查 RootPV 路由、实际算子、重建持久化、单写互斥和清理。
资源单位以 device plugin 为准，不把两个芯片等同于同一张卡；`npu-smi` 成功也不替代计算校验。
已验证版本与未覆盖范围见 [910C 结果](results/ascend-910c-2026-11-11.md)。
更换驱动、runtime 或 plugin 后，不以版本号更高作为通过依据；重新执行同组合的普通 NPU 对照、
RootPV 计算、持久化重建、隔离与清理用例。当前记录不定义最低支持版本，也不覆盖驱动升级路径。

950 使用 [manifests/ascend-950.yaml](manifests/ascend-950.yaml)，资源键和镜像与 910C 不同。
本环境按厂商方案配置 `udma` 并重启后，普通 Pod 与 RootPV 的实际计算、三代持久化、
单写互斥及 rootfsd/containerd 重启后的计算通过，详见 [950 结果](results/ascend-950-2026-11-12.md)。
其他环境仍须先验证普通 Pod，再执行 RootPV 用例；该配置不代表所有 950 或 UMDK 版本的通用要求。
