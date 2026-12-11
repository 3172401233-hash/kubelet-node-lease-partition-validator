# kubelet-node-lease-partition-validator

纯 Python 标准库实现的 Node Lease 网络分区一致性验证器。它用确定性逻辑时钟、消息总线和有界状态存储复现“分区期间心跳不可见、旧 Lease 延迟到达、kubelet 重启换证书、多控制器时间视图不一致、驱逐与重调度交错”的事故，并提供一套安全参考协调器和独立事件审计器。

本项目不连接真实 Kubernetes、API Server、etcd、kubelet 或节点，不调用 `kubectl`，也不安装第三方依赖。所有时间都是逻辑毫秒，场景可重复运行；完整验收会生成 `artifacts/node-lease-partition-report.json` 和 `artifacts/acceptance-summary.json`。

## 要验证的结论

同一节点的状态只接受三元身份和单调代次：

- 当前 kubelet 实例：`kubelet_instance_id`，对应进程/启动实例；
- 证书身份：`certificate_fingerprint`；
- Lease 代次与续租序号：`lease_generation` + `renewal_sequence`。

安全协调器对 Lease 写入做栅栏判断：更旧的 `lease_generation` 一律拒绝；同一代次内实例或证书变化视为身份绑定冲突；同一代次的续租序号必须单调。节点状态、驱逐记录和等待 Pod 都由同一个协调器串行推进，避免多个控制器用各自缓存做最后写入。

安全策略还包含两条工作负载约束：

- 网络分区未恢复且身份未重新对账前，只记录 `HeldPartition` 驱逐意图，不发出删除；仍有心跳尝试的节点不会被错误驱逐。
- 真正需要排空时，替换 Pod 进入有界 `WaitingDrain` 队列；只有旧 Pod UID 进入 `Terminated` 后，替换 Pod 才允许 `Scheduled` → `Running`，从顺序上消除同一 workload 在两台节点同时运行。

验收指标不是口头声明，而是由场景状态和审计事件计算：

- 安全场景错误驱逐数为 `0`；
- 最大 NotReady 检测时延为 `1000ms`，Lease TTL 为 `1000ms`，验收截止线为 `2 * TTL = 2000ms`；
- 陈旧 Lease 覆盖次数为 `0`，延迟旧 Lease 被拒绝至少一次；
- 安全场景重复工作负载放置数为 `0`，无遗留等待 Pod；
- `node-b/api`、`node-c/metrics` 每 250ms 探针全部成功；
- Lease、节点状态、驱逐记录、等待 Pod、Pod 和事件环均有条目数与估算字节数上限；
- 故意不做身份栅栏和排空屏障的朴素控制器稳定复现 1 次错误驱逐、1 次陈旧身份覆盖、1 次旧实例假健康、1 段双节点重叠和 1 次排空顺序违规。

本机执行 `./run_checks.sh` 的结果为：`19/19` 个 unittest 通过，`42/42` 个验收闸门通过，`verdict=PASS`。

## 快速运行

环境要求 Python 3.10+；开发环境使用 Python 3.14，仅使用标准库。

```bash
# 编译、16 个单元测试、41 个验收闸门，并写入 artifacts/
./run_checks.sh

# 只运行测试
python3 -m unittest discover -s tests -p 'test_*.py' -v

# 运行完整验收
python3 run_validator.py acceptance

# 运行单个确定性剧本
python3 run_validator.py run --scenario partition
python3 run_validator.py run --scenario drain
python3 run_validator.py run --scenario naive
python3 run_validator.py run --scenario pressure

# 审计导出的事件轨迹；朴素事故示例会按预期返回非零退出码
python3 run_validator.py validate-trace examples/naive-events.json

# 打印三个剧本的关键指标
python3 examples/quickstart.py

# 安装为包后也可使用模块入口
python3 -m node_lease_partition_validator acceptance
```

`acceptance` 在全部闸门通过时返回 `0`，否则返回 `1`。`validate-trace` 发现严重不变量违例时返回 `1`，因此上面的朴素示例命令在 shell 中返回非零是预期行为。

## 目录结构

```text
node_lease_partition_validator/
  config.py        # 逻辑时间、SLO 倍数和各类内存硬上限
  bounded.py       # 有界 key/value 存储、字节记账、容量拒绝和事件环
  models.py        # NodeIdentity、Lease、NodeState、Pod、Eviction、WaitingPod、TraceEvent
  network.py       # 确定性消息总线和分区区间
  controllers.py   # 不同滞后时间视图的控制器判断采样
  auditor.py       # 纯事件审计器：陈旧覆盖、错误驱逐、双实例、排空顺序、慢检测
  coordinator.py   # 安全 FencedNodeCoordinator：身份栅栏、状态机、驱逐和排空屏障
  naive.py         # 朴素 last-write-wins 控制器，用于复现题面事故
  scenario.py      # partition_recovery、ordered_drain、memory_pressure 三个剧本
  acceptance.py    # 41 个闸门、JSON 报告和 acceptance-summary
  cli.py           # acceptance/run/validate-trace/pressure 命令
  __main__.py      # python -m 入口
run_validator.py   # 仓库根目录 CLI 包装
tests/             # 19 个 unittest
examples/
  naive-events.json # 可直接审计的朴素事故事件轨迹
  quickstart.py     # 三个核心剧本的最小 API 示例
run_checks.sh      # compileall + unittest + acceptance
pyproject.toml
```

## 剧本一：分区恢复与陈旧 Lease 回放

`run_partition_recovery()` 使用 `Lease TTL=1000ms`、tick=`50ms`、续租间隔=`250ms`。

| 逻辑时间 | 事件 | 安全协调器结果 |
| --- | --- | --- |
| `0ms` | `node-a` 以 K1/`cert-a-old`/generation 100 注册，`web-a-uid-1` 在节点运行；`node-b`、`node-c` 注册未受影响负载 | 三个节点均 Healthy |
| `250ms` | K1 第 2 次续租送达，最后可见心跳时间为 250ms | Lease 新鲜 |
| `300ms` | `node-a` 与 API Server 的逻辑链路进入分区 | 节点标记 `partition_active` |
| `500–1500ms` | K1 每 250ms 产生续租，消息留在总线分区队列 | API 权威视图仍停在 250ms |
| `1250ms` | 最后可见 Lease 到达 TTL 边界 | 检测到 NotReady，时延 `1000ms`，生成 `HeldPartition` 驱逐意图但不发删除 |
| `1600ms` | 分区恢复，排队 Lease 按顺序投递；750ms 的续租使 Lease 重新新鲜 | 节点恢复 Healthy，持有的驱逐意图取消 |
| `1650ms` | kubelet 重启为 K2，使用 `cert-a-new` | 记录重启身份 |
| `1700ms` | K2 的 generation 200 Lease 送达 | 原子替换当前身份，旧栅栏继续生效 |
| `1800ms` | 旧 K1/generation 100 的延迟回放到达 | 拒绝为 `STALE_IDENTITY`，节点仍保持 K2 新身份 |
| `0–2000ms` | `node-b/api`、`node-c/metrics` 每 250ms 探针 | 18 次探针全部成功 |

最终指标：错误驱逐 `0`、实际删除 `0`、陈旧覆盖 `0`、重复放置 `0`、等待 Pod `0`、陈旧 Lease 拒绝 `1`，最终节点身份为 K2/新证书/generation 200。

`controllers.py` 还显式采样三个控制器的缓存视图。在 `1250ms` 权威协调器到达 TTL 边界时，无滞后的 `lease-view-controller` 已判 NotReady，滞后 100ms 的 `node-status-controller` 仍看到 Healthy，滞后 250ms 的 `eviction-controller` 也仍看到 Healthy；后者到 `1500ms` 才得到 NotReady 视图。安全路径只采用协调器的版本化状态，因此这些时间视图分歧不会触发分区期间的删除。

## 剧本二：真正 NotReady 后的有序排空

`run_ordered_drain()` 验证“状态变化必须与工作负载排空一致”。

| 逻辑时间 | 事件 | 结果 |
| --- | --- | --- |
| `250ms` | `node-a` 最后一次有效 Lease；随后 kubelet 停止续租 | 最后心跳时间 250ms |
| `1250ms` | Lease 过期 | NotReady 检测时延 `1000ms`，创建 `PendingGrace` 驱逐记录 |
| `1350ms` | 宽限期结束，发出带栅栏的驱逐 | 旧 Pod `web-a-uid-1` 进入 Deleting；替换 `web-b-uid-2` 在 `node-b` 进入 WaitingDrain |
| `1600–1650ms` | kubelet 以新实例 K2 恢复，同一证书但 generation 前进到 200 | 新 Lease 被接受；已有 Pod UID 的驱逐不被身份切换取消 |
| `1800ms` | 旧 Pod UID 终止被观察到 | 驱逐完成，等待队列释放，替换 Pod Scheduled |
| `1850ms` | 新 Pod 在 `node-b` Running | 旧终止 `1800ms` 早于新运行 `1850ms`，无重叠 |
| `2000ms` | 旧 generation Lease 延迟到达 | 被栅栏拒绝 |

最终只有一次合法驱逐，`wrong_evictions=0`；等待队列峰值为 1、最终为 0；旧 Pod Terminated 在 `node-a`，新 Pod Running 在 `node-b`。

## 对照：朴素控制器如何复现事故

`run_naive_partition()` 使用相同原始事件，但控制器按消息到达顺序直接覆盖 Lease，不检查 generation、证书/实例绑定，也不等待旧容器终止。

它在 `1300ms` 因缓存视图过期驱逐仍有 `1250ms` 心跳的 `web-a-uid-1`；`1500ms` 就让替换 Pod 在 `node-b` Running，而旧 Pod 到 `1950ms` 才终止，形成 `1500–1950ms` 的双节点重叠。`1700ms` 新 K2 身份到达后，`1800ms` 的旧 Lease 回放又把节点身份覆盖回 K1/旧证书，并发布一次 Healthy 视图。

独立审计器 `audit_events()` 会从事件流中检出：

- `WRONG_EVICTION_LIVE_NODE`
- `STALE_IDENTITY_OVERWRITE`
- `STALE_INSTANCE_HEALTH`
- `DUPLICATE_WORKLOAD_PLACEMENT`
- `DRAIN_ORDER_VIOLATION`
- `SLOW_NOT_READY_DETECTION`
- `FALSE_HEALTHY_LEASE_EXPIRED`

`examples/naive-events.json` 是该对照剧本导出的 45 条事件，可直接用 CLI 审计。

## 内存上限

默认配置位于 `node_lease_partition_validator/config.py`。`BoundedStore` 同时限制条目数和保守估算字节数；安全关键存储溢出默认抛出 `CapacityExceeded`，事件环则淘汰最旧事件。

默认上限与 canonical 剧本峰值如下：

| 结构 | 默认条目上限 | 默认字节上限 | 分区剧本峰值 | 排空剧本峰值 |
| --- | ---: | ---: | ---: | ---: |
| Lease | 256 | 1 MiB | 3 条 / 706 B | 3 条 / 706 B |
| NodeState | 256 | 1 MiB | 3 条 / 804 B | 3 条 / 800 B |
| EvictionRecord | 1024 | 4 MiB | 1 条 / 462 B | 1 条 / 443 B |
| WaitingPod | 1024 | 2 MiB | 0 条 | 峰值 1 条 / 160 B |
| Pod | 1024 | 4 MiB | 3 条 / 425 B | 4 条 / 568 B |
| TraceEvent ring | 4096 | 8 MiB | 58 条 / 19,280 B | 58 条 / 19,826 B |

`run_memory_pressure()` 使用 4 条/2 KiB 等小容量配置注入超额写入：四类安全存储的第五个条目都被拒绝，100 条追踪事件只保留最后 16 条且字节峰值不超过 4096 B。这里的字节数是字符串、dataclass 和容器元数据的保守估算，用于回归口径；生产实现可把同样的计数映射到 Go `map`/`container/list`、有界 LRU、SQLite 表或带容量的消息队列，并补充 cgroup/RSS 指标。

## Python API

```python
from node_lease_partition_validator import (
    ValidatorConfig,
    audit_events,
    run_ordered_drain,
    run_partition_recovery,
    run_naive_partition,
)

partition = run_partition_recovery(ValidatorConfig())
assert partition["ok"]
assert partition["metrics"]["wrong_evictions"] == 0
assert partition["metrics"]["detection_latency_ms"] <= 2 * partition["config"]["lease_ttl_ms"]

drain = run_ordered_drain()
assert drain["metrics"]["handoff_ordered"] is True
assert drain["metrics"]["duplicate_workload_placements"] == 0

naive = run_naive_partition()
assert not naive["ok"]
assert naive["metrics"]["max_concurrent_web"] == 2

audit = audit_events(partition["trace"])
assert audit.ok
```

也可以把自己的事件轨迹整理成 `{"events": [...]}`，通过 `run_validator.py validate-trace file.json` 或 `audit_events()` 检查。

## 生产映射与边界

这个仓库是协议正确性回归器，不是可直接部署的 Kubernetes 控制器。落到真实集群时，应把模型中的 fence rank 对应到 Lease/Node 对象的 `metadata.resourceVersion` 或 etcd 修订版本，并结合 kubelet 启动 ID、客户端证书序列号/指纹和 CA 信任关系；控制器应通过同一个 API 视图和事件版本串行对账，而不是各持缓存做最后写入。

网络分区期间，API Server 无法确认节点上的 kubelet 是否仍存活；保守做法是先 Cordon/标记不确定状态，不立即删除仍可能运行的 Pod。恢复后必须先完成身份和 Lease 代次对账，再决定取消驱逐或继续排空。真正的节点故障排空应使用删除确认、容器终止事件或等价的 fencing barrier，保证旧 Pod 终止先于替换 Pod 启动。对于有状态负载，还需要把存储卷 attach/detach 和数据迁移纳入同一屏障；本模型聚焦题面要求的 Lease 身份、控制器时间视图和无重叠调度。
