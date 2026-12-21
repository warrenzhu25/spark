# 设计文档：Executor 下线（Decommission）时在 Task 内按批次重拉已迁移的 Shuffle Block

**作者：** Warren Zhu (`warrenzhu25`)  
**目标模块：** Apache Spark Core（`common/utils`、`core`）  
**实现分支：** `feat/shuffle-refetch-on-decommission`（基于 `apache/spark@master`）  
**目标代码库：** Apache Spark `master`（5.0.0-SNAPSHOT / 4.x）

---

## 1. 问题背景与动机

Apache Spark 支持优雅下线 Executor（`spark.decommission.enabled`、`spark.storage.decommission.shuffleBlocks.enabled`），用于在 Spot/抢占式实例回收或动态缩容时保全 Shuffle 数据。当一个 Executor 下线时：

1. `BlockManagerDecommissioner` 会将本地存储的 Shuffle Block 迁移到健康的 Peer Executor（或 Fallback Storage）。
2. 目标 Peer 将迁移后的新位置上报给 Driver，Driver 通过 `ShuffleStatus.updateMapOutput(mapId, newBmAddress)` 更新 `MapOutputTrackerMaster`（加上最新 `master` 中已有的 `SPARK-41469` 与 `pendingMigratedOutputs` 竞态缓冲，已完成的 Map Task 不会再被误重跑，迁移上报竞态也已妥善保留）。

**但对于「已经启动运行中的 Reduce Task」，目前仍存在一个明显缺口：**
- Reduce Task 在启动时（`BlockStoreShuffleReader.read()`）只从 `MapOutputTrackerWorker` 拉取**一次** `blocksByAddress` 位置快照。
- 如果某个上游 Executor 在 Reduce Task 拉完快照之后才完成下线并退出，该 Reduce Task 仍会继续向已经退出的旧 Executor 地址发起拉取请求。
- `NettyBlockTransferService` 探测到目标 Executor 已死并抛出 `ExecutorDeadException`，`ShuffleBlockFetcherIterator` 随即将其转为 `FailureFetchResult` -> `FetchFailedException`。
- **后果**：整个 Reduce Task 失败并触发本可避免的 **Stage 重试**，尽管这些 Shuffle Block 早已完好无损地迁移到了健康的 Peer Executor 上，且新位置也早已注册在 `MapOutputTrackerMaster` 中。

---

## 2. 目标与非目标

### 目标
- **消除可避免的 `FetchFailedException` 与 Stage 重试**：当 Reduce Task 从已下线（decommissioned）且完成迁移的 Executor 拉块失败时，在当前 Task 内自动刷新位置并重拉。
- **按批次处理失败（零逐块追踪状态）**：把发往已下线 Executor 的单次请求中所有未交付的块作为一个原子批次一次性处理，不再在回调里逐块累计状态。
- **复用已有的 `ShuffleBlockFetcherIterator.fallbackFetch` 机制**：复用 Push-Based Shuffle 已验证成熟的 fallback 路径，自动把迁移后的块按新位置拆分为本地（local）、同机（host-local）或远端（remote）拉取。
- **非下线故障零影响**：真实崩溃或 OOM 宕机的 Executor 依然按原有逻辑快速抛出 `FetchFailedException`。
- **安全灰度开关**：默认关闭（`spark.storage.decommission.fetchMigratedBlocks.enabled = false`）。

### 非目标与已知边界
- 不修改 `BlockManagerDecommissioner` 的迁移调度和目标选择逻辑。
- 不涉及 External Shuffle Service（ESS）场景（当 `spark.shuffle.service.enabled = true` 时自动关闭）。
- 如果 Executor 在传输中途断开且 Driver 尚未标记其下线死亡，仍会走原有 `FetchFailedException` 回退（本路径在 `NettyBlockTransferService` 捕获 `IOException` 且 Driver 确认 `isAlive = false, isDecommissioned = true` 时触发）。

---

## 3. 相较 2023 年旧原型的核心精简与改进

- **单次批量处理失败（彻底删掉逐块追踪）**：2023 年原型维护了逐块的 `failedDecommissionedBlocks` 集合，并在 `onBlockFetchFailure` 和 `onBlockFetchSuccess` 两处都调用 `handleMigratedBlock` 等待 `remainingBlocks` 归零。新版在**首次**收到 `ExecutorDeadException(isDecommissioned = true)` 时，直接原子打包 `(remainingBlocks ++ deferredBlocks)`，全部塞进最新 `master` 已有的请求级 `failedBlocks`（后续来自 `OneForOneBlockFetcher.failRemainingBlocks` 的其余 N-1 次回调自动命中 `alreadyFailed` 忽略），只投递一个 `BlockMigratedFailureResult`。
- **条件精准刷新替代全局 `incrementEpoch()`**：旧版调用 `MapOutputTrackerWorker.incrementEpoch()` 会把该 Executor 上**所有** Shuffle 的缓存全清掉，引发无关 Stage 的惊群。新版改为 `refreshMapStatuses(shuffleId, staleAddress)`，在 `fetchingLock` 锁内**仅当该 `shuffleId` 缓存中仍包含 `staleAddress` 时**才清掉这一个 `shuffleId`，同 Executor 并发的多个 Reduce Task 只会发一次 Driver RPC，且不惊动其他 Shuffle。
- **失败 `mapIndex` 合并连续区间查询**：旧版调用 `getMapSizesByExecutorId(shuffleId, 0, Int.MaxValue, ...)` 全量扫描所有 Mapper，遇到无关 Mapper 的 `MapStatus` 为 `null`（例如 AQE 倾斜拆分场景）会误抛 `MetadataFetchFailedException`。新版把失败块的唯一 `mapIndex` 排序合并为连续的 `[startIdx, endIdx)` 区间分段查询，既省开销又安全。
- **完整支持 `ShuffleBlockBatchId`**：严格按左闭右开 `[startReduceId, endReduceId)` 解析连续批次拉取的块 ID，并兼容 AQE 合并批次中间包含 0 字节空分区 gap 的情况。
- **链式下线重试上限按 `mapIndex` 计数**：通过 `migratedMapRefetchCounts` 按 `mapIndex` 计数（不受 `ShuffleBlockBatchId` 拆合影响），默认上限 `maxRetries = 3`，杜绝链式下线死循环。
- **Driver 内存有界化与 ID 复用清理**：`BlockManagerMasterEndpoint` 中改用上限 10,000 条的有界 `LinkedHashMap` 记录已下线 Executor ID，并在 `register()` 时清除复用 ID 的旧状态。
- **紧贴最新 `master` 保持极简 Diff**：移除了上游已经合入的 `TaskSetManager`（`SPARK-41469`）和 `ShuffleStatus` 相关改动。

---

## 4. 架构与分步执行流程

### 端到端执行步骤
1. **Netty I/O 线程拉取失败**：Reduce Task 通过 `NettyBlockTransferService.fetchBlocks` 向 Executor A 拉取一批 Shuffle Block 时，因 Executor A 已完成下线退出而抛出 `IOException`。
2. **向 Driver 查询存活与下线状态**：`NettyBlockTransferService` 向 `BlockManagerMasterEndpoint` 发送 `GetExecutorLiveness(execA)`，Driver 返回 `ExecutorLiveness(isAlive = false, isDecommissioned = true)`，于是抛出 `ExecutorDeadException(..., isDecommissioned = true)`。
3. **单次批量捕获失败请求**：`OneForOneBlockFetcher` / `RetryingBlockTransferor` 为该请求的第一个剩余块回调 `onBlockFetchFailure`。由于开启了 `fetchMigratedBlocks` 且 `e.isDecommissioned == true`，`ShuffleBlockFetcherIterator` 一次性收集 `(remainingBlocks ++ deferredBlocks)` 生成 `failedBatch: Map[String, Int]`（块名 -> 真实 `mapIndex`）及总字节数 `failedSize: Long`，清空 `remainingBlocks` 与 `deferredBlocks`，把整批块名加入请求级 `failedBlocks`，并向 `results` 队列投递**唯一一个** `BlockMigratedFailureResult(address, failedSize, failedBatch)`。
4. **自动去重后续回调**：底层循环为该请求剩余 N-1 个块触发的 `onBlockFetchFailure` 回调会直接命中 `alreadyFailed`，零开销返回。
5. **Task 线程消费批量失败结果**：Reduce Task 线程在 `ShuffleBlockFetcherIterator.next()` 中取出 `BlockMigratedFailureResult`，扣减在途统计（`numBlocksInFlightPerAddress`、`bytesInFlight`、`reqsInFlight`、`numBlocksToFetch`），调用 `refetchMigratedBlocks(address, failedBlocks)`。
6. **检查链式下线重试上限**：检查每个失败 `mapIndex` 在 `migratedMapRefetchCounts` 中的次数是否达到 `maxMigratedBlockRefetchAttempts`。若超限，直接在 Task 线程同步调用 `throwFetchFailedException(...)` 回退到标准 Stage 重试。
7. **精准刷新与连续区间查询**：计算 `[startReduceId, endReduceId)`（`ShuffleBlockBatchId.endReduceId` 为 exclusive），将排序去重后的 `mapIndex` 合并成连续 `[startIdx, endIdx)` 区间，调用 `mapOutputTracker.refreshMapStatuses(shuffleId, address)`（若同 Executor 其他 Task 已刷新过则为空操作），然后仅按这些连续区间调用 `getMapSizesByExecutorId`。
8. **校验迁移结果并重拉**：
   - 过滤出 `bm != address` 且匹配目标单个 `ShuffleBlockId` 名称的块。
   - 校验所有失败块是否均已解析：对单个 `ShuffleBlockId` 要求精确命中；对 `ShuffleBlockBatchId` 要求 `[startReduceId, endReduceId)` 内至少存在一个非空子块（容忍 `convertMapStatuses` 省略的 0 字节空分区）。
   - 若**任一**失败块缺失（迁移失败或超时未迁完），直接在 Task 线程同步调用 `throwFetchFailedException(...)`。
   - 若**全部**解析成功，调用已有的 `fallbackFetch(migratedByBm.iterator)`，自动按新位置拆分为本地、同机或远端拉取请求（若开启 `doBatchFetch` 会自动重新合并批次），最终以 0 次 Stage 重试完成任务。

### 各模块改动清单
- **`common/utils/.../SparkException.scala`**：为 `ExecutorDeadException` 增加带默认值的 `isDecommissioned: Boolean = false`（保持源码兼容）。
- **`BlockManagerMessages.scala` 与 `BlockManagerMasterEndpoint.scala`**：保留原 `IsExecutorAlive`，新增 `GetExecutorLiveness(executorId)` -> `ExecutorLiveness(isAlive, isDecommissioned)`；使用上限 10,000 的有界 `LinkedHashMap` 记录已下线 Executor ID，在 `removeBlockManager` 移除 decommissioning BM 时写入，在 `register()` 时清除。
- **`NettyBlockTransferService.scala`**：捕获 `IOException` 时查询 `GetExecutorLiveness(execId)`，将 `isDecommissioned` 透传到 `ExecutorDeadException`。
- **`MapOutputTracker.scala`**：新增 `refreshMapStatuses(shuffleId, staleAddress)`（`MapOutputTrackerMaster` 为空操作，`MapOutputTrackerWorker` 在 `fetchingLock` 下条件精准失效缓存）。
- **`BlockStoreShuffleReader.scala`**：仅在 `!SHUFFLE_SERVICE_ENABLED && DECOMMISSION_ENABLED && STORAGE_DECOMMISSION_ENABLED && STORAGE_DECOMMISSION_SHUFFLE_BLOCKS_ENABLED && STORAGE_DECOMMISSION_FETCH_MIGRATED_BLOCKS_ENABLED` 时开启 `fetchMigratedBlocks`。
- **`ShuffleBlockFetcherIterator.scala`**：实现批量 `BlockMigratedFailureResult` 捕获与 Task 线程同步 `refetchMigratedBlocks`。

---

## 5. 配置项

| 配置项 | 默认值 | 可见性 | 说明 |
|---|---|---|---|
| `spark.storage.decommission.fetchMigratedBlocks.enabled` | `false` | 公开 | 开启后，当源 Executor 因下线退出时，Reduce Task 在任务内刷新位置并重拉已迁移的 Shuffle Block（需开启 shuffle decommission 且未启用 ESS）。 |
| `spark.storage.decommission.fetchMigratedBlocks.maxRetries` | `3`（`>= 1`） | 内部 | 链式 Executor 下线场景下，单个 `mapIndex` 允许在任务内重拉的最大次数，超限后回退到 `FetchFailedException`。 |

---

## 6. 验证与三模型代码审查结果

- **三模型独立审查**（Claude Opus 5.5、Claude Fable 5.2、Gemini 4 Neon）全部完成，发现的所有高优问题均已修复（`ShuffleBlockBatchId.endReduceId` 左闭右开边界与空分区 gap 处理、`mapIndex` 连续区间合并查询、按 `mapIndex` 记录重试上限、`decommissionedExecutorIds` 有界化与 ID 复用清理、Task 线程直接 `throwFetchFailedException`）。
- **单元测试全部通过（64/64）**：
  - `NettyBlockTransferServiceSuite`：验证 `GetExecutorLiveness` 请求与 `ExecutorDeadException.isDecommissioned` 在 `true` / `false` 两种场景下的透传。
  - `ShuffleBlockFetcherIteratorSuite`：覆盖批量重拉、请求部分成功+剩余批量重拉、迁移块缺失回退、链式下线触发 `maxRetries` 上限、`ShuffleBlockBatchId` 独占边界与邻居分区隔离、以及开关关闭/非下线死亡负向用例。
