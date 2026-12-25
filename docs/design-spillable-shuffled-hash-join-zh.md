# 设计文档：支持磁盘落盘的 `ShuffledHashJoinExec`（递归 Grace Hash Join + 极端倾斜 SMJ 回退）

**作者：** Warren Zhu (`warrenzhu25`)  
**目标模块：** Apache Spark SQL（`sql/catalyst`、`sql/core`）  
**实现分支：** `feat/spillable-shuffled-hash-join`（基于 `apache/spark@master`）  
**当前状态：** 原型已实现并完成验证（TPC-DS SF100、TPC-H 1TB、10GB+ 强制落盘压测均通过）

---

## 1. 背景与动机

在 Apache Spark SQL 中，`ShuffledHashJoinExec`（SHJ）不需要像 `SortMergeJoinExec`（SMJ）那样对 Join 两表都做 `O(N log N)` 排序，当其中一侧表较小时，往往能带来 1.1x–2.5x 甚至更高的性能提升。

但目前 `ShuffledHashJoinExec` 会把整个 build 侧分区一次性构建到内存哈希表（`BytesToBytesMap` / `LongHashedRelation`）中，**不支持磁盘落盘（spill）**。一旦因为统计信息过期、估算偏小或数据倾斜导致某个分区的 build 侧超过可用执行内存，Task 就会直接抛出 `SparkOutOfMemoryError` 失败。正因为这个稳定性风险，Spark 默认开启 `spark.sql.join.preferSortMergeJoin = true`，导致大量生产查询无法享受 Hash Join 的性能红利。

本设计为 `ShuffledHashJoinExec` 引入 **默认关闭、内存严格有界的磁盘落盘能力**，采用**三层递进式混合执行模型**：
1. **零开销纯内存快路径**：build 侧能装进内存时，零磁盘 I/O 直接完成探测。
2. **递归 Grace Hash Join 落盘**：内存不足时，将 build 和 probe 两侧按深度独立哈希种子重新分桶落盘。
3. **流式外部 Sort-Merge Join（SMJ）回退**：遇到单 key 极端倾斜、哈希无法拆分时，自动回退到外部归并连接，杜绝 OOM 和死循环。

---

## 2. 目标与非目标

### 目标
- **Build 侧溢出不 OOM**：在 `TaskMemoryManager` 拒绝分配内存（或触发可配的单任务内存阈值）时平滑落盘，不再报 `SparkOutOfMemoryError`。
- **完整 Join 语义对齐**：在所有 SHJ 支持的 Join 类型（`Inner`、`LeftOuter`、`RightOuter`、`FullOuter`、`LeftSemi`、`LeftAnti`、`ExistenceJoin`）、左右 build side、可空/多列 key、null-safe 等值（`<=>`）及非等值过滤条件下，结果与 `SortMergeJoinExec` 100% 一致。
- **抗极端倾斜**：面对单热 key（甚至大笛卡尔积 key 组）既不 OOM 也不无限递归。
- **安全灰度上线**：默认关闭（`spark.sql.join.shuffledHashJoin.spill.enabled = false`），关闭时对原有行为零影响。

### 非目标（一期范围）
- 暂不为落盘路径实现 Whole-Stage Codegen（开启 spill 时自动关闭 SHJ codegen，作为后续优化）。
- 不修改 `spark.sql.join.preferSortMergeJoin` 的默认值。

---

## 3. 架构与分步执行流程

每个分区任务由 `SpillableShuffledHashJoinExecutor` 按以下三个层级递进执行：

### 第一层：纯内存快路径（`depth = 0`，零磁盘 I/O）
1. **构建哈希表**：直接将 build 侧行写入 `BytesToBytesMap`。
2. **安全去重**：当 `ignoresDuplicatedKey` 为 true 时（无非等值条件的 `LeftSemi`、`LeftAnti`、`ExistenceJoin`），在写入前跳过重复 key。
3. **装得下直接探测**：如果所有 build 行都顺利写入、没有遇到内存分配失败（也未达到 `memoryThreshold`），就将其包装成 `UnsafeHashedRelation`（若为空且 `!allowsNullKey` 则直接用 `EmptyHashedRelation`），走标准 probe 路径（`buildSideOrFullOuterJoin` 或 `join`），全程零磁盘 I/O，探测迭代器耗尽后立即释放哈希表内存。

### 第二层：递归 Grace Hash Join 落盘（`depth < maxDepth`）
当 `loc.append(...)` 返回 `false`（执行内存耗尽）或 `binaryMap.getTotalMemoryConsumption >= memoryThreshold` 时触发：
1. **排空并 100% 释放哈希表内存**：遍历导出 `binaryMap` 中已写入的所有行，在 `finally` 块中彻底调用 `binaryMap.free()` 释放 100% 内存，再继续读取触发落盘的那一行以及 `buildIter` 中剩余的所有行。
2. **Build 侧按新种子分桶落盘**：用与递归深度绑定的 Murmur3 种子（`BASE_SEED + depth * 0x9e3779b9`）对非空 key 取模，将 build 行写入 `numPartitions` 个临时磁盘桶（`DiskBlockObjectWriter` + `UnsafeRowSerializer`）。若 key 含 NULL（`key.anyNull`），仅在语义需要时（`allowsNullKey = true`，即 `FullOuter`、左建表的 `LeftOuter`、右建表的 `RightOuter`）写入单独的 `nullBuildBucket`。
3. **Probe 侧按相同种子分桶落盘**：流式遍历 `streamIter`，用同一深度种子将非空 probe 行写入对应的磁盘桶；key 含 NULL 的 probe 行仅在语义需要时（`probeSideNeedsNullKeyRows = true`，即 probe 侧外连接、`LeftAnti`、`ExistenceJoin`）写入 `nullProbeBucket`。
4. **按桶懒加载回放与即时清理**：
   - 先懒打开并输出 `nullBuildBucket` 和 `nullProbeBucket` 中的未匹配行。
   - 再逐个遍历 `0` 到 `numPartitions - 1` 号桶：
     - 若 build 桶和 probe 桶都为空，直接跳过。
     - 若仅 build 桶为空：需要保留未匹配 probe 行时直接流式输出，否则立即删除 probe 桶临时文件。
     - 若仅 probe 桶为空：需要保留未匹配 build 行时直接流式输出，否则立即删除 build 桶临时文件。
     - 若两者均非空：递归调用 `executeRecursive(readBucket(probe), readBucket(build), depth + 1)`。每个桶的临时文件在读取完毕后立即删除。

### 第三层：流式外部 SMJ 回退（`depth >= maxDepth`）
用于兜底单 key 极端倾斜（无论换多少次哈希种子，热 key 始终落在同一个桶里）：
1. **不可排序 key 保护**：`JoinSelection` 可能对不可排序类型（如 `CalendarIntervalType`）选用 SHJ。回退前先检查 `keysOrderable = keyTypes.forall(RowOrdering.isOrderable)`，若不可排序则释放 `binaryMap` 并抛出清晰的 `IllegalStateException`，避免在排序器内部崩溃。
2. **先落盘释放内存、再创建外部排序器**：先把 `binaryMap`、待处理行和剩余 `buildIter` 写入一个临时磁盘桶，并 **100% 释放 `binaryMap` 内存**，之后才构造 `UnsafeExternalRowSorter`。这彻底避免了在 `binaryMap` 仍占满执行内存时创建排序器导致的二次 OOM。
3. **双侧外部排序**：分别将落盘的 build 桶和 `streamIter` 送入 `UnsafeExternalRowSorter` 做内存受限的外部排序。
4. **O(1) 堆内存流式归并（`mergeSortedIterators`）**：
   - 使用 `RowOrdering` 双指针推进 `sortedBuild` 和 `sortedStream`。
   - 遇到相等 key 时，仅把当前 key 的 build 组缓存进可落盘的 `ExternalAppendOnlyUnsafeRowArray`（阈值复用已有的 `sortMergeJoinExecBufferInMemoryThreshold` / `sortMergeJoinExecBufferSpillThreshold` 配置）。
   - 对每一条匹配的 probe 行，逐条流式产出连接结果——**绝不**把热 key 的笛卡尔积整组缓存在 JVM 堆里。
   - 使用紧凑的 `java.util.BitSet` 记录外连接下哪些 build 行已匹配（仅在 `allowsNullKey = true` 时启用）；对 `LeftSemi` / `LeftAnti` / `ExistenceJoin` 命中第一条即提前短路；当前 key 组处理完毕后补吐未匹配的 build 行并清空组缓存。

---

## 4. 计划不变量与资源安全

- **计划期与执行期配置一致**：`ShuffledHashJoinExec` 在 Driver 侧用 `@transient private lazy val spillEnabled = conf.shuffledHashJoinSpillEnabled` 一次性捕获开关，并在 `outputOrdering`、`supportCodegen`、`metrics` 和 `doExecute()` 中共用同一个值。开启时：
  - `outputOrdering` 返回 `Nil`（Grace 重分桶会打乱输入顺序）。
  - `supportCodegen` 返回 `false`（统一走 `doExecute()`）。
- **无提前 look-ahead 踩内存**：`withOnExhausted` 只在 `hasNext` 返回 `false` 时关闭资源，绝不在 `next()` 里提前调用 `iter.hasNext`，防止消费者还没读完最后一行就被提前 `hashed.close()` 或覆盖复用的 `UnsafeRow` 缓冲区。
- **防泄漏清理（兼容 `LIMIT` 提前结束与异常）**：每个 Task 只注册一个 `TaskCompletionListener`，统一清理 `openRelations`、`openSorters`、`openStreams` 和 `trackedTempFiles`，既避免深层递归堆积大量 listener，又保证 `LIMIT` 提前中断或报错时零文件句柄、零临时文件泄漏。

---

## 5. 配置项与可观测性

### SQL 配置（`SQLConf`）
| 配置项 | 默认值 | 可见性 | 说明 |
|---|---|---|---|
| `spark.sql.join.shuffledHashJoin.spill.enabled` | `false` | 公开 | 开启 `ShuffledHashJoinExec` 的 Grace Hash Join 落盘与极端倾斜外部 SMJ 回退。 |
| `spark.sql.join.shuffledHashJoin.spill.numPartitions` | `32`（`[2, 128]`） | 内部 | 每层 Grace Hash Join 落盘的分桶扇出数。 |
| `spark.sql.join.shuffledHashJoin.spill.maxDepth` | `2`（`[0, 4]`） | 内部 | 回退到外部 SMJ 前允许的最大递归分桶深度。 |
| `spark.sql.join.shuffledHashJoin.spill.memoryThreshold` | `0`（不限） | 内部 | 可选的单任务 build 侧主动触发落盘阈值（字节）；`0` 表示仅在 `TaskMemoryManager` 拒绝分配时触发。 |

### Metrics 指标
- **算子级 SQLMetrics**（仅开启 spill 时暴露）：`spillSize`、`spilledBuckets`、`smjFallbackBuckets`（与原有的 `numOutputRows`、`buildDataSize`、`buildTime` 并列）。
- **TaskMetrics 联动**：同步更新 `incMemoryBytesSpilled` 和 `incDiskBytesSpilled`，确保 Spark UI 的 Stage 页面能准确展示落盘字节数。

---

## 6. 验证与 Benchmark 实测结果

### 单元测试与回归测试
- **`SpillableShuffledHashJoinSuite`（17/17 全部通过）**：
  - 纯内存快路径（0 spill，结果与 SMJ 完全一致）。
  - 全 Join 类型（`INNER`、`LEFT OUTER`、`RIGHT OUTER`、`FULL OUTER`、`LEFT SEMI`、`LEFT ANTI`）x 非等值过滤 x 左右 build side x NULL key 的 Grace 落盘校验。
  - 单 key 极端倾斜触发外部 SMJ 回退（覆盖 `INNER`、`LEFT OUTER`、`FULL OUTER`、`LEFT SEMI`、`LEFT ANTI`）。
  - `ExistenceJoin`（`OR EXISTS`）与 `LeftSingle`（含多行匹配抛 `SCALAR_SUBQUERY_TOO_MANY_ROWS`）在 Grace 落盘和 SMJ 回退下的正确性校验。
  - 多列 key 含部分 NULL + `LIMIT` 提前终止的 `TaskMemoryManager` 内存零泄漏校验。
  - 空 Build Bucket 跳过 Probe 落盘（`INNER` 落盘量严格小于 `LEFT OUTER`）与有界扇出 `computeFanOut`。
  - 边界场景：运行时空表（左空/右空/全空）、全 NULL key、无交集 key、缺失/截断 spill 文件 `IOException` 及立即删文件关流。
  - Whole-Stage Codegen 动态回退（单次 `tryBuildInMemory`、`numOutputRows` 精确无双计、融合 `LocalLimitExec` 早停、`ScalarSubquery` 闭包零 `SparkPlan` 泄漏、`InSubqueryExec` 守卫）。
  - `LongHashedRelation` 快速路径（极端 `Long` key、`pageHeaderBytes` 下界保护、`ignoresDuplicatedKey` 防误 spill、`SpilledLong(null, null)`、`TestMemoryManager` 真实 OOM 原子性校验）。
- **`InnerJoinSuite`（75/75 全部通过）**：原有 Join 回归测试零退化。

### 4 组配置微基准实测（Whole-Stage Codegen 动态回退 + `LongHashedRelation` 快速路径）
**环境**：AMD EPYC 7B13，OpenJDK 27，`local[4]`，`-Xmx8g`（见 `SpillableShuffledHashJoinBenchmark`）。开启 `spill.enabled = true` 后，全部 5 场景不落盘热路径与原生不可 spill SHJ 误差在 **`-2.7% ~ +0.7%`** 内（零性能税）：

| 场景 | 1. SMJ (Default) | 2. Native SHJ (Codegen) | **3. Spillable SHJ (No-Spill)** | 相对 Native SHJ | 优化前（无 Codegen / 无 LongMap） | 4. Grace Spill / Fallback |
|---|---:|---:|---:|---:|---:|---:|
| **S1: 单 Long Key (4M×500K)** | 1232 ms | 1160 ms | **1152 ms (1.1× SMJ)** | **-0.7%** | 1336 ms | 1471 ms (44.5 MB) |
| **S2: 复合 String+Int (2M×400K)** | 1296 ms | 806 ms | **807 ms (1.6× SMJ)** | **+0.1%** | 887 ms | **1072 ms (1.2× SMJ, 45.4 MB)** |
| **S3: 稀疏 Build (2M×200K)** | 2335 ms | 3901 ms | **3797 ms** | **-2.7%** | 4302 ms | 5468 ms (2.6 MB) |
| **S4: Left Outer + Residual (1.5M×300K)** | 446 ms | 385 ms | **382 ms (1.2× SMJ)** | **-0.8%** | 447 ms | 531 ms (18.5 MB) |
| **S5: 极端单 Key 倾斜 (100K×100K)** | 1068 ms | 1357 ms | **1366 ms** | **+0.7%** | 4113 ms | 3422 ms (SMJ Fallback) |

### 多 Worker Spark Standalone 集群 Benchmark
**集群配置**：1 Master + 4 Workers（8 Executors x 8 核 / 9 GiB 内存 = 共 64 核、72 GiB Executor 内存），开启 AQE，`autoBroadcastJoinThreshold = 10 MiB`。每条查询均与 Baseline SMJ（`preferSortMergeJoin = true, spill.enabled = false`）逐条校验总行数与排序后的全量行 SHA-256 摘要。

| Benchmark | 数据规模 / 查询数 | 正确性（对比 SMJ） | 命中 SHJ 查询性能 | 落盘统计 |
|---|---|---|---|---|
| **TPC-DS SF100** | 37 GB / 103 条 | **102/102 完全一致** *(q30 为数据集列名问题，两边报相同错)* | 26 条 SHJ 查询：`585.4s -> 371.1s`（**1.58x**；`q4` 2.33x、`q50` 2.58x、`q38` 2.28x、`q57` 8.27x） | 0（内存装得下） |
| **TPC-H 1TB** | 396 GB / 22 条 | **22/22 完全一致** | 15 条 SHJ 查询：`3809.7s -> 3446.5s`（**1.11x**；`q16` 1.43x、`q8` 1.38x、`q9` 1.30x、`q7` 1.21x） | 0（内存装得下） |
| **TPC-DS SF100 强制落盘压测**（`memoryThreshold=4 MiB`） | 8 条重 SHJ 查询（`q4,q38,q50,q74,q80,q93,q94,q95`） | **8/8 完全一致** | `q4` 落盘 **4.44 GB** 仍比 SMJ 快 **2.0x**（`47.5s` vs `94.2s`）；`q94` 落盘 **1.56 GB**（`9.3s` vs `12.1s`） | **630 个桶 / 10.11 GB** 真实磁盘落盘，0 OOM |

---

## 7. 演进状态与后续事项
1. ~~在开启 spill 但未触发落盘的快路径上，支持 Whole-Stage Codegen 与 `LongHashedRelation`~~ — **已完成**（`2c5ab953a06`、`9a5976f7e50`）。
2. ~~有界扇出（按递归深度与 `memoryThreshold` 控制单任务同时打开的 writer 缓冲区内存）及空 Build Bucket 跳过 Probe 落盘~~ — **已完成**（`c2bed3103c8`）。
3. 提 PR 前按 Spark backport 策略确认配置项的 `.version(...)`（`4.3.0` 或 `5.0.0`），并保持 `spark.sql.join.preferSortMergeJoin = true` 默认不变。
