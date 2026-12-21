# 设计文档：扩展 `InjectRuntimeFilter` 支持 `LeftAnti` / `ExistenceJoin` 右侧裁剪与 `Aggregate` 构建侧穿透

## 1. 背景与动机

Spark SQL 的 `InjectRuntimeFilter` 优化规则会从具有高选择性过滤条件的较小一侧（构建侧 / creation side）构建紧凑的 Bloom filter（或 `InSubquery`），并在 Shuffle 和 Join 之前将运行时过滤条件（`BloomFilterMightContain`）注入到大表一侧（应用侧 / application side）。在 Spark 5.0 中，Parquet 延迟物化（`ParquetStorageFilter`）已原生支持 `BloomFilterMightContain`，因此新注入的 Bloom filter 还能直接在 Parquet 扫描层跳过无关列的解码。

此前 `InjectRuntimeFilter` 漏掉了两类非常常见的分析查询模式：

1. **`LeftAnti`（`NOT EXISTS`）和 `ExistenceJoin`（`OR EXISTS`）的右侧裁剪**：
   - 原有 `canPruneRight(joinType)` 只允许 `Inner`、`RightOuter` 和 `LeftSemi`。
   - 当左表有高选择性过滤、右表是超大事实表时（例如 `SELECT ... FROM orders WHERE ... AND NOT EXISTS (SELECT 1 FROM lineitem WHERE l_orderkey = o_orderkey)`），Spark 无法用左侧构建的 Bloom filter 裁剪右侧大表，只能全表扫描并全量 Shuffle 右表。
   - 需要注意的是，`canPruneRight` 同时还被 `extractSelectiveFilterOverScan` 用于 Join key 的传递性推导（这对 `LeftAnti` / `ExistenceJoin` 并不成立），因此 Bloom filter 右侧裁剪必须与传递性推导解耦。

2. **构建侧包含 `Aggregate`（`GROUP BY` / `HAVING`）**：
   - 原有 `extractSelectiveFilterOverScan` 只会穿过 `Project`、`Filter` 和等值 `Join`。
   - 只要高选择性构建侧套了一层 `GROUP BY`（以及可选的 `HAVING`），例如 `JOIN (SELECT k FROM dim WHERE ... GROUP BY k HAVING ...)`，遍历就会在 `Aggregate` 处中断，无法注入任何运行时过滤——即便 `Aggregate` 的子节点已经是一个带高选择性 `WHERE` 过滤的扫描。

## 2. 正确性与核心设计

### 2.1 `LeftAnti` 与 `ExistenceJoin` 的右侧 Bloom Filter 裁剪

1. **为什么裁剪右侧是语义安全的**：
   - 在 `L LEFT ANTI JOIN R ON L.k = R.k` 和 `L EXISTENCE JOIN R ON L.k = R.k` 中，右表行 `r` 只有在 `r.k` 存在于左表 `L` 的 Join key 集合中时，才可能与某条左表行发生匹配。
   - 任何 `r.k` 不在 `L` 中的右表行，永远不可能让某条左表行在 `LeftAnti` 中被剔除，也不可能让其在 `ExistenceJoin` 中被标记为 `exists = true`。
   - 用 `BloomFilterMightContain(BF(L.k), R.k)` 过滤右表 `R`，由于 Bloom filter 零假阴性（false negative = 0），只会安全丢弃绝对无法匹配任何左表行的右表数据。
   - `NULL` 值语义：标准等值条件 `L.k = R.k` 在任一侧为 `NULL` 时结果都是 `UNKNOWN`。当 `R.k IS NULL` 时，`BloomFilterMightContain` 返回 `NULL` 并被过滤掉，与等值 Join 语义完全一致。
   - 严格排除 `NullAwareAntiJoin`（`NOT IN`）：与 `NOT EXISTS` 不同，在 `NOT IN` 语义下，右表只要出现一个 `NULL` 就会让整个结果为空，绝不能丢弃 `R.k IS NULL` 的行。虽然 `InjectRuntimeFilter` 通过 `ExtractEquiJoinKeys` 提取等值键，但我们仍显式加上防御性检查 `ExtractSingleColumnNullAwareAntiJoin.unapply(join).isEmpty`，防止未来重构意外影响 `NullAwareAntiJoin`。

2. **为什么不直接修改 `canPruneRight`**：
   - `canPruneRight(joinType)` 还在 `extractSelectiveFilterOverScan` 中用来判断左表是否为右表输出键的超集，这一性质仅对 `Inner`、`RightOuter`、`LeftSemi` 成立，对 `LeftAnti` 和 `ExistenceJoin` 不成立。
   - 因此我们新增独立辅助方法 `canPruneRightWithBloomFilter(join: Join)`：在原有 `canPruneRight(join.joinType)` 的基础上，额外允许 `LeftAnti`（排除 `NullAwareAntiJoin`）和 `ExistenceJoin`。
   - 该方法仅用于 `tryInjectRuntimeFilter` 中的 `rightCreationSide`，不影响 `IN` 子查询过滤，也不影响左侧裁剪 `canPruneLeft`。

### 2.2 构建侧穿透 `Aggregate`

1. **超集不变式**：
   - 设构建侧存在 `Aggregate(groupingExpressions, aggregateExpressions, child)` 且 `groupingExpressions.nonEmpty`。
   - `Aggregate` 输出的任意非空分组键值，必然来自其子节点 `child` 中的至少一行。
   - 如果 `Aggregate` 之上还有 `HAVING` 过滤，它只会进一步缩小输出分组集合。
   - 因此，跳过 `Aggregate`（以及它上方的 `HAVING`），直接用 `child` 构建 Bloom filter，得到的必然是实际 Join key 的合法超集，同时还避免了在 Bloom filter 标量子查询里重复执行聚合计算。

2. **安全边界与防呆条件**：
   - **分组键非空（`groupingExpressions.nonEmpty`）**：全局聚合（无 `GROUP BY`）即使输入为空也会产出一行，必须跳过。
   - **排除 `Expand` 子节点（`!child.isInstanceOf[Expand]`）**：`ROLLUP`、`CUBE`、`GROUPING SETS` 会在 `Aggregate` 下插入 `Expand` 节点并放大行数、合成 `NULL`，遇到 `Expand` 直接停止穿透。
   - **别名还原（`getAliasMap(agg)`）**：通过 `replaceAlias(targetKey, getAliasMap(agg))` 还原目标键。`getAliasMap` 本身会自动忽略 `AggregateExpression`，因此如果 Join key 来自聚合结果（如 `MAX(x)`、`COUNT(*)`），还原后的表达式引用不会落在 `child.outputSet` 内，会被干净拒绝。
   - **引用与简单性检查**：要求 `unaliasedTarget.references.nonEmpty`、`unaliasedTarget.references.subsetOf(child.outputSet)` 且 `isSimpleExpression(unaliasedTarget)`。
   - **确定性与 ANSI 异常安全（`cannotFail(unaliasedTarget)`）**：跳过 `HAVING` 意味着原本会被 `HAVING` 过滤掉的分组行也会在子查询中计算 `unaliasedTarget`。`cannotFail` 同时保证表达式既具有确定性（排除 `rand()` 等），又不会在 ANSI 模式下触发除零或溢出异常。
   - **递归进入 `child` 时重置过滤状态**：将 `hasHitFilter`、`hasHitSelectiveFilter` 重置为 `false`，`predicateReference` 置空，`currentPlan` 设为 `child`。这样如果查询只有 `HAVING` 而底层扫描没有高选择性 `WHERE` 过滤，就不会错误地注入低收益的 Bloom filter。

## 3. 代码改动

1. `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/InjectRuntimeFilter.scala`：
   - 新增 `canPruneRightWithBloomFilter(join: Join)` 并接入 `rightCreationSide`。
   - 在 `extractSelectiveFilterOverScan` 中新增 `Aggregate` 分支及上述全部安全守卫。
2. `sql/core/src/test/scala/org/apache/spark/sql/InjectRuntimeFilterSuite.scala`：
   - 新增 `LeftAnti` / `ExistenceJoin` 单元测试：覆盖 `NOT EXISTS`、`OR EXISTS`、级联 `LeftSemi + LeftAnti`、`NOT IN` 负向用例以及显式 `NULL` key 语义等价验证。
   - 新增 `Aggregate` 构建侧单元测试：覆盖 `WHERE + GROUP BY`、`WHERE + GROUP BY + HAVING`、`HAVING`-only 负向用例、`ROLLUP` 负向用例、聚合输出作为 Join key 负向用例以及 `rand()` 非确定性负向用例。
   - 更新原有 `Runtime bloom filter join: two joins` 中 `left anti join` 的预期 Bloom filter 注入数量（1 → 2，与 `left semi join` 保持一致）。

## 4. 验证与实测结果

### 4.1 单元测试与计划稳定性回归
1. `InjectRuntimeFilterSuite`：78 / 78 全部通过。
2. `TPCHPlanStabilitySuite`：22 / 22 全部通过（0 回归）。
3. `TPCDSV1_4_PlanStabilityWithStatsSuite`：97 / 97 全部通过（0 回归；默认 `bloomFilter.enabled=false`）。

### 4.2 TPC-DS SF100 端到端实测（`local[32]`，`32g` driver，`bloomFilter.enabled=true`）

1. **标准 TPC-DS SF100 查询（新注入 Bloom filter 的查询）**：
   - `q64`：Bloom filter 数量从 4 增至 5；结果完全一致（466 行，checksum `5eb53ac262a16f56`）；冷启动从 30.065s 降至 27.472s（1.09x），热启动 18.171s vs 19.733s。
   - `q78`：Bloom filter 数量从 2 增至 4；结果完全一致（1 行，checksum `3db4fdbdf251fd7d`）；冷启动 22.817s 降至 22.251s（1.03x），热启动 19.105s 降至 17.919s（1.07x）。

2. **定向 TPC-DS SF100 场景（`item` 关联 2.88 亿行 `store_sales`，默认 `creationSideThreshold`，`autoBroadcastJoinThreshold=-1`）**：
   - `NOT EXISTS`（`LeftAnti`）：Bloom filter 从 0 增至 1；结果完全一致；热启动耗时从 7.689s 降至 3.769s（**2.04x 加速**；冷启动 11.341s 降至 6.362s，1.78x）。
   - `GROUP BY ... HAVING` 构建侧（`Aggregate`）：Bloom filter 从 0 增至 1；结果完全一致（184,509 行，`sum = 304095051.87`）；热启动耗时从 6.823s 降至 1.401s（**4.87x 加速**；冷启动 7.342s 降至 2.226s，3.30x）。
