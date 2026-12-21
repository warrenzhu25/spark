# Design Doc: Extending `InjectRuntimeFilter` to `LeftAnti` / `ExistenceJoin` Right Side and `Aggregate` Creation Side

## 1. Background and Motivation

Spark SQL's `InjectRuntimeFilter` optimizer rule builds a compact Bloom filter (or `InSubquery`) from a selective, small join side (the *creation side*) and injects a runtime filter (`BloomFilterMightContain`) onto the large probe side (the *application side*) before the shuffle and join. In Spark 5.0, Parquet late materialization (`ParquetStorageFilter`) also natively supports `BloomFilterMightContain`, so newly injected Bloom filters can skip decoding non-matching columns directly at the Parquet scan layer.

Previously, `InjectRuntimeFilter` missed two common analytical query patterns:

1. **Right-side pruning for `LeftAnti` (`NOT EXISTS`) and `ExistenceJoin` (`OR EXISTS`)**:
   - `canPruneRight(joinType)` only allowed `Inner`, `RightOuter`, and `LeftSemi`.
   - For `LeftAnti` and `ExistenceJoin`, when the left side has a selective filter and the right side is a large fact table (e.g., `SELECT ... FROM orders WHERE ... AND NOT EXISTS (SELECT 1 FROM lineitem WHERE l_orderkey = o_orderkey)`), Spark could not inject a Bloom filter from the left side to prune the right side, forcing a full scan and full shuffle of the large right table.
   - Note that `canPruneRight` is also used for transitive join-key propagation inside `extractSelectiveFilterOverScan` (which is unsafe for `LeftAnti` / `ExistenceJoin`), so Bloom-filter right-side pruning must be gated separately from transitive key propagation.

2. **`Aggregate` on the creation side**:
   - `extractSelectiveFilterOverScan` only walked through `Project`, `Filter`, and equi-`Join` nodes.
   - Whenever the selective build side ended with `GROUP BY` (and optional `HAVING`), such as `JOIN (SELECT k FROM dim WHERE ... GROUP BY k HAVING ...)`, traversal stopped at `Aggregate` and no runtime filter was injected, even though the `Aggregate`'s child already had a selective filter over a scan.

## 2. Correctness and Design

### 2.1 Right-Side Bloom Filter Pruning for `LeftAnti` and `ExistenceJoin`

1. **Why right-side pruning is sound**:
   - In `L LEFT ANTI JOIN R ON L.k = R.k` (and `L EXISTENCE JOIN R ON L.k = R.k`), a row `r` from `R` can only match a row `l` from `L` if `r.k` is present in `L`'s key set.
   - Any row `r` in `R` whose join key `r.k` does not appear in `L` can never cause a left row to be eliminated (in `LeftAnti`) or marked `exists = true` (in `ExistenceJoin`).
   - Filtering `R` with `BloomFilterMightContain(BF(L.k), R.k)` only drops rows from `R` that are guaranteed not to match any row in `L` (Bloom filters have zero false negatives).
   - Null handling: Standard equi-join `L.k = R.k` evaluates to `UNKNOWN` when `R.k IS NULL` or `L.k IS NULL`. `BloomFilterMightContain` returns `NULL` (filtered out) when `R.k IS NULL`, matching equi-join semantics.
   - `NullAwareAntiJoin` (`NOT IN`): Unlike `NOT EXISTS`, a single `NULL` key on the right side of a null-aware anti join causes the entire result to become empty, so dropping `R.k IS NULL` would be wrong! Although `InjectRuntimeFilter` extracts equi-join keys via `ExtractEquiJoinKeys` (and `NullAwareAntiJoin` uses `EqualNullSafe` / `Or(EqualTo, IsNull)`), we add an explicit defensive guard `ExtractSingleColumnNullAwareAntiJoin.unapply(join).isEmpty` so future refactors cannot accidentally prune a null-aware anti join.

2. **Why `canPruneRight` must remain unchanged for transitive key propagation**:
   - `canPruneRight(joinType)` is still called inside `extractSelectiveFilterOverScan` to decide whether the left side of a join is a superset of the right side's output keys. That property holds for `Inner`, `RightOuter`, and `LeftSemi`, and does not apply to `LeftAnti` or `ExistenceJoin`.
   - Therefore, we introduce a dedicated helper `canPruneRightWithBloomFilter(join: Join)` that delegates to `canPruneRight(join.joinType)` OR allows `LeftAnti` (with the defensive `NullAwareAntiJoin` exclusion) and `ExistenceJoin`.
   - `canPruneRightWithBloomFilter` is used only at `rightCreationSide` in `tryInjectRuntimeFilter`. `IN`-subquery runtime filters (`canPruneRight`) and left-side pruning (`canPruneLeft`) remain untouched.

### 2.2 Traversing `Aggregate` on the Creation Side

1. **Superset property**:
   - Suppose the creation side contains `Aggregate(groupingExpressions, aggregateExpressions, child)` with `groupingExpressions.nonEmpty`.
   - Every non-null value of a grouping key emitted by `Aggregate` must come from at least one row of `child`.
   - If there are `HAVING` filters above `Aggregate`, those filters only further restrict the output groups.
   - Therefore, dropping `Aggregate` (and any `HAVING` filters above it) and building the Bloom filter directly from `child` produces a valid superset of the join keys, while avoiding re-executing the `Aggregate` inside the Bloom-filter scalar subquery.

2. **Safety guards**:
   - **Non-empty `groupingExpressions`**: Global aggregates (`GROUP BY ()`) produce a single row even when `child` is empty; skipping empty `groupingExpressions` avoids incorrect behavior and useless filters.
   - **Exclude `Expand` children (`!child.isInstanceOf[Expand]`)**: `ROLLUP`, `CUBE`, and `GROUPING SETS` insert an `Expand` node below `Aggregate` that synthesizes `NULL`s and multiplies rows. Stopping before `Expand` prevents building a Bloom filter over an expanded or skewed stream.
   - **Alias resolution (`getAliasMap(agg)`)**: Resolve `targetKey` through `replaceAlias(targetKey, getAliasMap(agg))`. Because `getAliasMap` automatically excludes `AggregateExpression`s, join keys derived from aggregate outputs (e.g., `MAX(x)`, `COUNT(*)`) retain references outside `child.outputSet` and are cleanly rejected.
   - **Reference and simplicity check**: Require `unaliasedTarget.references.nonEmpty`, `unaliasedTarget.references.subsetOf(child.outputSet)`, and `isSimpleExpression(unaliasedTarget)`.
   - **Exception & determinism safety (`cannotFail(unaliasedTarget)`)**: Dropping a `HAVING` filter means `unaliasedTarget` could be evaluated on rows that `HAVING` would have filtered out. Requiring `cannotFail(unaliasedTarget)` ensures both determinism (rejecting e.g. `rand()`) and ANSI exception safety (rejecting expressions like `a / b` that could throw divide-by-zero on filtered-out rows).
   - **Reset filter state when recursing into `child`**: When recursing into `child`, reset `hasHitFilter = false`, `hasHitSelectiveFilter = false`, `predicateReference = AttributeSet.empty`, and `currentPlan = child`. Thus a query with only a `HAVING` filter and no selective `WHERE` filter below `Aggregate` will not inject an unselective Bloom filter.

## 3. Code Changes

1. `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/InjectRuntimeFilter.scala`:
   - Added `canPruneRightWithBloomFilter(join: Join)` and wired it into `rightCreationSide`.
   - Added the `Aggregate` branch to `extractSelectiveFilterOverScan` with the guards described above.
2. `sql/core/src/test/scala/org/apache/spark/sql/InjectRuntimeFilterSuite.scala`:
   - Added `Runtime bloom filter prunes right side of LeftAnti (NOT EXISTS) and ExistenceJoin`, covering `LeftAnti`, `ExistenceJoin`, chained `LeftSemi + LeftAnti`, `NOT IN` negative case, and explicit `NULL` key equivalence.
   - Added `Runtime bloom filter extracts creation side through Aggregate over selective scan`, covering `WHERE + GROUP BY`, `WHERE + GROUP BY + HAVING`, `HAVING`-only negative case, `ROLLUP` negative case, aggregate-output join key negative case, and nondeterministic `rand()` negative case.
   - Updated the existing `Runtime bloom filter join: two joins` assertion where `left anti join` now injects 2 Bloom filters (`bf2` and `bf3`) instead of 1, matching `left semi join`.

## 4. Verification and Benchmark Results

### 4.1 Unit and Plan-Stability Tests
1. `InjectRuntimeFilterSuite`: 78 / 78 passed.
2. `TPCHPlanStabilitySuite`: 22 / 22 passed (0 regressions).
3. `TPCDSV1_4_PlanStabilityWithStatsSuite`: 97 / 97 passed (0 regressions; `bloomFilter.enabled` defaults to `false`).

### 4.2 End-to-End Benchmarks on TPC-DS SF100 (`local[32]`, `32g` driver, `bloomFilter.enabled=true`)

1. **Standard TPC-DS SF100 queries with newly injected Bloom filters**:
   - `q64`: Bloom filters increased from 4 to 5; exact match (466 rows, checksum `5eb53ac262a16f56`); cold run improved from 30.065s to 27.472s (1.09x), warm run 18.171s vs 19.733s.
   - `q78`: Bloom filters increased from 2 to 4; exact match (1 row, checksum `3db4fdbdf251fd7d`); cold run 22.817s to 22.251s (1.03x), warm run 19.105s to 17.919s (1.07x).

2. **Targeted TPC-DS SF100 queries (`item` vs 288M-row `store_sales`, default `creationSideThreshold`, `autoBroadcastJoinThreshold=-1`)**:
   - `NOT EXISTS` (`LeftAnti`): Bloom filters increased from 0 to 1; exact match; warm runtime dropped from 7.689s to 3.769s (**2.04x speedup**; cold 11.341s to 6.362s, 1.78x).
   - `GROUP BY ... HAVING` creation side (`Aggregate`): Bloom filters increased from 0 to 1; exact match (184,509 rows, `sum = 304095051.87`); warm runtime dropped from 6.823s to 1.401s (**4.87x speedup**; cold 7.342s to 2.226s, 3.30x).
