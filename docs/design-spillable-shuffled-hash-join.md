# Design Doc: Spillable `ShuffledHashJoinExec` via Recursive Grace Hash Join with External SMJ Skew Fallback

**Author:** Warren Zhu (`warrenzhu25`)  
**Target Component:** Apache Spark SQL (`sql/catalyst`, `sql/core`)  
**Implementation Branch:** `feat/spillable-shuffled-hash-join` (based on `apache/spark@master`)  
**Status:** Prototype Implemented & Verified (TPC-DS SF100, TPC-H 1TB, Forced-Spill Stress Tested)

---

## 1. Motivation & Background

In Apache Spark SQL, `ShuffledHashJoinExec` (SHJ) avoids the `O(N log N)` sorting cost on both join inputs required by `SortMergeJoinExec` (SMJ), often delivering 1.1x-2.5x+ speedups when one side of the join is significantly smaller than the other.

However, `ShuffledHashJoinExec` currently builds the entire build-side partition into an in-memory `HashedRelation` (`BytesToBytesMap` / `LongHashedRelation`) **without disk spilling**. If a partition's build side exceeds available execution memory — due to stale statistics, underestimation, or data skew — the task fails immediately with `SparkOutOfMemoryError`. Because of this reliability cliff, Spark defaults to `spark.sql.join.preferSortMergeJoin = true`, leaving substantial join performance on the table in production workloads.

This proposal adds **opt-in, bounded-memory disk spilling** to `ShuffledHashJoinExec` using a **3-tier hybrid execution model**:
1. **Zero-overhead in-memory fast path** when the build partition fits in memory.
2. **Recursive Grace Hash Join** when memory is exceeded, partitioning both build and probe inputs to disk with independent hash seeds.
3. **Automatic streaming external Sort-Merge Join (SMJ) fallback** when extreme single-key skew cannot be split by hashing.

---

## 2. Goals & Non-Goals

### Goals
- **No OOM on build-side overflow:** Gracefully spill to local disk under `TaskMemoryManager` pressure (or a configurable per-task threshold) instead of failing with `SparkOutOfMemoryError`.
- **Full join semantics:** Exact parity with `SortMergeJoinExec` across all SHJ join types (`Inner`, `LeftOuter`, `RightOuter`, `FullOuter`, `LeftSemi`, `LeftAnti`, `ExistenceJoin`), both `BuildLeft` and `BuildRight`, nullable and multi-column keys, null-safe equality (`<=>`), and non-equi join conditions.
- **Skew resilience:** Never OOM or recurse infinitely on a single hot key, including large Cartesian-product key groups.
- **Safe opt-in rollout:** Disabled by default (`spark.sql.join.shuffledHashJoin.spill.enabled = false`), with zero behavior change when disabled.

### Non-Goals (Initial Scope)
- Whole-stage code generation for the spillable path (disabled when spill is enabled; can be pursued in a follow-up).
- Changing the default value of `spark.sql.join.preferSortMergeJoin`.

---

## 3. Architecture & Step-by-Step Execution Flow

Each partition task is executed by `SpillableShuffledHashJoinExecutor` through three progressive tiers:

### Tier 1: In-Memory Fast Path (`depth = 0`, zero disk I/O)
1. **Build hash map:** Insert build-side rows directly into a `BytesToBytesMap`.
2. **Deduplicate when safe:** If `ignoresDuplicatedKey` is true (`LeftSemi`, `LeftAnti`, `ExistenceJoin` without non-equi condition), duplicate build keys are skipped before insertion.
3. **Probe directly if it fits:** If all build rows fit without `TaskMemoryManager` denying a page (or reaching `memoryThreshold`), wrap the map in `UnsafeHashedRelation` (or `EmptyHashedRelation` when empty and `!allowsNullKey`) and run the standard probe path (`buildSideOrFullOuterJoin` or `join`) with zero disk I/O. Release the hash table as soon as the probe iterator is exhausted.

### Tier 2: Recursive Grace Hash Join Spill (`depth < maxDepth`)
Triggered whenever `loc.append(...)` returns `false` (memory exhausted) or `binaryMap.getTotalMemoryConsumption >= memoryThreshold`:
1. **Drain and free 100% of map memory:** Iterate all already-inserted rows out of `binaryMap`, release 100% of `binaryMap` memory in a `finally` block, and continue reading the pending build row plus all remaining rows from `buildIter`.
2. **Partition build side to disk:** Hash each non-null build key into one of `numPartitions` temporary disk buckets (`DiskBlockObjectWriter` with `UnsafeRowSerializer`) using a depth-specific Murmur3 seed (`BASE_SEED + depth * 0x9e3779b9`). Route build rows with `key.anyNull` to a dedicated `nullBuildBucket` (only when `allowsNullKey` is true, i.e., `FullOuter`, `LeftOuter` with `BuildLeft`, or `RightOuter` with `BuildRight`).
3. **Partition probe side to disk:** Stream `streamIter` and route each non-null probe row into the matching bucket using the same depth-specific hash seed. Route probe rows with `key.anyNull` to `nullProbeBucket` (only when `probeSideNeedsNullKeyRows` is true: probe-side outer joins, `LeftAnti`, or `ExistenceJoin`).
4. **Lazy bucket-by-bucket replay:**
   - First emit unmatched rows from `nullBuildBucket` and `nullProbeBucket` (opened lazily on first access).
   - Then iterate buckets `0` through `numPartitions - 1` one at a time:
     - If both build and probe buckets are empty, skip.
     - If only the build bucket is empty, either emit unmatched probe rows directly (for probe-outer / `LeftAnti` / `ExistenceJoin`) or delete the probe bucket file immediately.
     - If only the probe bucket is empty, either emit unmatched build rows directly (for build-outer / `FullOuter`) or delete the build bucket file immediately.
     - If both are non-empty, recursively invoke `executeRecursive(readBucket(probe), readBucket(build), depth + 1)`. Each bucket file is deleted immediately upon exhaustion.

### Tier 3: Streaming External SMJ Fallback (`depth >= maxDepth`)
Protects against extreme single-key skew where recursive hashing cannot split a hot key:
1. **Non-orderable key guard:** `JoinSelection` may choose SHJ for non-orderable key types (e.g., `CalendarIntervalType`). Check `keysOrderable = keyTypes.forall(RowOrdering.isOrderable)` before falling back to SMJ; if false, free `binaryMap` and fail fast with a clear `IllegalStateException`.
2. **Spill-before-sort memory safety:** First drain `binaryMap`, the pending row, and remaining `buildIter` into a temporary disk bucket and free 100% of `binaryMap` memory *before* constructing `UnsafeExternalRowSorter`. This prevents the sorter's initial pointer-array/page allocation from OOMing while the hash map still occupies execution memory.
3. **External sort both sides:** Feed the spilled build bucket into `buildSorter` and `streamIter` into `streamSorter` using `UnsafeExternalRowSorter` (strictly bounded memory).
4. **O(1)-heap streaming merge (`mergeSortedIterators`):**
   - Advance through `sortedBuild` and `sortedStream` using `RowOrdering`.
   - On matching keys, buffer only the current build-key group into a spillable `ExternalAppendOnlyUnsafeRowArray` (configured via existing `sortMergeJoinExecBufferInMemoryThreshold` / `sortMergeJoinExecBufferSpillThreshold`).
   - Stream each matching probe row against the build group one output row at a time — never buffering Cartesian-product output groups in JVM heap.
   - Track matched build rows with a compact `java.util.BitSet` (only when `allowsNullKey` is true), short-circuit `LeftSemi` / `LeftAnti` / `ExistenceJoin` on first match, and drain unmatched build rows for outer joins before clearing the group.

---

## 4. Plan Invariants & Resource Safety

- **Consistent planning & execution flag:** `ShuffledHashJoinExec` captures `@transient private lazy val spillEnabled = conf.shuffledHashJoinSpillEnabled` once on the driver and uses it across `outputOrdering`, `supportCodegen`, `metrics`, and `doExecute()`. When enabled:
  - `outputOrdering` returns `Nil` (Grace re-bucketing does not preserve input ordering).
  - `supportCodegen` returns `false` (routes execution to `doExecute()`).
- **No look-ahead corruption:** `withOnExhausted` closes resources only when `hasNext` returns `false` (never inside `next()`), preventing premature `hashed.close()` or `UnsafeRow` buffer overwrite before the consumer reads the last row.
- **Leak-free cleanup (including `LIMIT` & exceptions):** A single `TaskCompletionListener` per task cleans up `openRelations`, `openSorters`, `openStreams`, and `trackedTempFiles`, avoiding per-bucket listener accumulation on deep recursion and guaranteeing zero FD or temp-file leaks on early termination or failure.

---

## 5. Configuration & Observability

### SQL Configurations (`SQLConf`)
| Config | Default | Visibility | Description |
|---|---|---|---|
| `spark.sql.join.shuffledHashJoin.spill.enabled` | `false` | Public | Enable Grace Hash Join spilling + external SMJ skew fallback in `ShuffledHashJoinExec`. |
| `spark.sql.join.shuffledHashJoin.spill.numPartitions` | `32` (`[2, 128]`) | Internal | Disk bucket fan-out per Grace Hash Join recursion level. |
| `spark.sql.join.shuffledHashJoin.spill.maxDepth` | `2` (`[0, 4]`) | Internal | Max Grace recursion depth before external SMJ fallback. |
| `spark.sql.join.shuffledHashJoin.spill.memoryThreshold` | `0` (disabled) | Internal | Optional per-task build-side memory threshold (bytes) to proactively trigger spill; `0` spills only on `TaskMemoryManager` denial. |

### Metrics
- **Operator SQLMetrics** (exposed on `ShuffledHashJoinExec` when spill is enabled): `spillSize`, `spilledBuckets`, `smjFallbackBuckets` (alongside existing `numOutputRows`, `buildDataSize`, `buildTime`).
- **TaskMetrics integration:** Updates `incMemoryBytesSpilled` and `incDiskBytesSpilled` so stage-level spill totals appear accurately in the Spark UI.

---

## 6. Verification & Benchmark Results

### Unit & Regression Tests
- **`SpillableShuffledHashJoinSuite` (17/17 passing):**
  - In-memory fast path (0 spill, exact match with SMJ).
  - All join types (`INNER`, `LEFT OUTER`, `RIGHT OUTER`, `FULL OUTER`, `LEFT SEMI`, `LEFT ANTI`) x non-equi filters x both build sides x NULL keys under Grace spill.
  - Extreme single-key skew triggering SMJ fallback across `INNER`, `LEFT OUTER`, `FULL OUTER`, `LEFT SEMI`, `LEFT ANTI`.
  - `ExistenceJoin` (`OR EXISTS`) and `LeftSingle` (including `SCALAR_SUBQUERY_TOO_MANY_ROWS` on duplicate matches) under both Grace spill and SMJ skew fallback.
  - Multi-column keys with partial NULLs + `LIMIT` early termination with `TaskMemoryManager` zero-leak assertions.
  - Empty build bucket probe-skip (`INNER` spills strictly fewer bytes than `LEFT OUTER`) and bounded deterministic fan-out (`computeFanOut`).
  - Corner cases: runtime-empty build/probe/both sides, all-NULL keys, disjoint keys, missing/truncated spill file `IOException` + immediate stream/file cleanup.
  - Whole-Stage Codegen dynamic fallback (single `tryBuildInMemory`, exact `numOutputRows`, fused `LocalLimitExec` early stop, `ScalarSubquery` zero `SparkPlan` closure leak, `InSubqueryExec` guard).
  - `LongHashedRelation` fast path (extreme `Long` keys, `pageHeaderBytes` lower-bound clamp, `ignoresDuplicatedKey` dedup without spurious spill, `SpilledLong(null, null)`, `TestMemoryManager` real OOM atomicity).
- **`InnerJoinSuite` (75/75 passing):** Full existing join regression suite passes with zero regressions.

### 4-Way Microbenchmark (Whole-Stage Codegen Dynamic Fallback + `LongHashedRelation` Fast Path)
**Environment:** AMD EPYC 7B13, OpenJDK 27, `local[4]`, `-Xmx8g` (`SpillableShuffledHashJoinBenchmark`). With `spill.enabled = true`, the in-memory no-spill fast path stays within **`-2.7% to +0.7%`** of native non-spillable `ShuffledHashJoin (Codegen)` across all 5 workloads (zero overhead):

| Scenario | 1. SMJ (Default) | 2. Native SHJ (Codegen) | **3. Spillable SHJ (No-Spill)** | vs Native SHJ | Before Codegen / LongMap | 4. Grace Spill / Fallback |
|---|---:|---:|---:|---:|---:|---:|
| **S1: Single-Long Key (4M×500K)** | 1232 ms | 1160 ms | **1152 ms (1.1× SMJ)** | **-0.7%** | 1336 ms | 1471 ms (44.5 MB) |
| **S2: Composite String+Int (2M×400K)** | 1296 ms | 806 ms | **807 ms (1.6× SMJ)** | **+0.1%** | 887 ms | **1072 ms (1.2× SMJ, 45.4 MB)** |
| **S3: Sparse Build (2M×200K)** | 2335 ms | 3901 ms | **3797 ms** | **-2.7%** | 4302 ms | 5468 ms (2.6 MB) |
| **S4: Left Outer + Residual (1.5M×300K)** | 446 ms | 385 ms | **382 ms (1.2× SMJ)** | **-0.8%** | 447 ms | 531 ms (18.5 MB) |
| **S5: Extreme Single-Key Skew (100K×100K)** | 1068 ms | 1357 ms | **1366 ms** | **+0.7%** | 4113 ms | 3422 ms (SMJ Fallback) |

### Multi-Worker Spark Standalone Benchmarks
**Cluster:** 1 Master + 4 Workers (8 Executors x 8 cores / 9 GiB RAM = 64 cores, 72 GiB executor RAM), AQE enabled, `autoBroadcastJoinThreshold = 10 MiB`. Every query verified for exact row count and sorted SHA-256 row digest equality against Baseline SMJ (`preferSortMergeJoin = true`, `spill.enabled = false`).

| Benchmark | Scale / Queries | Correctness vs SMJ | SHJ Query Performance | Spill Activity |
|---|---|---|---|---|
| **TPC-DS SF100** | 37 GB / 103 queries | **102/102 exact match** *(q30 schema column error identical in both)* | 26 SHJ queries: `585.4s -> 371.1s` (**1.58x**; e.g. `q4` 2.33x, `q50` 2.58x, `q38` 2.28x, `q57` 8.27x) | 0 (fit in RAM) |
| **TPC-H 1TB** | 396 GB / 22 queries | **22/22 exact match** | 15 SHJ queries: `3809.7s -> 3446.5s` (**1.11x**; `q16` 1.43x, `q8` 1.38x, `q9` 1.30x, `q7` 1.21x) | 0 (fit in RAM) |
| **TPC-DS SF100 Forced-Spill Stress** (`memoryThreshold=4 MiB`) | 8 heavy SHJ queries (`q4,q38,q50,q74,q80,q93,q94,q95`) | **8/8 exact match** | `q4` spilled **4.44 GB** and still ran **2.0x** faster than SMJ (`47.5s` vs `94.2s`); `q94` spilled **1.56 GB** (`9.3s` vs `12.1s`) | **630 buckets / 10.11 GB** real disk spill, 0 OOM |

---

## 7. Status & Follow-Up Work
1. ~~**Whole-stage codegen / `LongHashedRelation` fast path** when spill is enabled but not triggered~~ — **Completed** (`2c5ab953a06`, `9a5976f7e50`).
2. ~~**Bounded fan-out sizing** (`computeFanOut`) & **empty build bucket probe-skip**~~ — **Completed** (`c2bed3103c8`).
3. **Config version alignment:** Confirm target release version (`4.3.0` vs `5.0.0`) per Spark backport policy before PR merge, keeping `spark.sql.join.preferSortMergeJoin = true` by default.
