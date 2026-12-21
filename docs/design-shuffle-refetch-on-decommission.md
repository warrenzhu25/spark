# Design Doc: In-Task Batch Refetch of Migrated Shuffle Blocks on Executor Decommissioning

**Author:** Warren Zhu (`warrenzhu25`)  
**Target Component:** Apache Spark Core (`common/utils`, `core`)  
**Implementation Branch:** `feat/shuffle-refetch-on-decommission` (based on `apache/spark@master`)  
**Target Codebase:** Apache Spark `master` (5.0.0-SNAPSHOT / 4.x)

---

## 1. Problem Statement & Motivation

Apache Spark supports graceful executor decommissioning (`spark.decommission.enabled`, `spark.storage.decommission.shuffleBlocks.enabled`) to preserve shuffle data on spot/preemptible instances and during dynamic downscaling. When an executor is decommissioned:

1. `BlockManagerDecommissioner` migrates stored shuffle blocks to healthy peer executors (or fallback storage).
2. Peer executors report the relocated blocks to the driver, which updates `MapOutputTrackerMaster` via `ShuffleStatus.updateMapOutput(mapId, newBmAddress)` (and with `SPARK-41469` + `pendingMigratedOutputs` buffering already in `master`, finished map tasks are no longer needlessly rerun and racing migrations are preserved).

**However, a critical gap remains for already-running reduce tasks:**
- Reduce tasks fetch their `blocksByAddress` map from `MapOutputTrackerWorker` **once at task startup** (in `BlockStoreShuffleReader.read()`).
- If an upstream executor finishes decommissioning and exits *after* a reduce task obtained its `blocksByAddress` snapshot, the reduce task still attempts to fetch from the old (now dead) executor address.
- `NettyBlockTransferService` detects the dead executor and throws `ExecutorDeadException`, which `ShuffleBlockFetcherIterator` immediately converts into `FailureFetchResult` -> `FetchFailedException`.
- **Result:** The entire reduce task fails and triggers an avoidable **stage retry**, even though the migrated shuffle blocks are already intact on a healthy peer executor and their new locations are already registered in `MapOutputTrackerMaster`.

---

## 2. Goals & Non-Goals

### Goals
- **Eliminate avoidable `FetchFailedException` and stage retries** when a reduce task fails to fetch shuffle blocks from a *decommissioned* executor whose shuffle data has been migrated.
- **Batch-level failure handling (zero per-block failure tracking state):** Treat all un-delivered blocks of a failed request to a decommissioned executor as a single atomic batch instead of tracking per-block failure callbacks one by one.
- **Reuse existing `ShuffleBlockFetcherIterator.fallbackFetch` machinery** (the same proven path used by Push-Based Shuffle) to seamlessly re-fetch migrated blocks from their new locations (local, host-local, or remote) within the same task.
- **Zero impact on non-decommission failures:** Crashed/OOM-killed executors still fail fast with `FetchFailedException` as today.
- **Safe opt-in rollout:** Disabled by default (`spark.storage.decommission.fetchMigratedBlocks.enabled = false`).

### Non-Goals & Known Scope
- Changing shuffle migration scheduling or target selection in `BlockManagerDecommissioner`.
- Handling External Shuffle Service (ESS) deployments (automatically disabled when `spark.shuffle.service.enabled = true`).
- Mid-transfer disconnects before the driver has marked the executor dead still fall back to standard `FetchFailedException` (the refetch path triggers when `NettyBlockTransferService` catches `IOException` and driver confirms `isAlive = false, isDecommissioned = true`).

---

## 3. Key Design Simplifications vs. Earlier 2023 Prototype

- **Single-shot batch failure handling in `ShuffleBlockFetcherIterator`:** The 2023 prototype maintained a per-block `failedDecommissionedBlocks` set and called `handleMigratedBlock` in both `onBlockFetchFailure` and `onBlockFetchSuccess` until `remainingBlocks` became empty. The new design handles the entire request on the *first* `ExecutorDeadException(isDecommissioned = true)` callback by atomically capturing `(remainingBlocks ++ deferredBlocks)`, adding all of them to the request-local `failedBlocks` set (so subsequent per-block callbacks from `OneForOneBlockFetcher.failRemainingBlocks` are automatically ignored via `alreadyFailed`), and enqueuing a single `BlockMigratedFailureResult`.
- **Targeted conditional MapStatus refresh:** Replaces the 2023 prototype's global `MapOutputTrackerWorker.incrementEpoch()` (which evicted *all* shuffles cached on the executor) with `refreshMapStatuses(shuffleId, staleAddress)`. Under `fetchingLock`, this evicts only the affected `shuffleId` and only if `staleAddress` is still present in the local cache, preventing thundering herds across concurrent tasks on the same executor and leaving unrelated shuffles untouched.
- **Contiguous `mapIndex` range coalescing:** Replaces the full-shuffle scan `getMapSizesByExecutorId(shuffleId, 0, Int.MaxValue, ...)` by coalescing unique failed `mapIndex` values into contiguous `[startIdx, endIdx)` ranges. This avoids `O(allMaps)` work and prevents spurious `MetadataFetchFailedException` from unrelated lost mappers (critical for AQE skew splits).
- **Full `ShuffleBlockBatchId` support:** Handles continuous batch fetch using exclusive `[startReduceId, endReduceId)` bounds and tolerates zero-sized partition gaps within a merged batch.
- **Bounded chained-decommission retries:** Tracks retry counts per `mapIndex` (`migratedMapRefetchCounts`), which is invariant to `ShuffleBlockBatchId` splitting/re-merging, capped at `maxRetries` (default `3`).
- **Bounded driver memory:** Replaces the unbounded `decommissionedExecutorIdSet` in `BlockManagerMasterEndpoint` with a bounded `LinkedHashMap` (max 10,000 entries) and clears stale state if an executor ID re-registers.
- **Cleanly aligned with `master`:** Drops `TaskSetManager` and `ShuffleStatus` changes that have already landed upstream (`SPARK-41469`, `mapIdToMapIndex`, `pendingMigratedOutputs`).

---

## 4. Architecture & Step-by-Step Execution Flow

### End-to-End Execution Steps
1. **Fetch fails on Netty I/O thread:** A reduce task's `NettyBlockTransferService.fetchBlocks` attempt to Executor A fails with `IOException` because Executor A has completed decommissioning and shut down.
2. **Driver liveness & decommission check:** `NettyBlockTransferService` sends `GetExecutorLiveness(execA)` to `BlockManagerMasterEndpoint`. The driver replies with `ExecutorLiveness(isAlive = false, isDecommissioned = true)`, so `NettyBlockTransferService` throws `ExecutorDeadException(..., isDecommissioned = true)`.
3. **Single-shot batch failure capture:** `OneForOneBlockFetcher` / `RetryingBlockTransferor` invokes `onBlockFetchFailure` for the first remaining block in the request. Because `fetchMigratedBlocks` is enabled and `e.isDecommissioned` is `true`, `ShuffleBlockFetcherIterator` atomically captures all `(remainingBlocks ++ deferredBlocks)` into a `failedBatch: Map[String, Int]` (block name -> `mapIndex`) with total `failedSize: Long`, clears `remainingBlocks` and `deferredBlocks`, adds all batch keys to the request-local `failedBlocks` set, and enqueues a single `BlockMigratedFailureResult(address, failedSize, failedBatch)` onto `results`.
4. **Automatic deduplication of remaining callbacks:** All remaining per-block `onBlockFetchFailure` callbacks for that failed request immediately hit `alreadyFailed` in `ShuffleBlockFetcherIterator` and return as no-ops.
5. **Task-thread handling:** The reduce task thread dequeues `BlockMigratedFailureResult` in `ShuffleBlockFetcherIterator.next()`, releases in-flight accounting (`numBlocksInFlightPerAddress`, `bytesInFlight`, `reqsInFlight`, `numBlocksToFetch`), and invokes `refetchMigratedBlocks(address, failedBlocks)`.
6. **Retry cap check:** `refetchMigratedBlocks` checks `migratedMapRefetchCounts(mapIndex)` against `maxMigratedBlockRefetchAttempts`. If any map index has exceeded the cap (e.g., across chained decommissions), it synchronously calls `throwFetchFailedException(...)` to fall back to standard stage retry.
7. **Targeted MapStatus refresh & coalesced lookup:** The task thread computes `[startReduceId, endReduceId)` (treating `ShuffleBlockBatchId.endReduceId` as exclusive), coalesces the sorted unique `mapIndex` values into contiguous `[startIdx, endIdx)` ranges, calls `mapOutputTracker.refreshMapStatuses(shuffleId, address)` (a no-op if another task on the same executor already refreshed past `address`), and queries `getMapSizesByExecutorId` only for those contiguous ranges.
8. **Verification & fallback fetch:**
   - The executor filters results to `bm != address` matching the expected individual `ShuffleBlockId` names.
   - For each failed `ShuffleBlockId`, its exact block must be present; for each failed `ShuffleBlockBatchId`, at least one constituent block in `[startReduceId, endReduceId)` must be present (tolerating zero-sized partition gaps omitted by `convertMapStatuses`).
   - If **any** failed block is missing (migration failed or timed out before exit), the task thread synchronously calls `throwFetchFailedException(...)`.
   - If **all** failed blocks are resolved, the task thread invokes existing `fallbackFetch(migratedByBm.iterator)`, which partitions the migrated blocks into local, host-local, and remote fetch requests (re-merging batches if `doBatchFetch` is enabled) and completes the task with zero stage retries.

### Component-by-Component Changes
- **`common/utils/.../SparkException.scala`:** Add `isDecommissioned: Boolean = false` to `ExecutorDeadException` (default preserves source compatibility).
- **`BlockManagerMessages.scala` & `BlockManagerMasterEndpoint.scala`:** Add `GetExecutorLiveness(executorId)` -> `ExecutorLiveness(isAlive, isDecommissioned)` while keeping `IsExecutorAlive` intact. Track decommissioned executor IDs in a bounded `LinkedHashMap` (max 10,000 entries); record on `removeBlockManager` when present in `decommissioningBlockManagerSet`, and remove on `register()`.
- **`NettyBlockTransferService.scala`:** On `IOException`, query `GetExecutorLiveness(execId)` and propagate `isDecommissioned` into `ExecutorDeadException`.
- **`MapOutputTracker.scala`:** Add `refreshMapStatuses(shuffleId, staleAddress)` (no-op on `MapOutputTrackerMaster`; conditional eviction under `fetchingLock` on `MapOutputTrackerWorker`).
- **`BlockStoreShuffleReader.scala`:** Enable `fetchMigratedBlocks` only when `!SHUFFLE_SERVICE_ENABLED && DECOMMISSION_ENABLED && STORAGE_DECOMMISSION_ENABLED && STORAGE_DECOMMISSION_SHUFFLE_BLOCKS_ENABLED && STORAGE_DECOMMISSION_FETCH_MIGRATED_BLOCKS_ENABLED`.
- **`ShuffleBlockFetcherIterator.scala`:** Implement batch `BlockMigratedFailureResult` capture and synchronous task-thread `refetchMigratedBlocks`.

---

## 5. Configuration

| Config | Default | Visibility | Description |
|---|---|---|---|
| `spark.storage.decommission.fetchMigratedBlocks.enabled` | `false` | Public | Re-fetch migrated shuffle blocks in-task when a source executor is decommissioned (requires shuffle decommission without ESS). |
| `spark.storage.decommission.fetchMigratedBlocks.maxRetries` | `3` (`>= 1`) | Internal | Max in-task refetch attempts per map index across chained executor decommissions before falling back to `FetchFailedException`. |

---

## 6. Verification & Review Status

- **3-Model Independent Code Review** completed (Claude Opus 5.5, Claude Fable 5.2, Gemini 4 Neon) — all blocking findings resolved (exclusive `ShuffleBlockBatchId.endReduceId` + empty-gap handling, contiguous `mapIndex` range coalescing, `mapIndex`-keyed retry cap, bounded `decommissionedExecutorIds` with re-register cleanup, direct `throwFetchFailedException`).
- **Unit Tests Passing (64/64):**
  - `NettyBlockTransferServiceSuite`: verifies `GetExecutorLiveness` and `ExecutorDeadException.isDecommissioned` for both `false` and `true`.
  - `ShuffleBlockFetcherIteratorSuite`: covers batch refetch from decommissioned executor, partial request success + remaining batch refetch, missing migrated block fallback, chained decommission `maxRetries` cap, `ShuffleBlockBatchId` exclusive range & neighbor isolation, and negative cases (`fetchMigratedBlocks = false` and `isDecommissioned = false`).

---

## 7. Ready-to-Paste JIRA Reopen Comment

> Hi folks,
>
> Could we please reopen this JIRA? I would like to revive this work and submit an updated PR against current `master`.
>
> **Why this is still needed:**
> Even with `SPARK-41469` and `pendingMigratedOutputs` buffering now in `master`, already-running reduce tasks still hold the stale `blocksByAddress` snapshot fetched at task startup. When an upstream executor finishes decommissioning and exits after migrating its shuffle blocks, those reduce tasks hit `ExecutorDeadException` -> `FetchFailedException` and trigger avoidable task/stage retries even though the migrated blocks are already available on healthy peers in `MapOutputTrackerMaster`.
>
> **Updated Design (rebased & simplified on latest `master`):**
> - **Batch-level failure handling:** On the first `ExecutorDeadException(isDecommissioned = true)` callback for a request, `ShuffleBlockFetcherIterator` handles all remaining/deferred blocks of that request as a single atomic batch and marks them in `failedBlocks` so subsequent per-block callbacks are ignored — eliminating per-block failure tracking state.
> - **Targeted conditional refresh:** `MapOutputTrackerWorker.refreshMapStatuses(shuffleId, staleAddress)` evicts only the affected `shuffleId` and only if `staleAddress` is still cached (avoiding global epoch invalidation and concurrent-task thundering herds).
> - **Narrowed map-index queries & full batch-fetch support:** Coalesces failed `mapIndex` values into contiguous ranges (safe for AQE skew splits), handles `ShuffleBlockBatchId` with exclusive `endReduceId` and zero-sized partition gaps, bounds chained-decommission retries per `mapIndex`, and caps `BlockManagerMasterEndpoint`'s decommissioned executor tracking set.
>
> Design doc link: https://github.com/warrenzhu25/spark/blob/feat/shuffle-refetch-on-decommission/docs/design-shuffle-refetch-on-decommission.md
>
> The updated implementation and unit tests are ready on top of `master`; happy to open the PR once this ticket is reopened and we align on the design. Thanks!
