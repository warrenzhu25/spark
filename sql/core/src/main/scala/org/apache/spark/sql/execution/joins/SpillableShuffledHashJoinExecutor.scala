/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.execution.joins

import java.io.{BufferedInputStream, Closeable, File, FileInputStream, InputStream, IOException}
import java.util.BitSet
import java.util.concurrent.TimeUnit.NANOSECONDS

import scala.collection.mutable.HashSet
import scala.util.control.NonFatal

import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.executor.ShuffleWriteMetrics
import org.apache.spark.memory.SparkOutOfMemoryError
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, BoundReference, Expression, GenericInternalRow, JoinedRow, NullsFirst, Predicate, RowOrdering, SortOrder, SortPrefix, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.{ExternalAppendOnlyUnsafeRowArray, SortPrefixUtils, UnsafeExternalRowSorter, UnsafeRowSerializer}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.{DataType, LongType, StructType}
import org.apache.spark.storage.{DiskBlockObjectWriter, TempLocalBlockId}
import org.apache.spark.unsafe.hash.Murmur3_x86_32
import org.apache.spark.unsafe.map.BytesToBytesMap

/**
 * Result of [[SpillableShuffledHashJoinExecutor.tryBuildInMemory]].
 */
private[joins] sealed trait SpillableBuildResult {
  def isSpilled: Boolean
  def hashedRelation: HashedRelation
}

private[joins] object SpillableBuildResult {
  final case class InMemory(hashedRelation: HashedRelation) extends SpillableBuildResult {
    override def isSpilled: Boolean = false
  }

  sealed trait SpilledResult extends SpillableBuildResult {
    override def isSpilled: Boolean = true
    override def hashedRelation: HashedRelation = null
    def pendingBuildRow: UnsafeRow
  }

  final case class Spilled(
      binaryMap: BytesToBytesMap,
      pendingBuildRow: UnsafeRow) extends SpilledResult

  final case class SpilledLong(
      longMap: LongToUnsafeRowMap,
      pendingBuildRow: UnsafeRow) extends SpilledResult
}

private[joins] object SpillableShuffledHashJoinExecutor {
  /**
   * Single source of truth for whether the spillable executor builds a [[LongHashedRelation]]
   * (supporting primitive `long` lookups in Whole-Stage Codegen) instead of
   * [[UnsafeHashedRelation]]. Matches [[HashedRelation.apply]].
   */
  def supportsLongMap(buildBoundKeys: Seq[Expression], allowsNullKey: Boolean): Boolean = {
    buildBoundKeys.length == 1 && buildBoundKeys.head.dataType == LongType && !allowsNullKey
  }
}

/**
 * Serializable, plan-free factory referenced by generated Whole-Stage Codegen classes to
 * instantiate [[SpillableShuffledHashJoinExecutor]] on executors without capturing a
 * [[org.apache.spark.sql.execution.SparkPlan]].
 *
 * All expressions passed here must already have scalar subqueries replaced with literals via
 * `ExecScalarSubquery.replaceWithLiterals`.
 */
private[joins] class SpillableShuffledHashJoinExecutorFactory(
    joinType: JoinType,
    buildSide: BuildSide,
    buildBoundKeys: Vector[Expression],
    streamBoundKeys: Vector[Expression],
    buildOutput: Vector[Attribute],
    streamedOutput: Vector[Attribute],
    output: Vector[Attribute],
    condition: Option[Expression],
    streamedOnlyCondition: Option[Expression],
    restCondition: Option[Expression],
    allowsNullKey: Boolean,
    ignoresDuplicatedKey: Boolean,
    numPartitions: Int,
    maxDepth: Int,
    memoryThreshold: Long,
    smjInMemoryThreshold: Int,
    smjSpillThreshold: Int,
    buildTime: SQLMetric,
    buildDataSize: SQLMetric,
    numOutputRows: SQLMetric,
    spillSize: SQLMetric,
    spilledBuckets: SQLMetric,
    smjFallbackBuckets: SQLMetric) extends Serializable {

  def create(): SpillableShuffledHashJoinExecutor = {
    new SpillableShuffledHashJoinExecutor(
      joinType = joinType,
      buildSide = buildSide,
      buildBoundKeys = buildBoundKeys,
      streamBoundKeys = streamBoundKeys,
      buildOutput = buildOutput,
      streamedOutput = streamedOutput,
      output = output,
      condition = condition,
      streamedOnlyCondition = streamedOnlyCondition,
      restCondition = restCondition,
      allowsNullKey = allowsNullKey,
      ignoresDuplicatedKey = ignoresDuplicatedKey,
      numPartitions = numPartitions,
      maxDepth = maxDepth,
      memoryThreshold = memoryThreshold,
      smjInMemoryThreshold = smjInMemoryThreshold,
      smjSpillThreshold = smjSpillThreshold,
      buildTime = buildTime,
      buildDataSize = buildDataSize,
      numOutputRows = numOutputRows,
      spillSize = spillSize,
      spilledBuckets = spilledBuckets,
      smjFallbackBuckets = smjFallbackBuckets)
  }
}

/**
 * Grace Hash Join spill executor for [[ShuffledHashJoinExec]] with automatic external
 * SortMergeJoin fallback for heavily skewed buckets.
 *
 * Execution flow per partition:
 *  1. In-memory fast path: inserts build rows directly into a [[LongToUnsafeRowMap]] (for single
 *     `LongType` / packed `IntegralType` keys when `!allowsNullKey`) or [[BytesToBytesMap]]. If
 *     the entire build side fits without exceeding execution memory (or `memoryThreshold`), wraps
 *     the map in a [[LongHashedRelation]] or [[UnsafeHashedRelation]] with zero disk I/O.
 *  2. Grace Hash Join spill (`depth < maxDepth`): when page allocation fails or `memoryThreshold`
 *     is reached, drains all already-inserted build rows from the map, frees 100% of map memory,
 *     and fans out build + probe rows into `numPartitions` disk buckets using a depth-specific
 *     Murmur3 hash seed. Each bucket is then replayed independently and deleted immediately.
 *  3. Extreme skew fallback (`depth >= maxDepth`): sorts the skewed bucket's build and probe rows
 *     via [[UnsafeExternalRowSorter]] and runs a streaming external sort-merge join so a single
 *     hot key can never OOM or loop infinitely.
 */
private[joins] class SpillableShuffledHashJoinExecutor(
    joinType: JoinType,
    buildSide: BuildSide,
    buildBoundKeys: Seq[Expression],
    streamBoundKeys: Seq[Expression],
    buildOutput: Seq[Attribute],
    streamedOutput: Seq[Attribute],
    output: Seq[Attribute],
    condition: Option[Expression],
    streamedOnlyCondition: Option[Expression],
    restCondition: Option[Expression],
    allowsNullKey: Boolean,
    ignoresDuplicatedKey: Boolean,
    numPartitions: Int,
    maxDepth: Int,
    memoryThreshold: Long,
    smjInMemoryThreshold: Int,
    smjSpillThreshold: Int,
    buildTime: SQLMetric,
    buildDataSize: SQLMetric,
    numOutputRows: SQLMetric,
    spillSize: SQLMetric,
    spilledBuckets: SQLMetric,
    smjFallbackBuckets: SQLMetric) {

  require(numPartitions >= 2, s"numPartitions must be >= 2, got $numPartitions")
  require(maxDepth >= 0, s"maxDepth must be >= 0, got $maxDepth")

  private val WRITE_BUFFER_SIZE: Int = 32 * 1024
  private val BASE_SEED: Int = 0x517cc1b7
  // Conservative per-bucket heap overhead estimate (32KB write buffer + codec/serializer buffer).
  private val ESTIMATED_WRITER_OVERHEAD_BYTES: Long = 128L * 1024
  private val DEFAULT_SMJ_BUFFER_BYTES_THRESHOLD: Long = 64L * 1024 * 1024
  private val MIN_SMJ_BUFFER_BYTES_THRESHOLD: Long = 1L * 1024 * 1024

  private val buildSchema: StructType = DataTypeUtils.fromAttributes(buildOutput)
  private val streamSchema: StructType = DataTypeUtils.fromAttributes(streamedOutput)
  private val buildNumFields: Int = buildOutput.length
  private val streamNumFields: Int = streamedOutput.length
  private val keyTypes: Seq[DataType] = buildBoundKeys.map(_.dataType)
  private val keysOrderable: Boolean = keyTypes.forall(RowOrdering.isOrderable)
  private val hasResidualCondition: Boolean = condition.isDefined
  private val useLongMap: Boolean =
    SpillableShuffledHashJoinExecutor.supportsLongMap(buildBoundKeys, allowsNullKey)

  private val probeSideIsOuter: Boolean = joinType match {
    case FullOuter => true
    case LeftOuter if buildSide == BuildRight => true
    case LeftSingle if buildSide == BuildRight => true
    case RightOuter if buildSide == BuildLeft => true
    case _ => false
  }

  private val probeSideNeedsNullKeyRows: Boolean = joinType match {
    case LeftAnti | ExistenceJoin(_) => true
    case _ => probeSideIsOuter
  }

  private lazy val boundCondition: InternalRow => Boolean = condition match {
    case Some(cond) =>
      val leftOutput = if (buildSide == BuildLeft) buildOutput else streamedOutput
      val rightOutput = if (buildSide == BuildLeft) streamedOutput else buildOutput
      Predicate.create(cond, leftOutput ++ rightOutput).eval _
    case None => (_: InternalRow) => true
  }

  private val trackedTempFiles = new HashSet[File]()
  private val openStreams = new HashSet[Closeable]()
  private val openMaps = new HashSet[BytesToBytesMap]()
  private val openLongMaps = new HashSet[LongToUnsafeRowMap]()
  private val openRelations = new HashSet[HashedRelation]()
  private val openSorters = new HashSet[UnsafeExternalRowSorter]()
  private val openArrays = new HashSet[ExternalAppendOnlyUnsafeRowArray]()
  private var cleanupRegistered = false

  private[joins] def trackedOpenArrayCount: Int = openArrays.size
  private[joins] def trackedOpenStreamCount: Int = openStreams.size

  private def ensureCleanupRegistered(): Unit = {
    if (!cleanupRegistered) {
      val tc = TaskContext.get()
      if (tc != null) {
        tc.addTaskCompletionListener[Unit](_ => cleanupAllResources())
        cleanupRegistered = true
      }
    }
  }

  def execute(
      streamIter: Iterator[InternalRow],
      buildIter: Iterator[InternalRow]): Iterator[InternalRow] = {
    ensureCleanupRegistered()
    executeRecursive(streamIter, buildIter, depth = 0)
  }

  def close(): Unit = cleanupAllResources()

  private def freeMap(map: BytesToBytesMap): Unit = {
    if (map != null && openMaps.remove(map)) {
      map.free()
    }
  }

  private def freeLongMap(map: LongToUnsafeRowMap): Unit = {
    if (map != null && openLongMaps.remove(map)) {
      map.free()
    }
  }

  private def freeSpilledMap(spilled: SpillableBuildResult.SpilledResult): Unit = spilled match {
    case SpillableBuildResult.Spilled(binaryMap, _) => freeMap(binaryMap)
    case SpillableBuildResult.SpilledLong(longMap, _) => freeLongMap(longMap)
  }

  private def spilledMapBytes(spilled: SpillableBuildResult.SpilledResult): Long = spilled match {
    case SpillableBuildResult.Spilled(binaryMap, _) =>
      if (binaryMap != null) binaryMap.getTotalMemoryConsumption else 0L
    case SpillableBuildResult.SpilledLong(longMap, _) =>
      if (longMap != null) longMap.getTotalMemoryConsumption else 0L
  }

  def closeRelation(relation: HashedRelation): Unit = {
    if (relation != null) {
      openRelations -= relation
      relation.close()
    }
  }

  private def runInMemoryProbe(
      streamIter: Iterator[InternalRow],
      hashed: HashedRelation): Iterator[InternalRow] = {
    if (allowsNullKey) {
      ShuffledHashJoinExec.buildSideOrFullOuterJoin(
        buildSide = buildSide,
        streamBoundKeys = streamBoundKeys,
        buildOutput = buildOutput,
        streamedOutput = streamedOutput,
        output = output,
        condition = condition,
        streamIter = streamIter,
        hashedRelation = hashed,
        numOutputRows = numOutputRows,
        buildDataSize = buildDataSize,
        isFullOuterJoin = joinType == FullOuter)
    } else {
      HashJoin.probeInMemory(
        joinType = joinType,
        streamedBoundKeys = streamBoundKeys,
        buildOutput = buildOutput,
        streamedOutput = streamedOutput,
        output = output,
        condition = condition,
        streamedOnlyCondition = streamedOnlyCondition,
        restCondition = restCondition,
        streamedIter = streamIter,
        hashed = hashed,
        numOutputRows = numOutputRows)
    }
  }

  private def cleanupAllResources(): Unit = {
    openMaps.foreach { m =>
      try {
        m.free()
      } catch {
        case NonFatal(_) => // best-effort free on task completion
      }
    }
    openMaps.clear()
    openLongMaps.foreach { m =>
      try {
        m.free()
      } catch {
        case NonFatal(_) => // best-effort free on task completion
      }
    }
    openLongMaps.clear()
    openRelations.foreach { r =>
      try {
        r.close()
      } catch {
        case NonFatal(_) => // best-effort close on task completion
      }
    }
    openRelations.clear()
    openArrays.foreach { a =>
      try {
        a.clear()
      } catch {
        case NonFatal(_) =>
      }
    }
    openArrays.clear()
    openSorters.foreach { s =>
      try {
        s.cleanupResources()
      } catch {
        case NonFatal(_) =>
      }
    }
    openSorters.clear()
    openStreams.foreach { s =>
      try {
        s.close()
      } catch {
        case NonFatal(_) =>
      }
    }
    openStreams.clear()
    trackedTempFiles.toList.foreach(deleteFile)
    trackedTempFiles.clear()
  }

  private def deleteFile(file: File): Unit = {
    if (file != null) {
      if (!file.exists() || file.delete()) {
        trackedTempFiles -= file
      }
    }
  }

  private def withOnExhausted[T](iter: Iterator[T])(onClose: () => Unit): Iterator[T] =
    new Iterator[T] {
      private var closed = false
      private def closeOnce(): Unit = {
        if (!closed) {
          closed = true
          onClose()
        }
      }
      override def hasNext: Boolean = {
        val more = iter.hasNext
        if (!more) closeOnce()
        more
      }
      // Do not look ahead with iter.hasNext here: the caller may still be reading a reused
      // UnsafeRow buffer or memory backed by the resource closed in onClose().
      override def next(): T = iter.next()
    }

  private def combineRaw(
      joinRow: JoinedRow,
      bRow: InternalRow,
      sRow: InternalRow): InternalRow = buildSide match {
    case BuildLeft => joinRow(bRow, sRow)
    case BuildRight => joinRow(sRow, bRow)
  }

  /**
   * Computes a bounded, deterministic fan-out for Grace Hash Join at the given recursion depth.
   * Decays fan-out at deeper levels and bounds it against configured memoryThreshold so concurrent
   * DiskBlockObjectWriter buffers cannot exhaust JVM heap under tight memory.
   */
  private[joins] def computeFanOut(depth: Int): Int = {
    val depthDecayed =
      if (depth <= 0) numPartitions else math.max(2, numPartitions >> math.min(depth, 30))
    val memoryBounded =
      if (memoryThreshold > 0) {
        math.max(
          2,
          math.min(numPartitions.toLong, memoryThreshold / ESTIMATED_WRITER_OVERHEAD_BYTES).toInt)
      } else {
        numPartitions
      }
    math.max(2, math.min(depthDecayed, memoryBounded))
  }

  private def bucketFor(key: UnsafeRow, depth: Int, fanOut: Int): Int = {
    val seed = BASE_SEED + depth * 0x9e3779b9
    val hash = Murmur3_x86_32.hashUnsafeBytes2(
      key.getBaseObject, key.getBaseOffset, key.getSizeInBytes, seed)
    (hash & 0x7fffffff) % fanOut
  }

  private def toUnsafeRow(row: InternalRow, proj: UnsafeProjection): UnsafeRow = row match {
    case u: UnsafeRow => u
    case other => proj(other)
  }

  private def drainBuildRows(
      spilled: SpillableBuildResult.SpilledResult,
      buildIter: Iterator[InternalRow],
      buildToUnsafe: UnsafeProjection)(consume: UnsafeRow => Unit): Unit = {
    try {
      spilled match {
        case SpillableBuildResult.Spilled(binaryMap, _) if binaryMap != null =>
          val valRow = new UnsafeRow(buildNumFields)
          val mapIter = binaryMap.iterator()
          while (mapIter.hasNext) {
            val loc = mapIter.next()
            valRow.pointTo(loc.getValueBase, loc.getValueOffset, loc.getValueLength)
            consume(valRow)
          }
        case SpillableBuildResult.SpilledLong(longMap, _) if longMap != null =>
          longMap.drainValues(buildNumFields)(consume)
        case _ =>
      }
    } finally {
      freeSpilledMap(spilled)
    }
    if (spilled.pendingBuildRow != null) {
      consume(spilled.pendingBuildRow)
    }
    while (buildIter.hasNext) {
      consume(toUnsafeRow(buildIter.next(), buildToUnsafe))
    }
  }

  /**
   * Attempts to build the entire build side in memory up to `memoryThreshold` (or task memory
   * exhaustion). Uses [[LongToUnsafeRowMap]] -> [[LongHashedRelation]] for single `LongType`
   * (including packed `IntegralType`) keys when `!allowsNullKey`, and [[BytesToBytesMap]] ->
   * [[UnsafeHashedRelation]] otherwise.
   */
  def tryBuildInMemory(buildIter: Iterator[InternalRow]): SpillableBuildResult = {
    ensureCleanupRegistered()
    if (!buildIter.hasNext && !allowsNullKey) {
      return SpillableBuildResult.InMemory(EmptyHashedRelation)
    }
    if (useLongMap) {
      tryBuildLongMapInMemory(buildIter)
    } else {
      tryBuildBytesMapInMemory(buildIter)
    }
  }

  private def tryBuildLongMapInMemory(buildIter: Iterator[InternalRow]): SpillableBuildResult = {
    val startNs = System.nanoTime()
    val tc = TaskContext.get()
    val taskMemoryManager = tc.taskMemoryManager()
    val initialCapacity =
      if (memoryThreshold > 0) {
        math.max(16L, math.min(1024L, memoryThreshold / 64L)).toInt
      } else {
        1024
      }
    val initialPageBytes =
      if (memoryThreshold > 0) {
        val half = math.max(4096L, memoryThreshold / 2)
        math.min(LongToUnsafeRowMap.INITIAL_PAGE_SIZE_BYTES, half)
      } else {
        LongToUnsafeRowMap.INITIAL_PAGE_SIZE_BYTES
      }

    val longMap = try {
      new LongToUnsafeRowMap(
        taskMemoryManager, initialCapacity, ignoresDuplicatedKey, initialPageBytes)
    } catch {
      case e: SparkOutOfMemoryError if e.getCondition == "UNABLE_TO_ACQUIRE_MEMORY" =>
        buildTime += NANOSECONDS.toMillis(System.nanoTime() - startNs)
        return SpillableBuildResult.SpilledLong(null, null)
    }
    openLongMaps += longMap

    val buildToUnsafe = UnsafeProjection.create(buildSchema)
    val buildKeyGen = UnsafeProjection.create(buildBoundKeys)
    var spilled = false
    var pendingBuildRow: UnsafeRow = null

    try {
      while (buildIter.hasNext && !spilled) {
        val unsafeRow = toUnsafeRow(buildIter.next(), buildToUnsafe)
        val key = buildKeyGen(unsafeRow)
        if (!key.isNullAt(0)) {
          val inserted = longMap.tryAppend(key.getLong(0), unsafeRow, memoryThreshold)
          if (!inserted) {
            pendingBuildRow = unsafeRow.copy()
            spilled = true
          }
        }
      }
      if (!spilled) {
        if (longMap.getNumValues == 0) {
          freeLongMap(longMap)
          buildTime += NANOSECONDS.toMillis(System.nanoTime() - startNs)
          return SpillableBuildResult.InMemory(EmptyHashedRelation)
        }
        longMap.optimize(if (memoryThreshold > 0) memoryThreshold else Long.MaxValue)
        val rel = new LongHashedRelation(buildNumFields, longMap)
        openRelations += rel
        openLongMaps -= longMap
        buildTime += NANOSECONDS.toMillis(System.nanoTime() - startNs)
        buildDataSize += rel.estimatedSize
        return SpillableBuildResult.InMemory(rel)
      }
    } catch {
      case t: Throwable =>
        try {
          freeLongMap(longMap)
        } catch {
          case NonFatal(suppressed) => t.addSuppressed(suppressed)
        }
        throw t
    }

    buildTime += NANOSECONDS.toMillis(System.nanoTime() - startNs)
    SpillableBuildResult.SpilledLong(longMap, pendingBuildRow)
  }

  private def tryBuildBytesMapInMemory(buildIter: Iterator[InternalRow]): SpillableBuildResult = {
    val startNs = System.nanoTime()
    val tc = TaskContext.get()
    val taskMemoryManager = tc.taskMemoryManager()
    val pageSizeBytes = SparkEnv.get.memoryManager.pageSizeBytes
    val initialPageBytes =
      if (memoryThreshold > 0) {
        val half = math.max(4096L, memoryThreshold / 2)
        math.min(UnsafeHashedRelation.INITIAL_PAGE_SIZE_BYTES, half)
      } else {
        UnsafeHashedRelation.INITIAL_PAGE_SIZE_BYTES
      }

    val binaryMap = new BytesToBytesMap(
      taskMemoryManager,
      1024,
      pageSizeBytes,
      initialPageBytes)
    openMaps += binaryMap

    val buildToUnsafe = UnsafeProjection.create(buildSchema)
    val buildKeyGen = UnsafeProjection.create(buildBoundKeys)
    var spilled = false
    var pendingBuildRow: UnsafeRow = null

    try {
      while (buildIter.hasNext && !spilled) {
        val unsafeRow = toUnsafeRow(buildIter.next(), buildToUnsafe)
        val key = buildKeyGen(unsafeRow)
        if (!key.anyNull || allowsNullKey) {
          val loc = binaryMap.lookup(key.getBaseObject, key.getBaseOffset, key.getSizeInBytes)
          if (!(ignoresDuplicatedKey && loc.isDefined)) {
            val overThreshold =
              memoryThreshold > 0 && binaryMap.getTotalMemoryConsumption >= memoryThreshold
            val inserted = !overThreshold && loc.append(
              key.getBaseObject, key.getBaseOffset, key.getSizeInBytes,
              unsafeRow.getBaseObject, unsafeRow.getBaseOffset, unsafeRow.getSizeInBytes)
            if (!inserted) {
              pendingBuildRow = unsafeRow.copy()
              spilled = true
            }
          }
        }
      }
    } catch {
      case t: Throwable =>
        try {
          freeMap(binaryMap)
        } catch {
          case NonFatal(suppressed) => t.addSuppressed(suppressed)
        }
        throw t
    }

    buildTime += NANOSECONDS.toMillis(System.nanoTime() - startNs)
    if (!spilled) {
      buildDataSize += binaryMap.getTotalMemoryConsumption
      val hashed: HashedRelation =
        if (binaryMap.numValues() == 0 && !allowsNullKey) {
          freeMap(binaryMap)
          EmptyHashedRelation
        } else {
          val rel = new UnsafeHashedRelation(buildBoundKeys.size, buildNumFields, binaryMap)
          openRelations += rel
          openMaps -= binaryMap
          rel
        }
      SpillableBuildResult.InMemory(hashed)
    } else {
      SpillableBuildResult.Spilled(binaryMap, pendingBuildRow)
    }
  }

  /**
   * Completes a spilled build via Grace Hash Join or external SMJ fallback. Always frees
   * the spilled map before returning the output iterator (either eagerly during spill drain
   * or on error).
   */
  def finishSpill(
      buildResult: SpillableBuildResult,
      streamIter: Iterator[InternalRow],
      remainingBuildIter: Iterator[InternalRow],
      depth: Int = 0): Iterator[InternalRow] = {
    val spilled: SpillableBuildResult.SpilledResult = buildResult match {
      case s: SpillableBuildResult.SpilledResult => s
      case other =>
        throw new IllegalArgumentException(
          s"Expected SpillableBuildResult.SpilledResult, got ${other.getClass.getSimpleName}")
    }

    if (depth >= maxDepth) {
      if (!keysOrderable) {
        freeSpilledMap(spilled)
        throw new IllegalStateException(
          "ShuffledHashJoin spill exceeded maxDepth for non-orderable join keys " +
            s"(${keyTypes.mkString(", ")}), which cannot fall back to external SortMergeJoin.")
      }
      smjFallbackBuckets += 1
      return executeExternalSmjFallback(spilled, remainingBuildIter, streamIter)
    }

    spilledBuckets += 1
    executeGraceSpill(spilled, remainingBuildIter, streamIter, depth)
  }

  private def executeRecursive(
      streamIter: Iterator[InternalRow],
      buildIter: Iterator[InternalRow],
      depth: Int): Iterator[InternalRow] = {
    tryBuildInMemory(buildIter) match {
      case SpillableBuildResult.InMemory(hashed) =>
        withOnExhausted(runInMemoryProbe(streamIter, hashed)) { () =>
          closeRelation(hashed)
        }
      case spilled: SpillableBuildResult.SpilledResult =>
        finishSpill(spilled, streamIter, buildIter, depth)
    }
  }

  private def openBucketWriter(numFields: Int): BucketWriter = {
    val blockManager = SparkEnv.get.blockManager
    val (blockId, file) = blockManager.diskBlockManager.createTempLocalBlock()
    trackedTempFiles += file
    val serializer = new UnsafeRowSerializer(numFields).newInstance()
    val writeMetrics = new ShuffleWriteMetrics()
    val writer = blockManager.getDiskWriter(
      blockId, file, serializer, WRITE_BUFFER_SIZE, writeMetrics)
    new BucketWriter(blockId, file, writer, writeMetrics)
  }

  private[joins] def readBucket(bucket: SpillBucket, numFields: Int): Iterator[UnsafeRow] = {
    if (bucket == null || bucket.rowCount == 0) {
      return Iterator.empty
    }
    if (!bucket.file.exists()) {
      throw new IOException(
        s"Spill bucket file missing: ${bucket.file} (expected ${bucket.rowCount} rows)")
    }
    val blockManager = SparkEnv.get.blockManager
    val serializer = new UnsafeRowSerializer(numFields).newInstance()
    val rawStream = new BufferedInputStream(new FileInputStream(bucket.file), WRITE_BUFFER_SIZE)
    var activeStream: InputStream = rawStream
    val deserStream = try {
      val wrapped = blockManager.serializerManager.wrapStream(bucket.blockId, rawStream)
      activeStream = wrapped
      serializer.deserializeStream(wrapped)
    } catch {
      case t: Throwable =>
        try {
          activeStream.close()
        } catch {
          case NonFatal(suppressed) => t.addSuppressed(suppressed)
        } finally {
          deleteFile(bucket.file)
        }
        throw t
    }
    openStreams += deserStream
    var streamClosed = false
    def closeBucketStream(primaryErr: Throwable = null): Unit = {
      if (!streamClosed) {
        streamClosed = true
        openStreams -= deserStream
        try {
          deserStream.close()
        } catch {
          case NonFatal(suppressed) if primaryErr != null =>
            primaryErr.addSuppressed(suppressed)
        } finally {
          deleteFile(bucket.file)
        }
      }
    }
    var rowsRead = 0L
    val baseIter = try {
      deserStream.asKeyValueIterator.map { kv =>
        rowsRead += 1L
        kv._2.asInstanceOf[UnsafeRow]
      }
    } catch {
      case t: Throwable =>
        closeBucketStream(t)
        throw t
    }
    val checkedIter = new Iterator[UnsafeRow] {
      override def hasNext: Boolean = {
        val more = try {
          baseIter.hasNext
        } catch {
          case t: Throwable =>
            closeBucketStream(t)
            throw t
        }
        if (!more && rowsRead != bucket.rowCount) {
          val ioe = new IOException(
            s"Spill bucket truncated: ${bucket.file} (read $rowsRead rows, " +
              s"expected ${bucket.rowCount})")
          closeBucketStream(ioe)
          throw ioe
        }
        more
      }
      override def next(): UnsafeRow = {
        try {
          baseIter.next()
        } catch {
          case t: Throwable =>
            closeBucketStream(t)
            throw t
        }
      }
    }
    withOnExhausted(checkedIter)(() => closeBucketStream())
  }

  private def finishWriters(
      writers: Array[BucketWriter],
      nullWriter: BucketWriter): (Array[SpillBucket], SpillBucket) = {
    val buckets = writers.map(w => if (w == null) null else finishBucket(w))
    val nullBucket = if (nullWriter == null) null else finishBucket(nullWriter)
    (buckets, nullBucket)
  }

  private def revertWriters(writers: Array[BucketWriter], nullWriter: BucketWriter): Unit = {
    writers.foreach(w => if (w != null) w.revertQuietly())
    if (nullWriter != null) nullWriter.revertQuietly()
  }

  private def executeGraceSpill(
      spilled: SpillableBuildResult.SpilledResult,
      buildIter: Iterator[InternalRow],
      streamIter: Iterator[InternalRow],
      depth: Int): Iterator[InternalRow] = {
    val fanOut = computeFanOut(depth)
    val (buildBuckets, nullBuildBucket, streamToUnsafe, streamKeyGen) = try {
      val buildToUnsafe = UnsafeProjection.create(buildSchema)
      val streamToUnsafe = UnsafeProjection.create(streamSchema)
      val buildKeyGen = UnsafeProjection.create(buildBoundKeys)
      val streamKeyGen = UnsafeProjection.create(streamBoundKeys)

      val buildWriters = new Array[BucketWriter](fanOut)
      var nullBuildWriter: BucketWriter = null
      val (bBuckets, nullBBucket) = try {
        val mapBytes = spilledMapBytes(spilled)
        drainBuildRows(spilled, buildIter, buildToUnsafe) { row =>
          val key = buildKeyGen(row)
          if (key.anyNull) {
            if (allowsNullKey) {
              if (nullBuildWriter == null) nullBuildWriter = openBucketWriter(buildNumFields)
              nullBuildWriter.write(row)
            }
          } else {
            val b = bucketFor(key, depth, fanOut)
            if (buildWriters(b) == null) buildWriters(b) = openBucketWriter(buildNumFields)
            buildWriters(b).write(row)
          }
        }
        val tc = TaskContext.get()
        if (tc != null) {
          tc.taskMetrics().incMemoryBytesSpilled(mapBytes)
        }
        finishWriters(buildWriters, nullBuildWriter)
      } catch {
        case t: Throwable =>
          revertWriters(buildWriters, nullBuildWriter)
          throw t
      }
      (bBuckets, nullBBucket, streamToUnsafe, streamKeyGen)
    } catch {
      case t: Throwable =>
        try {
          freeSpilledMap(spilled)
        } catch {
          case NonFatal(suppressed) => t.addSuppressed(suppressed)
        }
        throw t
    }

    val probeWriters = new Array[BucketWriter](fanOut)
    var unmatchedProbeWriter: BucketWriter = null
    val (probeBuckets, unmatchedProbeBucket) = try {
      while (streamIter.hasNext) {
        val row = toUnsafeRow(streamIter.next(), streamToUnsafe)
        val key = streamKeyGen(row)
        if (key.anyNull) {
          if (probeSideNeedsNullKeyRows) {
            if (unmatchedProbeWriter == null) {
              unmatchedProbeWriter = openBucketWriter(streamNumFields)
            }
            unmatchedProbeWriter.write(row)
          }
        } else {
          val b = bucketFor(key, depth, fanOut)
          val bBucket = buildBuckets(b)
          if (bBucket == null || bBucket.rowCount == 0) {
            // Skip spilling probe rows whose build bucket is empty: drop immediately when
            // unmatched probe rows are not emitted, or coalesce into the single unmatched writer.
            if (probeSideNeedsNullKeyRows) {
              if (unmatchedProbeWriter == null) {
                unmatchedProbeWriter = openBucketWriter(streamNumFields)
              }
              unmatchedProbeWriter.write(row)
            }
          } else {
            if (probeWriters(b) == null) probeWriters(b) = openBucketWriter(streamNumFields)
            probeWriters(b).write(row)
          }
        }
      }
      finishWriters(probeWriters, unmatchedProbeWriter)
    } catch {
      case t: Throwable =>
        revertWriters(probeWriters, unmatchedProbeWriter)
        throw t
    }

    val nullBuildIter =
      if (nullBuildBucket != null) {
        Iterator.single(()).flatMap(_ =>
          emitUnmatchedBuildRows(readBucket(nullBuildBucket, buildNumFields)))
      } else {
        Iterator.empty
      }
    val unmatchedProbeIter =
      if (unmatchedProbeBucket != null) {
        Iterator.single(()).flatMap(_ =>
          emitUnmatchedProbeRows(readBucket(unmatchedProbeBucket, streamNumFields)))
      } else {
        Iterator.empty
      }

    val bucketIters = (0 until fanOut).iterator.flatMap { b =>
      val bBucket = buildBuckets(b)
      val pBucket = probeBuckets(b)
      val bEmpty = bBucket == null || bBucket.rowCount == 0
      val pEmpty = pBucket == null || pBucket.rowCount == 0
      if (bEmpty && pEmpty) {
        Iterator.empty
      } else if (bEmpty) {
        if (probeSideNeedsNullKeyRows) {
          emitUnmatchedProbeRows(readBucket(pBucket, streamNumFields))
        } else {
          deleteFile(pBucket.file)
          Iterator.empty
        }
      } else if (pEmpty) {
        if (allowsNullKey) {
          emitUnmatchedBuildRows(readBucket(bBucket, buildNumFields))
        } else {
          deleteFile(bBucket.file)
          Iterator.empty
        }
      } else {
        executeRecursive(
          readBucket(pBucket, streamNumFields),
          readBucket(bBucket, buildNumFields),
          depth + 1)
      }
    }

    nullBuildIter ++ unmatchedProbeIter ++ bucketIters
  }

  private def finishBucket(w: BucketWriter): SpillBucket = {
    val bucket = w.finish()
    spillSize += bucket.bytesWritten
    val tc = TaskContext.get()
    if (tc != null) {
      tc.taskMetrics().incDiskBytesSpilled(bucket.bytesWritten)
    }
    bucket
  }

  private def emitUnmatchedBuildRows(rows: Iterator[UnsafeRow]): Iterator[InternalRow] = {
    val joinRow = new JoinedRow
    val streamNullRow = new GenericInternalRow(streamNumFields)
    val resultProj = UnsafeProjection.create(output, output)
    rows.map { bRow =>
      numOutputRows += 1
      resultProj(combineRaw(joinRow, bRow, streamNullRow))
    }
  }

  private def emitUnmatchedProbeRows(rows: Iterator[UnsafeRow]): Iterator[InternalRow] = {
    val joinRow = new JoinedRow
    val buildNullRow = new GenericInternalRow(buildNumFields)
    val falseRow = new GenericInternalRow(Array[Any](false))
    val resultProj = UnsafeProjection.create(output, output)
    joinType match {
      case LeftAnti =>
        rows.map { pRow =>
          numOutputRows += 1
          resultProj(pRow)
        }
      case ExistenceJoin(_) =>
        rows.map { pRow =>
          numOutputRows += 1
          resultProj(joinRow(pRow, falseRow))
        }
      case _ =>
        rows.map { pRow =>
          numOutputRows += 1
          resultProj(combineRaw(joinRow, buildNullRow, pRow))
        }
    }
  }

  /**
   * External Sort-Merge Join fallback for heavily skewed buckets that still cannot fit in memory
   * at `depth >= maxDepth`. Uses [[UnsafeExternalRowSorter]] so memory stays strictly bounded.
   */
  private def executeExternalSmjFallback(
      spilled: SpillableBuildResult.SpilledResult,
      buildIter: Iterator[InternalRow],
      streamIter: Iterator[InternalRow]): Iterator[InternalRow] = {
    val (spilledBuildBucket, streamToUnsafe) = try {
      val buildToUnsafe = UnsafeProjection.create(buildSchema)
      val streamToUnsafe = UnsafeProjection.create(streamSchema)

      // Drain and free spilled map to a temp disk bucket BEFORE constructing external sorters so
      // the sorters do not OOM while the map still holds execution memory.
      val spillWriter = openBucketWriter(buildNumFields)
      val bucket = try {
        val mapBytes = spilledMapBytes(spilled)
        drainBuildRows(spilled, buildIter, buildToUnsafe)(spillWriter.write)
        val tc = TaskContext.get()
        if (tc != null) {
          tc.taskMetrics().incMemoryBytesSpilled(mapBytes)
        }
        finishBucket(spillWriter)
      } catch {
        case t: Throwable =>
          spillWriter.revertQuietly()
          throw t
      }
      (bucket, streamToUnsafe)
    } catch {
      case t: Throwable =>
        try {
          freeSpilledMap(spilled)
        } catch {
          case NonFatal(suppressed) => t.addSuppressed(suppressed)
        }
        throw t
    }

    val buildSorter = createExternalSorter(buildSchema, buildBoundKeys)
    openSorters += buildSorter
    val buildSpillIter = readBucket(spilledBuildBucket, buildNumFields)
    while (buildSpillIter.hasNext) {
      buildSorter.insertRow(buildSpillIter.next())
    }
    val sortedBuild = buildSorter.sort()

    val streamSorter = createExternalSorter(streamSchema, streamBoundKeys)
    openSorters += streamSorter
    while (streamIter.hasNext) {
      streamSorter.insertRow(toUnsafeRow(streamIter.next(), streamToUnsafe))
    }
    val sortedStream = streamSorter.sort()

    val cleanupSorters = () => {
      var firstErr: Throwable = null
      for (sorter <- Seq(buildSorter, streamSorter)) {
        try {
          sorter.cleanupResources()
          openSorters -= sorter
        } catch {
          case t: Throwable =>
            if (firstErr == null) firstErr = t else firstErr.addSuppressed(t)
        }
      }
      if (firstErr != null) throw firstErr
    }

    val keyOrdering = RowOrdering.create(
      keyTypes.zipWithIndex.map { case (dt, idx) =>
        SortOrder(BoundReference(idx, dt, nullable = true), Ascending, NullsFirst, Seq.empty)
      },
      Seq.empty)

    mergeSortedIterators(
      sortedBuild,
      sortedStream,
      UnsafeProjection.create(buildBoundKeys),
      UnsafeProjection.create(streamBoundKeys),
      keyOrdering,
      cleanupSorters)
  }

  private def createExternalSorter(
      schema: StructType,
      keys: Seq[Expression]): UnsafeExternalRowSorter = {
    val sortOrders = keys.map(SortOrder(_, Ascending, NullsFirst, Seq.empty))
    val ordering = RowOrdering.create(sortOrders, Seq.empty)
    val prefixComparator = SortPrefixUtils.getPrefixComparator(sortOrders.head)
    val prefixExpr = SortPrefix(sortOrders.head)
    val prefixProjection = UnsafeProjection.create(Seq(prefixExpr))
    val prefixComputer = new UnsafeExternalRowSorter.PrefixComputer {
      private val result = new UnsafeExternalRowSorter.PrefixComputer.Prefix
      override def computePrefix(row: InternalRow):
          UnsafeExternalRowSorter.PrefixComputer.Prefix = {
        val prefix = prefixProjection.apply(row)
        result.isNull = prefix.isNullAt(0)
        result.value = if (result.isNull) prefixExpr.nullValue else prefix.getLong(0)
        result
      }
    }
    val pageSize = SparkEnv.get.memoryManager.pageSizeBytes
    UnsafeExternalRowSorter.create(
      schema, ordering, prefixComparator, prefixComputer, pageSize, false)
  }

  /**
   * Streaming sort-merge join over sorted `(buildIter, streamIter)` supporting all join types,
   * nullable keys, and non-equi conditions. Uses [[ExternalAppendOnlyUnsafeRowArray]] with
   * bounded byte thresholds for buffering build-side key groups. For equi-only joins, outer-build
   * match tracking uses a single group-level boolean; residual conditions track per-row matches
   * via a lazy [[BitSet]].
   */
  private def mergeSortedIterators(
      sortedBuild: Iterator[InternalRow],
      sortedStream: Iterator[InternalRow],
      buildKeyGen: UnsafeProjection,
      streamKeyGen: UnsafeProjection,
      keyOrdering: Ordering[InternalRow],
      onClose: () => Unit): Iterator[InternalRow] = {
    def nextRow(it: Iterator[InternalRow]): UnsafeRow = {
      if (it.hasNext) it.next().asInstanceOf[UnsafeRow].copy() else null
    }

    val joinRow = new JoinedRow
    val buildNullRow = new GenericInternalRow(buildNumFields)
    val streamNullRow = new GenericInternalRow(streamNumFields)
    val trueRow = new GenericInternalRow(Array[Any](true))
    val falseRow = new GenericInternalRow(Array[Any](false))
    val resultProj = UnsafeProjection.create(output, output)

    def combine(bRow: InternalRow, sRow: InternalRow): InternalRow = {
      resultProj(combineRaw(joinRow, bRow, sRow)).copy()
    }

    def emitProbeOnly(sRow: InternalRow, matched: Boolean): InternalRow = joinType match {
      case LeftSemi => if (matched) resultProj(sRow).copy() else null
      case LeftAnti => if (!matched) resultProj(sRow).copy() else null
      case ExistenceJoin(_) =>
        resultProj(joinRow(sRow, if (matched) trueRow else falseRow)).copy()
      case _ =>
        if (!matched && probeSideIsOuter) combine(buildNullRow, sRow) else null
    }

    var curBuild: UnsafeRow = nextRow(sortedBuild)
    var curStream: UnsafeRow = nextRow(sortedStream)

    val smjBufferBytesThreshold =
      if (memoryThreshold > 0) {
        math.min(
          DEFAULT_SMJ_BUFFER_BYTES_THRESHOLD,
          math.max(MIN_SMJ_BUFFER_BYTES_THRESHOLD, memoryThreshold))
      } else {
        DEFAULT_SMJ_BUFFER_BYTES_THRESHOLD
      }
    val buildGroup = new ExternalAppendOnlyUnsafeRowArray(
      numRowsInMemoryBufferThreshold = smjInMemoryThreshold,
      sizeInBytesInMemoryBufferThreshold = smjBufferBytesThreshold,
      numRowsSpillThreshold = smjSpillThreshold,
      sizeInBytesSpillThreshold = Long.MaxValue)
    openArrays += buildGroup
    // Only allocate a per-row BitSet when outer build tracking must handle residual conditions.
    val matchedBuildBits: BitSet =
      if (allowsNullKey && hasResidualCondition) new BitSet() else null

    // Streaming state for an active matching key group.
    var activeKey: UnsafeRow = null
    var activeGroupMatched: Boolean = false
    var activeStreamRow: UnsafeRow = null
    var activeStreamMatched: Boolean = false
    var activeBuildIter: Iterator[UnsafeRow] = null
    var activeBuildIdx: Int = 0
    var unmatchedBuildIter: Iterator[UnsafeRow] = null
    var unmatchedBuildIdx: Int = 0

    def consumeUnmatchedBuild(): InternalRow = {
      val b = curBuild
      curBuild = nextRow(sortedBuild)
      if (allowsNullKey) combine(b, streamNullRow) else null
    }

    def consumeUnmatchedStream(): InternalRow = {
      val s = curStream
      curStream = nextRow(sortedStream)
      emitProbeOnly(s, matched = false)
    }

    def advance(): InternalRow = {
      while (true) {
        // Phase 2: drain unmatched build rows for the finished key group (outer build side).
        if (unmatchedBuildIter != null) {
          while (unmatchedBuildIter.hasNext) {
            val b = unmatchedBuildIter.next()
            val idx = unmatchedBuildIdx
            unmatchedBuildIdx += 1
            val isMatched =
              if (matchedBuildBits != null) matchedBuildBits.get(idx) else activeGroupMatched
            if (!isMatched) {
              return combine(b, streamNullRow)
            }
          }
          unmatchedBuildIter = null
          activeKey = null
          activeGroupMatched = false
          buildGroup.clear()
          if (matchedBuildBits != null) matchedBuildBits.clear()
        }

        // Phase 1a: continue probing activeStreamRow against buildGroup.
        if (activeStreamRow != null) {
          while (activeStreamRow != null && activeBuildIter.hasNext) {
            val b = activeBuildIter.next()
            val idx = activeBuildIdx
            activeBuildIdx += 1
            val cand = combineRaw(joinRow, b, activeStreamRow)
            if (boundCondition(cand)) {
              if (joinType == LeftSingle && activeStreamMatched) {
                throw QueryExecutionErrors.scalarSubqueryReturnsMultipleRows()
              }
              activeStreamMatched = true
              if (allowsNullKey) {
                if (matchedBuildBits != null) {
                  matchedBuildBits.set(idx)
                } else {
                  activeGroupMatched = true
                }
              }
              joinType match {
                case LeftSemi =>
                  val s = activeStreamRow
                  activeStreamRow = null
                  activeBuildIter = null
                  return resultProj(s).copy()
                case LeftAnti =>
                  activeStreamRow = null
                  activeBuildIter = null
                case ExistenceJoin(_) =>
                  val s = activeStreamRow
                  activeStreamRow = null
                  activeBuildIter = null
                  return resultProj(joinRow(s, trueRow)).copy()
                case _ =>
                  return resultProj(cand).copy()
              }
            }
          }
          if (activeStreamRow != null) {
            val s = activeStreamRow
            val matched = activeStreamMatched
            activeStreamRow = null
            activeBuildIter = null
            val out = emitProbeOnly(s, matched = matched)
            if (out != null) return out
          }
        }

        // Phase 1b: fetch next stream row belonging to activeKey, or finish activeKey.
        if (activeKey != null) {
          if (curStream != null && {
            val nextSKey = streamKeyGen(curStream)
            !nextSKey.anyNull && keyOrdering.compare(activeKey, nextSKey) == 0
          }) {
            activeStreamRow = curStream
            curStream = nextRow(sortedStream)
            activeStreamMatched = false
            activeBuildIter = buildGroup.generateIterator()
            activeBuildIdx = 0
          } else if (allowsNullKey && (matchedBuildBits != null || !activeGroupMatched)) {
            unmatchedBuildIter = buildGroup.generateIterator()
            unmatchedBuildIdx = 0
          } else {
            activeKey = null
            activeGroupMatched = false
            buildGroup.clear()
          }
        } else if (curBuild == null && curStream == null) {
          return null
        } else if (curBuild == null) {
          val out = consumeUnmatchedStream()
          if (out != null) return out
        } else if (curStream == null) {
          if (!allowsNullKey) return null
          val out = consumeUnmatchedBuild()
          if (out != null) return out
        } else {
          val bKey = buildKeyGen(curBuild).copy()
          val sKey = streamKeyGen(curStream).copy()
          if (bKey.anyNull) {
            val out = consumeUnmatchedBuild()
            if (out != null) return out
          } else if (sKey.anyNull) {
            val out = consumeUnmatchedStream()
            if (out != null) return out
          } else {
            val cmp = keyOrdering.compare(bKey, sKey)
            if (cmp < 0) {
              val out = consumeUnmatchedBuild()
              if (out != null) return out
            } else if (cmp > 0) {
              val out = consumeUnmatchedStream()
              if (out != null) return out
            } else {
              buildGroup.clear()
              activeGroupMatched = false
              if (matchedBuildBits != null) matchedBuildBits.clear()
              while (curBuild != null && {
                val nextBKey = buildKeyGen(curBuild)
                !nextBKey.anyNull && keyOrdering.compare(bKey, nextBKey) == 0
              }) {
                buildGroup.add(curBuild)
                curBuild = nextRow(sortedBuild)
              }
              activeKey = bKey
            }
          }
        }
      }
      null
    }

    new Iterator[InternalRow] {
      private var nextOut: InternalRow = _
      private var hasFetched: Boolean = false
      private var closed: Boolean = false

      private def closeAll(): Unit = {
        if (!closed) {
          closed = true
          var firstErr: Throwable = null
          try {
            buildGroup.clear()
            openArrays -= buildGroup
          } catch {
            case t: Throwable => firstErr = t
          }
          if (matchedBuildBits != null) matchedBuildBits.clear()
          try {
            onClose()
          } catch {
            case t: Throwable =>
              if (firstErr == null) firstErr = t else firstErr.addSuppressed(t)
          }
          if (firstErr != null) throw firstErr
        }
      }

      override def hasNext: Boolean = {
        if (!hasFetched) {
          nextOut = advance()
          hasFetched = true
          if (nextOut == null) closeAll()
        }
        nextOut != null
      }

      override def next(): InternalRow = {
        if (!hasNext) throw new NoSuchElementException("next on empty iterator")
        val r = nextOut
        nextOut = null
        hasFetched = false
        numOutputRows += 1
        r
      }
    }
  }
}

private[joins] final class SpillBucket(
    val blockId: TempLocalBlockId,
    val file: File,
    val rowCount: Long,
    val bytesWritten: Long)

private[joins] final class BucketWriter(
    blockId: TempLocalBlockId,
    file: File,
    writer: DiskBlockObjectWriter,
    writeMetrics: ShuffleWriteMetrics) {
  private var count: Long = 0L
  private var finished: Boolean = false

  def write(row: UnsafeRow): Unit = {
    writer.write(0, row)
    count += 1L
  }

  def finish(): SpillBucket = {
    finished = true
    try {
      writer.commitAndGet()
      writer.close()
    } catch {
      case t: Throwable =>
        try {
          writer.revertPartialWritesAndClose()
        } catch {
          case NonFatal(suppressed) => t.addSuppressed(suppressed)
        }
        throw t
    }
    new SpillBucket(blockId, file, count, writeMetrics.bytesWritten)
  }

  def revertQuietly(): Unit = {
    if (!finished) {
      finished = true
      try {
        writer.revertPartialWritesAndClose()
      } catch {
        case NonFatal(_) => // best-effort cleanup on failure
      }
    }
  }
}
