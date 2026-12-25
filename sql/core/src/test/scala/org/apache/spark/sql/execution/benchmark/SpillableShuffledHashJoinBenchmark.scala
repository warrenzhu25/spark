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

package org.apache.spark.sql.execution.benchmark

import org.apache.spark.benchmark.Benchmark
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.execution.joins.{ShuffledHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.internal.SQLConf

/**
 * 4-way benchmark comparing:
 *   1. SortMergeJoin (Spark default, with Whole-Stage Codegen)
 *   2. Native ShuffledHashJoin (spill disabled, with Whole-Stage Codegen & LongHashedRelation)
 *   3. Spillable ShuffledHashJoin (spill enabled, in-memory fast path / no spill)
 *   4. Spillable ShuffledHashJoin (spill enabled, forced Grace Hash Join spill / SMJ fallback)
 *
 * Run via Maven test classpath:
 * {{{
 *   java -Xmx8g -cp <test-classpath> \
 *     org.apache.spark.sql.execution.benchmark.SpillableShuffledHashJoinBenchmark
 * }}}
 */
object SpillableShuffledHashJoinBenchmark extends SqlBasedBenchmark {

  override def getSparkSession: SparkSession = {
    SparkSession.builder()
      .master("local[4]")
      .appName(this.getClass.getCanonicalName)
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.autoBroadcastJoinThreshold", "-1")
      .config("spark.sql.adaptive.enabled", "false")
      .config("spark.driver.memory", "8g")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
  }

  private def withJoinConf[T](
      preferSmj: Boolean,
      spillEnabled: Boolean,
      memThreshold: Long = 0L,
      numPartitions: Int = 16,
      maxDepth: Int = 2)(f: => T): T = {
    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "4",
      SQLConf.PREFER_SORTMERGEJOIN.key -> preferSmj.toString,
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> spillEnabled.toString,
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_MEMORY_THRESHOLD.key -> memThreshold.toString,
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_NUM_PARTITIONS.key -> numPartitions.toString,
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_MAX_DEPTH.key -> maxDepth.toString
    )(f)
  }

  private def verifyAndPrintMetrics(label: String, df: DataFrame, expectSmj: Boolean): Long = {
    // Execute df.queryExecution.executedPlan directly so SQLMetrics are populated on this exact
    // plan with all projected columns intact (df.noop()/df.rdd create a separate QueryExecution).
    val plan = df.queryExecution.executedPlan
    val cnt = plan.execute().mapPartitions(it => Iterator.single(it.size.toLong)).collect().sum
    if (expectSmj) {
      val smjs = plan.collect { case j: SortMergeJoinExec => j }
      assert(smjs.nonEmpty, s"[$label] Expected SortMergeJoinExec in plan:\n$plan")
      // scalastyle:off println
      println(f"  [verify] $label%-34s | rows=$cnt%10d | exec=SortMergeJoinExec")
      // scalastyle:on println
    } else {
      val shjs = plan.collect { case j: ShuffledHashJoinExec => j }
      assert(shjs.nonEmpty, s"[$label] Expected ShuffledHashJoinExec in plan:\n$plan")
      val m = shjs.head.metrics
      val spilledB = m.get("spilledBuckets").map(_.value).getOrElse(0L)
      val spillBytes = m.get("spillSize").map(_.value).getOrElse(0L)
      val smjFb = m.get("smjFallbackBuckets").map(_.value).getOrElse(0L)
      // scalastyle:off println
      println(
        f"  [verify] $label%-34s | rows=$cnt%10d | spilledBuckets=$spilledB%4d | " +
          f"spillMB=${spillBytes / (1024.0 * 1024.0)}%6.2f | smjFallback=$smjFb%3d")
      // scalastyle:on println
    }
    cnt
  }

  private def runFourWay(
      name: String,
      cardinality: Long,
      sqlNoHint: String,
      sqlWithHint: String,
      spillThresholdBytes: Long,
      numIters: Int = 3,
      maxDepth: Int = 2): Unit = {
    // scalastyle:off println
    println(s"\n=== Verification & Metrics: $name ===")
    // scalastyle:on println
    val c1 = withJoinConf(preferSmj = true, spillEnabled = false) {
      verifyAndPrintMetrics("1. SMJ (Default)", spark.sql(sqlNoHint), expectSmj = true)
    }
    val c2 = withJoinConf(preferSmj = false, spillEnabled = false) {
      verifyAndPrintMetrics("2. Native SHJ (Codegen)", spark.sql(sqlWithHint), expectSmj = false)
    }
    val c3 = withJoinConf(preferSmj = false, spillEnabled = true, memThreshold = 0L) {
      verifyAndPrintMetrics("3. Spillable SHJ (No-Spill)", spark.sql(sqlWithHint), expectSmj = false)
    }
    val c4 = withJoinConf(
      preferSmj = false,
      spillEnabled = true,
      memThreshold = spillThresholdBytes,
      maxDepth = maxDepth) {
      verifyAndPrintMetrics(
        "4. Spillable SHJ (Spill/Fallback)", spark.sql(sqlWithHint), expectSmj = false)
    }
    assert(c1 == c2 && c2 == c3 && c3 == c4,
      s"Row count mismatch in $name: SMJ=$c1, NativeSHJ=$c2, NoSpill=$c3, Spill=$c4")

    if (verifyOnly) return

    val benchmark = new Benchmark(name, cardinality, numIters, output = output)
    benchmark.addCase("1. SMJ (Default)") { _ =>
      withJoinConf(preferSmj = true, spillEnabled = false) {
        spark.sql(sqlNoHint).noop()
      }
    }
    benchmark.addCase("2. Native SHJ (Codegen)") { _ =>
      withJoinConf(preferSmj = false, spillEnabled = false) {
        spark.sql(sqlWithHint).noop()
      }
    }
    benchmark.addCase("3. Spillable SHJ (No-Spill)") { _ =>
      withJoinConf(preferSmj = false, spillEnabled = true, memThreshold = 0L) {
        spark.sql(sqlWithHint).noop()
      }
    }
    benchmark.addCase("4. Spillable SHJ (Grace Spill)") { _ =>
      withJoinConf(
        preferSmj = false,
        spillEnabled = true,
        memThreshold = spillThresholdBytes,
        maxDepth = maxDepth) {
        spark.sql(sqlWithHint).noop()
      }
    }
    benchmark.run()
  }

  private def scenario1SingleLongKey(): Unit = {
    val factN = 4000000L
    val dimN = 500000L
    val fact = spark.range(factN)
      .selectExpr(
        s"(id * 15485863) % $dimN AS fk",
        "id AS fv",
        "repeat('f', 48) AS fpad")
      .cache()
    val dim = spark.range(dimN)
      .selectExpr("id AS dk", "id * 3 AS dv", "repeat('d', 48) AS dpad")
      .cache()
    fact.count()
    dim.count()
    fact.createOrReplaceTempView("s1_fact")
    dim.createOrReplaceTempView("s1_dim")

    val sqlBase =
      "SELECT f.fk, f.fv, d.dv, length(f.fpad), length(d.dpad) " +
        "FROM s1_fact f INNER JOIN s1_dim d ON f.fk = d.dk"
    val sqlHint =
      "SELECT /*+ SHUFFLE_HASH(d) */ f.fk, f.fv, d.dv, length(f.fpad), length(d.dpad) " +
        "FROM s1_fact f INNER JOIN s1_dim d ON f.fk = d.dk"

    runFourWay(
      name = "Scenario 1: Single-Long Key Inner Join (4M x 500K)",
      cardinality = factN,
      sqlNoHint = sqlBase,
      sqlWithHint = sqlHint,
      spillThresholdBytes = 4L * 1024 * 1024)

    fact.unpersist(blocking = true)
    dim.unpersist(blocking = true)
  }

  private def scenario2CompositeStringKey(): Unit = {
    val factN = 2000000L
    val dimN = 400000L
    val fact = spark.range(factN)
      .selectExpr(
        s"concat('key_', cast((id * 15485863) % $dimN as string)) AS fk1",
        s"cast(((id * 15485863) % $dimN) % 100 as int) AS fk2",
        "id AS fv",
        "repeat('a', 48) AS fpad")
      .cache()
    val dim = spark.range(dimN)
      .selectExpr(
        "concat('key_', cast(id as string)) AS dk1",
        "cast(id % 100 as int) AS dk2",
        "id * 7 AS dv",
        "repeat('b', 48) AS dpad")
      .cache()
    fact.count()
    dim.count()
    fact.createOrReplaceTempView("s2_fact")
    dim.createOrReplaceTempView("s2_dim")

    val sqlBase =
      "SELECT f.fk1, f.fv, d.dv, length(f.fpad), length(d.dpad) " +
        "FROM s2_fact f INNER JOIN s2_dim d ON f.fk1 = d.dk1 AND f.fk2 = d.dk2"
    val sqlHint =
      "SELECT /*+ SHUFFLE_HASH(d) */ f.fk1, f.fv, d.dv, length(f.fpad), length(d.dpad) " +
        "FROM s2_fact f INNER JOIN s2_dim d ON f.fk1 = d.dk1 AND f.fk2 = d.dk2"

    runFourWay(
      name = "Scenario 2: Composite String+Int Key Inner Join (2M x 400K)",
      cardinality = factN,
      sqlNoHint = sqlBase,
      sqlWithHint = sqlHint,
      spillThresholdBytes = 4L * 1024 * 1024)

    fact.unpersist(blocking = true)
    dim.unpersist(blocking = true)
  }

  private def scenario3EmptyBuildBucketProbeSkip(): Unit = {
    val probeN = 2000000L
    val buildN = 200000L
    // Build side has only 2 distinct keys -> 14/16 Grace buckets are empty!
    val build = spark.range(buildN)
      .selectExpr("id % 2 AS bk", "id AS bv", "repeat('x', 96) AS bpad")
      .cache()
    val probe = spark.range(probeN)
      .selectExpr("(id * 15485863) % 100000 AS pk", "id AS pv", "repeat('y', 96) AS ppad")
      .cache()
    build.count()
    probe.count()
    build.createOrReplaceTempView("s3_build")
    probe.createOrReplaceTempView("s3_probe")

    val sqlInnerBase =
      "SELECT p.pk, p.pv, b.bv, length(p.ppad), length(b.bpad) " +
        "FROM s3_probe p INNER JOIN s3_build b ON p.pk = b.bk"
    val sqlInnerHint =
      "SELECT /*+ SHUFFLE_HASH(b) */ p.pk, p.pv, b.bv, length(p.ppad), length(b.bpad) " +
        "FROM s3_probe p INNER JOIN s3_build b ON p.pk = b.bk"

    runFourWay(
      name = "Scenario 3: Sparse Build Inner Join (Empty Bucket Probe-Skip, 2M x 200K)",
      cardinality = probeN,
      sqlNoHint = sqlInnerBase,
      sqlWithHint = sqlInnerHint,
      spillThresholdBytes = 4L * 1024 * 1024,
      maxDepth = 1)

    build.unpersist(blocking = true)
    probe.unpersist(blocking = true)
  }

  private def scenario4LeftOuterWithResidual(): Unit = {
    val probeN = 1500000L
    val buildN = 300000L
    val probe = spark.range(probeN)
      .selectExpr(
        s"(id * 15485863) % ${buildN * 2} AS pk",
        "id % 1000 AS pv",
        "repeat('p', 48) AS ppad")
      .cache()
    val build = spark.range(buildN)
      .selectExpr("id AS bk", "id % 1000 AS bv", "repeat('b', 48) AS bpad")
      .cache()
    probe.count()
    build.count()
    probe.createOrReplaceTempView("s4_probe")
    build.createOrReplaceTempView("s4_build")

    val sqlBase =
      "SELECT p.pk, p.pv, b.bv, length(p.ppad), length(b.bpad) " +
        "FROM s4_probe p LEFT OUTER JOIN s4_build b ON p.pk = b.bk AND b.bv > p.pv"
    val sqlHint =
      "SELECT /*+ SHUFFLE_HASH(b) */ p.pk, p.pv, b.bv, length(p.ppad), length(b.bpad) " +
        "FROM s4_probe p LEFT OUTER JOIN s4_build b ON p.pk = b.bk AND b.bv > p.pv"

    runFourWay(
      name = "Scenario 4: Left Outer Join + Residual Condition (1.5M x 300K)",
      cardinality = probeN,
      sqlNoHint = sqlBase,
      sqlWithHint = sqlHint,
      spillThresholdBytes = 4L * 1024 * 1024)

    probe.unpersist(blocking = true)
    build.unpersist(blocking = true)
  }

  private def scenario5ExtremeSkewSmjFallback(): Unit = {
    val buildN = 100000L
    val probeN = 100000L
    // 50% of rows hit single hot key 0 -> triggers maxDepth -> external SMJ fallback.
    // Use residual condition to keep output bounded while exercising full buildGroup scan.
    val build = spark.range(buildN)
      .selectExpr(
        "CASE WHEN id % 2 = 0 THEN 0L ELSE id END AS bk",
        "id % 500 AS bv",
        "repeat('s', 96) AS bpad")
      .cache()
    val probe = spark.range(probeN)
      .selectExpr(
        "CASE WHEN id % 50 = 0 THEN 0L ELSE id END AS pk",
        "id % 500 AS pv",
        "repeat('t', 96) AS ppad")
      .cache()
    build.count()
    probe.count()
    build.createOrReplaceTempView("s5_build")
    probe.createOrReplaceTempView("s5_probe")

    val sqlBase =
      "SELECT p.pk, p.pv, b.bv, length(p.ppad), length(b.bpad) " +
        "FROM s5_probe p INNER JOIN s5_build b ON p.pk = b.bk AND b.bv > p.pv AND b.bv < p.pv + 5"
    val sqlHint =
      "SELECT /*+ SHUFFLE_HASH(b) */ p.pk, p.pv, b.bv, length(p.ppad), length(b.bpad) " +
        "FROM s5_probe p INNER JOIN s5_build b ON p.pk = b.bk AND b.bv > p.pv AND b.bv < p.pv + 5"

    runFourWay(
      name = "Scenario 5: Extreme Single-Key Skew (SMJ Fallback, 100K x 100K)",
      cardinality = probeN,
      sqlNoHint = sqlBase,
      sqlWithHint = sqlHint,
      spillThresholdBytes = 2L * 1024 * 1024,
      maxDepth = 1)

    build.unpersist(blocking = true)
    probe.unpersist(blocking = true)
  }

  private var verifyOnly: Boolean = false

  override def runBenchmarkSuite(mainArgs: Array[String]): Unit = {
    verifyOnly = mainArgs.contains("--verify-only")
    runBenchmark("Spillable ShuffledHashJoin 4-Way Benchmark") {
      scenario1SingleLongKey()
      scenario2CompositeStringKey()
      scenario3EmptyBuildBucketProbeSkip()
      scenario4LeftOuterWithResidual()
      scenario5ExtremeSkewSmjFallback()
    }
  }
}
