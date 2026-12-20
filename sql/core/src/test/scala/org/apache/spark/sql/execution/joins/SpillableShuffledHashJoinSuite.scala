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

import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class SpillableShuffledHashJoinSuite extends QueryTest
  with SharedSparkSession
  with AdaptiveSparkPlanHelper {

  import testImplicits._

  private def buildTables(): (String, String) = {
    val leftData = (0 until 4000).map { i =>
      val k: java.lang.Integer = if (i % 200 == 0) null else Int.box(i % 2000)
      (k, i, s"left-payload-$i-" + ("a" * 40))
    }.toDF("lk", "lv", "lpad")
    val rightData = (0 until 4000).map { i =>
      val k: java.lang.Integer = if (i % 150 == 0) null else Int.box((i % 2200) - 50)
      (k, i * 2, s"right-payload-$i-" + ("b" * 40))
    }.toDF("rk", "rv", "rpad")
    leftData.createOrReplaceTempView("shj_left")
    rightData.createOrReplaceTempView("shj_right")
    ("shj_left", "shj_right")
  }

  test("in-memory fast path produces zero spill and matches SortMergeJoin") {
    val (l, r) = buildTables()
    val sqlText =
      s"SELECT /*+ SHUFFLE_HASH(l) */ l.lk, l.lv, r.rv FROM $l l JOIN $r r ON l.lk = r.rk"

    val expected = withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "false"
    ) {
      spark.sql(s"SELECT l.lk, l.lv, r.rv FROM $l l JOIN $r r ON l.lk = r.rk").collect()
    }

    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.PREFER_SORTMERGEJOIN.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "4",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "true",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_MEMORY_THRESHOLD.key -> "0"
    ) {
      val df = spark.sql(sqlText)
      val joins = collect(df.queryExecution.executedPlan) {
        case j: ShuffledHashJoinExec => j
      }
      assert(joins.size == 1)
      checkAnswer(df, expected)
      assert(joins.head.metrics("spillSize").value == 0L)
      assert(joins.head.metrics("spilledBuckets").value == 0L)
      assert(joins.head.metrics("smjFallbackBuckets").value == 0L)
    }
  }

  test("Grace Hash Join spill matches SortMergeJoin across all join types, NULLs, and filters") {
    val (l, r) = buildTables()
    val joinSpecs = Seq(
      ("INNER", "ON l.lk = r.rk", "l.lk, l.lv, r.rk, r.rv"),
      ("INNER", "ON l.lk = r.rk AND l.lv < r.rv", "l.lk, l.lv, r.rk, r.rv"),
      ("LEFT OUTER", "ON l.lk = r.rk", "l.lk, l.lv, r.rk, r.rv"),
      ("LEFT OUTER", "ON l.lk = r.rk AND l.lv < r.rv", "l.lk, l.lv, r.rk, r.rv"),
      ("RIGHT OUTER", "ON l.lk = r.rk", "l.lk, l.lv, r.rk, r.rv"),
      ("RIGHT OUTER", "ON l.lk = r.rk AND l.lv < r.rv", "l.lk, l.lv, r.rk, r.rv"),
      ("FULL OUTER", "ON l.lk = r.rk", "l.lk, l.lv, r.rk, r.rv"),
      ("FULL OUTER", "ON l.lk = r.rk AND l.lv < r.rv", "l.lk, l.lv, r.rk, r.rv"),
      ("LEFT SEMI", "ON l.lk = r.rk", "l.lk, l.lv"),
      ("LEFT SEMI", "ON l.lk = r.rk AND l.lv < r.rv", "l.lk, l.lv"),
      ("LEFT ANTI", "ON l.lk = r.rk", "l.lk, l.lv"),
      ("LEFT ANTI", "ON l.lk = r.rk AND l.lv < r.rv", "l.lk, l.lv")
    )

    for ((joinType, onClause, selectCols) <- joinSpecs) {
      val smjQuery = s"SELECT $selectCols FROM $l l $joinType JOIN $r r $onClause"
      val expected = withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "false"
      ) {
        spark.sql(smjQuery).collect()
      }

      // Test with SHUFFLE_HASH hint on right side (and left side for non-semi/anti).
      val hintTables = if (joinType.contains("SEMI") || joinType.contains("ANTI")) {
        Seq("r")
      } else {
        Seq("l", "r")
      }

      for (hintSide <- hintTables) {
        val shjQuery =
          s"SELECT /*+ SHUFFLE_HASH($hintSide) */ $selectCols " +
            s"FROM $l l $joinType JOIN $r r $onClause"
        withSQLConf(
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.PREFER_SORTMERGEJOIN.key -> "false",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "4",
          SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "true",
          SQLConf.SHUFFLED_HASH_JOIN_SPILL_NUM_PARTITIONS.key -> "8",
          SQLConf.SHUFFLED_HASH_JOIN_SPILL_MAX_DEPTH.key -> "2",
          // Small threshold (32 KiB) forces Grace Hash Join spilling even with key dedup.
          SQLConf.SHUFFLED_HASH_JOIN_SPILL_MEMORY_THRESHOLD.key -> "32768"
        ) {
          val df = spark.sql(shjQuery)
          val joins = collect(df.queryExecution.executedPlan) {
            case j: ShuffledHashJoinExec => j
          }
          assert(joins.size == 1, s"expected ShuffledHashJoinExec for $joinType ($hintSide)")
          checkAnswer(df, expected)
          assert(
            joins.head.metrics("spilledBuckets").value > 0L,
            s"expected spill to trigger for $joinType ($hintSide) $onClause")
          assert(
            joins.head.metrics("spillSize").value > 0L,
            s"expected positive spillSize for $joinType ($hintSide) $onClause")
        }
      }
    }
  }

  test("extreme single-key skew triggers external SMJ fallback and matches SortMergeJoin") {
    // Most rows share the exact same key (42) so recursive hashing cannot split the hot key.
    val skewedLeft = (0 until 2000).map { i =>
      val k: java.lang.Integer =
        if (i < 1900) Int.box(42) else if (i % 10 == 0) null else Int.box(i)
      (k, i, "x" * 64)
    }.toDF("lk", "lv", "lpad")
    val skewedRight = (0 until 2000).map { i =>
      val k: java.lang.Integer =
        if (i < 1850) Int.box(42) else if (i % 10 == 0) null else Int.box(i)
      (k, i * 3, "y" * 64)
    }.toDF("rk", "rv", "rpad")
    skewedLeft.createOrReplaceTempView("skew_l")
    skewedRight.createOrReplaceTempView("skew_r")

    for (joinType <- Seq("INNER", "LEFT OUTER", "FULL OUTER", "LEFT SEMI", "LEFT ANTI")) {
      // Use an inequality condition so Catalyst keeps it as a non-equi filter (not a join key)
      // and retains duplicate rows on key 42 for LEFT SEMI / LEFT ANTI.
      val onClause =
        "ON l.lk = r.rk AND l.lv < r.rv AND length(l.lpad) <= length(r.rpad)"
      val selectCols =
        if (joinType.contains("SEMI") || joinType.contains("ANTI")) {
          "l.lk, l.lv"
        } else {
          "l.lk, l.lv, r.rk, r.rv"
        }
      val expected = withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "false"
      ) {
        spark.sql(s"SELECT $selectCols FROM skew_l l $joinType JOIN skew_r r $onClause").collect()
      }

      val hintSide =
        if (joinType.contains("SEMI") || joinType.contains("ANTI")) "r" else "l"
      withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "true",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_NUM_PARTITIONS.key -> "4",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_MAX_DEPTH.key -> "1",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_MEMORY_THRESHOLD.key -> "32768"
      ) {
        val df = spark.sql(
          s"SELECT /*+ SHUFFLE_HASH($hintSide) */ $selectCols " +
            s"FROM skew_l l $joinType JOIN skew_r r $onClause")
        val joins = collect(df.queryExecution.executedPlan) {
          case j: ShuffledHashJoinExec => j
        }
        assert(joins.size == 1)
        checkAnswer(df, expected)
        assert(
          joins.head.metrics("smjFallbackBuckets").value > 0L,
          s"expected SMJ skew fallback for $joinType")
      }
    }
  }

  test("ExistenceJoin under Grace spill and SMJ skew fallback matches SortMergeJoin") {
    // Make left side > 3x larger than right side and size right side between
    // autoBroadcastJoinThreshold and (autoBroadcastJoinThreshold * numShufflePartitions)
    // so JoinSelection picks ShuffledHashJoin for ExistenceJoin.
    val skewedLeft = (0 until 5000).map { i =>
      val k: java.lang.Integer =
        if (i < 4400) Int.box(7) else if (i % 20 == 0) null else Int.box(i)
      (k, i, "a" * 128)
    }.toDF("lk", "lv", "lpad")
    val skewedRight = (0 until 1500).map { i =>
      val k: java.lang.Integer =
        if (i < 1300) Int.box(7) else if (i % 20 == 0) null else Int.box(i)
      (k, i * 2, "b" * 100)
    }.toDF("rk", "rv", "rpad")
    skewedLeft.createOrReplaceTempView("ex_l")
    skewedRight.createOrReplaceTempView("ex_r")

    val query =
      """
        |SELECT l.lk, l.lv
        |FROM ex_l l
        |WHERE l.lv < 50 OR EXISTS (
        |  SELECT 1 FROM ex_r r
        |  WHERE l.lk = r.rk AND l.lv < r.rv AND length(l.lpad) > length(r.rpad)
        |)
        |""".stripMargin

    val expected = withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "4",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "false"
    ) {
      spark.sql(query).collect()
    }

    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "40000",
      SQLConf.PREFER_SORTMERGEJOIN.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "4",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "true",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_NUM_PARTITIONS.key -> "4",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_MAX_DEPTH.key -> "1",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_MEMORY_THRESHOLD.key -> "32768"
    ) {
      val df = spark.sql(query)
      val joins = collect(df.queryExecution.executedPlan) {
        case j: ShuffledHashJoinExec => j
      }
      assert(joins.size == 1, s"unexpected plan:\n${df.queryExecution.executedPlan}")
      checkAnswer(df, expected)
      assert(joins.head.metrics("spilledBuckets").value > 0L)
      assert(joins.head.metrics("smjFallbackBuckets").value > 0L)
    }
  }

  test("multi-column keys with partial NULLs and LIMIT early termination under spill") {
    val left = (0 until 2000).map { i =>
      val k1: java.lang.Integer = if (i % 15 == 0) null else Int.box(i % 200)
      val k2: String = if (i % 25 == 0) null else s"k_${i % 10}"
      (k1, k2, i, "p" * 48)
    }.toDF("lk1", "lk2", "lv", "lpad")
    val right = (0 until 2000).map { i =>
      val k1: java.lang.Integer = if (i % 18 == 0) null else Int.box(i % 220)
      val k2: String = if (i % 30 == 0) null else s"k_${i % 10}"
      (k1, k2, i * 3, "q" * 48)
    }.toDF("rk1", "rk2", "rv", "rpad")
    left.createOrReplaceTempView("mc_l")
    right.createOrReplaceTempView("mc_r")

    for (joinType <- Seq("INNER", "LEFT OUTER", "FULL OUTER")) {
      val smjQuery =
        s"SELECT l.lk1, l.lk2, l.lv, r.rv FROM mc_l l $joinType JOIN mc_r r " +
          "ON l.lk1 = r.rk1 AND l.lk2 = r.rk2"
      val expected = withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "false"
      ) {
        spark.sql(smjQuery).collect()
      }

      withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "true",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_NUM_PARTITIONS.key -> "4",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_MAX_DEPTH.key -> "2",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_MEMORY_THRESHOLD.key -> "32768"
      ) {
        val shjQuery =
          s"SELECT /*+ SHUFFLE_HASH(l) */ l.lk1, l.lk2, l.lv, r.rv " +
            s"FROM mc_l l $joinType JOIN mc_r r ON l.lk1 = r.rk1 AND l.lk2 = r.rk2"
        val df = spark.sql(shjQuery)
        val joins = collect(df.queryExecution.executedPlan) {
          case j: ShuffledHashJoinExec => j
        }
        assert(joins.size == 1)
        checkAnswer(df, expected)
        assert(joins.head.metrics("spilledBuckets").value > 0L)

        // Verify early termination (LIMIT) cleans up spill streams/files cleanly.
        val limited = spark.sql(s"$shjQuery LIMIT 10").collect()
        assert(limited.length == 10)
      }
    }
  }

  test("corner cases: empty sides, all-NULL keys, and disjoint keys under spill") {
    val nonEmpty = (0 until 1500).map(i => (Int.box(i), i, "v" * 48)).toDF("k", "v", "pad")
    // Use an RDD-backed empty DataFrame so PropagateEmptyRelation does not fold away the join.
    val empty = spark.sparkContext
      .parallelize(Seq.empty[(java.lang.Integer, Int, String)], 2)
      .toDF("k", "v", "pad")
    val allNull = (0 until 1500).map(i => (null.asInstanceOf[java.lang.Integer], i, "n" * 48))
      .toDF("k", "v", "pad")
    val disjoint = (5000 until 6500).map(i => (Int.box(i), i, "d" * 48)).toDF("k", "v", "pad")

    nonEmpty.createOrReplaceTempView("cc_nonempty")
    empty.createOrReplaceTempView("cc_empty")
    allNull.createOrReplaceTempView("cc_null")
    disjoint.createOrReplaceTempView("cc_disjoint")

    val tablePairs = Seq(
      ("cc_empty", "cc_nonempty"),
      ("cc_nonempty", "cc_empty"),
      ("cc_empty", "cc_empty"),
      ("cc_null", "cc_nonempty"),
      ("cc_nonempty", "cc_null"),
      ("cc_null", "cc_null"),
      ("cc_nonempty", "cc_disjoint")
    )
    val joinTypes =
      Seq("INNER", "LEFT OUTER", "RIGHT OUTER", "FULL OUTER", "LEFT SEMI", "LEFT ANTI")

    for ((lt, rt) <- tablePairs; jt <- joinTypes) {
      val cols =
        if (jt.contains("SEMI") || jt.contains("ANTI")) "l.k, l.v" else "l.k, l.v, r.k, r.v"
      val smjSql = s"SELECT $cols FROM $lt l $jt JOIN $rt r ON l.k = r.k"
      val expected = withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "false"
      ) {
        spark.sql(smjSql).collect()
      }

      val hintSide = if (jt.contains("SEMI") || jt.contains("ANTI")) "r" else "l"
      withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "true",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_NUM_PARTITIONS.key -> "4",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_MAX_DEPTH.key -> "2",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_MEMORY_THRESHOLD.key -> "32768"
      ) {
        val df = spark.sql(
          s"SELECT /*+ SHUFFLE_HASH($hintSide) */ $cols FROM $lt l $jt JOIN $rt r ON l.k = r.k")
        val joins = collect(df.queryExecution.executedPlan) {
          case j: ShuffledHashJoinExec => j
        }
        assert(joins.size == 1, s"expected ShuffledHashJoinExec for ($lt, $rt, $jt)")
        checkAnswer(df, expected)
      }
    }
  }

  test("null-safe equality (<=>) under Grace spill and SMJ skew fallback") {
    val left = (0 until 1600).map { i =>
      val k: java.lang.Integer = if (i < 1200) null else Int.box(i % 100)
      (k, i, "a" * 64)
    }.toDF("lk", "lv", "lpad")
    val right = (0 until 400).map { i =>
      val k: java.lang.Integer = if (i < 250) null else Int.box(i % 100)
      (k, i * 2, "b" * 64)
    }.toDF("rk", "rv", "rpad")
    left.createOrReplaceTempView("ns_l")
    right.createOrReplaceTempView("ns_r")

    for (jt <- Seq("INNER", "LEFT OUTER", "FULL OUTER")) {
      val expected = withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "false"
      ) {
        spark.sql(s"SELECT l.lk, l.lv, r.rk, r.rv FROM ns_l l $jt JOIN ns_r r ON l.lk <=> r.rk")
          .collect()
      }

      withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "true",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_NUM_PARTITIONS.key -> "4",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_MAX_DEPTH.key -> "1",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_MEMORY_THRESHOLD.key -> "32768"
      ) {
        val df = spark.sql(
          s"SELECT /*+ SHUFFLE_HASH(l) */ l.lk, l.lv, r.rk, r.rv " +
            s"FROM ns_l l $jt JOIN ns_r r ON l.lk <=> r.rk")
        val joins = collect(df.queryExecution.executedPlan) {
          case j: ShuffledHashJoinExec => j
        }
        assert(joins.size == 1)
        checkAnswer(df, expected)
        assert(joins.head.metrics("smjFallbackBuckets").value > 0L)
      }
    }
  }

  test("maxDepth = 0 direct SMJ fallback, complex payloads, and plan invariants") {
    val left = (0 until 1500).map { i =>
      val k = if (i % 50 == 0) null else f"key_${i % 200}%04d"
      (k, BigDecimal(i % 17), Seq(i, i + 1), (i, "p" * 48))
    }.toDF("lk", "ldec", "larr", "lstruct")
    val right = (0 until 1500).map { i =>
      val k = if (i % 60 == 0) null else f"key_${i % 220}%04d"
      (k, BigDecimal(i % 17), Seq(i * 2), (i, "q" * 48))
    }.toDF("rk", "rdec", "rarr", "rstruct")
    left.createOrReplaceTempView("cx_l")
    right.createOrReplaceTempView("cx_r")

    val baseSql =
      "SELECT l.lk, l.ldec, size(l.larr), r.rstruct._1 " +
        "FROM cx_l l FULL OUTER JOIN cx_r r ON l.lk = r.rk AND l.ldec = r.rdec"
    val expected = withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "false"
    ) {
      spark.sql(baseSql).collect()
    }

    val shjSql =
      "SELECT /*+ SHUFFLE_HASH(l) */ l.lk, l.ldec, size(l.larr), r.rstruct._1 " +
        "FROM cx_l l FULL OUTER JOIN cx_r r ON l.lk = r.rk AND l.ldec = r.rdec"
    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.PREFER_SORTMERGEJOIN.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "true",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_NUM_PARTITIONS.key -> "2",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_MAX_DEPTH.key -> "0",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_MEMORY_THRESHOLD.key -> "32768"
    ) {
      val df = spark.sql(shjSql)
      val joins = collect(df.queryExecution.executedPlan) {
        case j: ShuffledHashJoinExec => j
      }
      assert(joins.size == 1)
      assert(joins.head.outputOrdering.isEmpty)
      assert(!joins.head.supportCodegen)
      checkAnswer(df, expected)
      assert(joins.head.metrics("spilledBuckets").value == 0L)
      assert(joins.head.metrics("smjFallbackBuckets").value > 0L)
    }
  }
}
