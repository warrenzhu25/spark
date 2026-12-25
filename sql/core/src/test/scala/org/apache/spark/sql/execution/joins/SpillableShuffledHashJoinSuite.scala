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

  test("Grace spill skips spilling probe rows for empty build buckets") {
    // Build side has only 1 distinct key (so at fanOut = 16, 15/16 buckets are empty) with
    // ~2.5 MiB payload to guarantee spill at memoryThreshold = 2 MiB. This exercises both the
    // drop path (INNER/LEFT SEMI) and the unmatchedProbeWriter coalescing path (OUTER/ANTI).
    val singleKeyBuild = (0 until 2500).map(i => (1, i, f"b$i%05d" * 160)).toDF("bk", "bv", "bpad")
    val wideProbe = (0 until 4000).map(i => (i % 2000, i, f"p$i%05d" * 24)).toDF("pk", "pv", "ppad")
    singleKeyBuild.createOrReplaceTempView("eb_build")
    wideProbe.createOrReplaceTempView("eb_probe")

    val spillSizes = scala.collection.mutable.Map.empty[String, Long]
    for (jt <- Seq("INNER", "LEFT OUTER", "RIGHT OUTER", "FULL OUTER", "LEFT SEMI", "LEFT ANTI")) {
      val isSemiOrAnti = jt.contains("SEMI") || jt.contains("ANTI")
      val cols =
        if (isSemiOrAnti) "p.pk, p.pv, length(p.ppad)"
        else "p.pk, p.pv, b.bk, b.bv, length(p.ppad), length(b.bpad)"
      // For SEMI/ANTI, reference b.bpad in a residual condition so Catalyst keeps the wide
      // payload and does not deduplicate the single key, guaranteeing spill at 2 MiB threshold.
      val cond = if (isSemiOrAnti) " AND length(b.bpad) > p.pv % 10" else ""
      val baseSql = s"SELECT $cols FROM eb_probe p $jt JOIN eb_build b ON p.pk = b.bk$cond"
      val expected = withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "false"
      ) {
        spark.sql(baseSql).collect()
      }

      val shjSql =
        s"SELECT /*+ SHUFFLE_HASH(b) */ $cols FROM eb_probe p $jt JOIN eb_build b " +
          s"ON p.pk = b.bk$cond"
      withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "true",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_NUM_PARTITIONS.key -> "16",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_MAX_DEPTH.key -> "1",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_MEMORY_THRESHOLD.key -> s"${2 * 1024 * 1024}"
      ) {
        val df = spark.sql(shjSql)
        val joins = collect(df.queryExecution.executedPlan) {
          case j: ShuffledHashJoinExec => j
        }
        assert(joins.size == 1)
        checkAnswer(df, expected)
        assert(joins.head.metrics("spilledBuckets").value > 0L)
        spillSizes(jt) = joins.head.metrics("spillSize").value
      }
    }
    // INNER drops probe rows targeting empty build buckets; LEFT OUTER (probe-side outer) must
    // spill them into unmatchedProbeWriter, so INNER spills strictly fewer bytes than LEFT OUTER.
    assert(spillSizes("INNER") < spillSizes("LEFT OUTER"))
  }

  test("SMJ fallback with LIMIT early termination and wide rows releases all resources") {
    val build = (0 until 600).map(i => (i % 3, i, "x" * 512)).toDF("bk", "bv", "bpad")
    val probe = (0 until 600).map(i => (i % 3, i, "y" * 512)).toDF("pk", "pv", "ppad")
    build.createOrReplaceTempView("lim_b")
    probe.createOrReplaceTempView("lim_p")

    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.PREFER_SORTMERGEJOIN.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "true",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_MAX_DEPTH.key -> "0",
      SQLConf.SHUFFLED_HASH_JOIN_SPILL_MEMORY_THRESHOLD.key -> "32768",
      SQLConf.SORT_MERGE_JOIN_EXEC_BUFFER_IN_MEMORY_THRESHOLD.key -> "10",
      SQLConf.SORT_MERGE_JOIN_EXEC_BUFFER_SPILL_THRESHOLD.key -> "10"
    ) {
      for (cond <- Seq("", " AND b.bv > p.pv")) {
        val df = spark.sql(
          s"SELECT /*+ SHUFFLE_HASH(b) */ b.bk, b.bv, p.pv, length(b.bpad), length(p.ppad) " +
            s"FROM lim_b b FULL OUTER JOIN lim_p p ON b.bk = p.pk$cond LIMIT 10")
        val joins = collect(df.queryExecution.executedPlan) {
          case j: ShuffledHashJoinExec => j
        }
        assert(joins.size == 1)
        assert(joins.head.condition.isDefined == cond.nonEmpty)
        assert(df.collect().length == 10)
        assert(joins.head.metrics("smjFallbackBuckets").value > 0L)
      }
    }

    // Direct regression check: verify buildGroup spills to TaskMemoryManager and is freed on
    // TaskContext completion after early iterator termination (LIMIT).
    import java.util.Properties

    import org.apache.spark.{SparkEnv, TaskContext, TaskContextImpl}
    import org.apache.spark.executor.TaskMetrics
    import org.apache.spark.memory.TaskMemoryManager
    import org.apache.spark.sql.catalyst.expressions.{
      AttributeReference, BoundReference, GenericInternalRow
    }
    import org.apache.spark.sql.catalyst.optimizer.BuildLeft
    import org.apache.spark.sql.catalyst.plans.FullOuter
    import org.apache.spark.sql.execution.metric.SQLMetrics
    import org.apache.spark.sql.types.{IntegerType, StringType}
    import org.apache.spark.unsafe.types.UTF8String

    val tmm = new TaskMemoryManager(SparkEnv.get.memoryManager, 999L)
    val tc = new TaskContextImpl(
      0, 0, 0, 0L, 0, 1, tmm, new Properties(), null, TaskMetrics.empty)
    val kAttr = AttributeReference("k", IntegerType, nullable = false)()
    val pAttr = AttributeReference("p", StringType, nullable = false)()
    val keyRef = BoundReference(0, IntegerType, nullable = false)
    val m = SQLMetrics.createMetric(sparkContext, "test")
    val exec = new SpillableShuffledHashJoinExecutor(
      joinType = FullOuter,
      buildSide = BuildLeft,
      buildBoundKeys = Seq(keyRef),
      streamBoundKeys = Seq(keyRef),
      buildOutput = Seq(kAttr, pAttr),
      streamedOutput = Seq(kAttr, pAttr),
      output = Seq(kAttr, pAttr, kAttr, pAttr),
      condition = None,
      allowsNullKey = true,
      ignoresDuplicatedKey = false,
      numPartitions = 4,
      maxDepth = 0,
      memoryThreshold = 1024L,
      smjInMemoryThreshold = 10,
      smjSpillThreshold = 10,
      buildTime = m,
      buildDataSize = m,
      numOutputRows = m,
      spillSize = m,
      spilledBuckets = m,
      smjFallbackBuckets = m,
      inMemoryJoinFn = (_, _) => Iterator.empty)
    val pad = UTF8String.fromString("z" * 512)
    val buildRows = (0 until 50).iterator.map(_ => new GenericInternalRow(Array[Any](1, pad)))
    val probeRows = (0 until 50).iterator.map(_ => new GenericInternalRow(Array[Any](1, pad)))
    val prevTc = TaskContext.get()
    var taskCompleted = false
    TaskContext.setTaskContext(tc)
    try {
      val iter = exec.execute(probeRows, buildRows)
      assert(iter.hasNext)
      iter.next()
      // Early termination: buildGroup and sorters are still open and holding task memory.
      assert(exec.trackedOpenArrayCount == 1)
      assert(tmm.getMemoryConsumptionForThisTask() > 0L)
      taskCompleted = true
      tc.markTaskCompleted(None)
      assert(exec.trackedOpenArrayCount == 0)
      assert(tmm.cleanUpAllAllocatedMemory() == 0L)
    } finally {
      try {
        if (!taskCompleted) {
          tc.markTaskCompleted(None)
        }
        tmm.cleanUpAllAllocatedMemory()
      } finally {
        if (prevTc != null) TaskContext.setTaskContext(prevTc) else TaskContext.unset()
      }
    }
  }

  test("SMJ fallback outer joins match SMJ both with and without residual conditions") {
    val build = (0 until 400).map(i => (if (i % 40 == 0) null else Int.box(i % 4), i, "a" * 96))
      .toDF("bk", "bv", "bpad")
    val probe = (0 until 400).map(i => (if (i % 35 == 0) null else Int.box(i % 5), i, "b" * 96))
      .toDF("pk", "pv", "ppad")
    build.createOrReplaceTempView("smj_ob")
    probe.createOrReplaceTempView("smj_op")

    for {
      jt <- Seq("LEFT OUTER", "RIGHT OUTER", "FULL OUTER")
      cond <- Seq("", " AND b.bv > p.pv")
    } {
      val baseSql =
        s"SELECT b.bk, b.bv, p.pk, p.pv FROM smj_ob b $jt JOIN smj_op p ON b.bk = p.pk$cond"
      val expected = withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "false"
      ) {
        spark.sql(baseSql).collect()
      }

      val shjSql =
        s"SELECT /*+ SHUFFLE_HASH(b) */ b.bk, b.bv, p.pk, p.pv " +
          s"FROM smj_ob b $jt JOIN smj_op p ON b.bk = p.pk$cond"
      withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_ENABLED.key -> "true",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_MAX_DEPTH.key -> "0",
        SQLConf.SHUFFLED_HASH_JOIN_SPILL_MEMORY_THRESHOLD.key -> "16384"
      ) {
        val df = spark.sql(shjSql)
        val joins = collect(df.queryExecution.executedPlan) {
          case j: ShuffledHashJoinExec => j
        }
        assert(joins.size == 1)
        assert(joins.head.condition.isDefined == cond.nonEmpty)
        checkAnswer(df, expected)
        assert(joins.head.metrics("smjFallbackBuckets").value > 0L)
      }
    }
  }

  test("executor constructor validation, bounded fan-out, and missing spill file detection") {
    import java.io.{File, IOException}

    import org.apache.spark.sql.catalyst.expressions.AttributeReference
    import org.apache.spark.sql.catalyst.optimizer.BuildLeft
    import org.apache.spark.sql.catalyst.plans.Inner
    import org.apache.spark.sql.execution.metric.SQLMetrics
    import org.apache.spark.sql.types.IntegerType
    import org.apache.spark.storage.TempLocalBlockId

    val attr = AttributeReference("k", IntegerType, nullable = true)()
    val m = SQLMetrics.createMetric(sparkContext, "test")
    def makeExec(numParts: Int, maxDepth: Int, memThresh: Long): SpillableShuffledHashJoinExecutor =
      new SpillableShuffledHashJoinExecutor(
        joinType = Inner,
        buildSide = BuildLeft,
        buildBoundKeys = Seq(attr),
        streamBoundKeys = Seq(attr),
        buildOutput = Seq(attr),
        streamedOutput = Seq(attr),
        output = Seq(attr, attr),
        condition = None,
        allowsNullKey = false,
        ignoresDuplicatedKey = false,
        numPartitions = numParts,
        maxDepth = maxDepth,
        memoryThreshold = memThresh,
        smjInMemoryThreshold = 1024,
        smjSpillThreshold = 1024,
        buildTime = m,
        buildDataSize = m,
        numOutputRows = m,
        spillSize = m,
        spilledBuckets = m,
        smjFallbackBuckets = m,
        inMemoryJoinFn = (_, _) => Iterator.empty)

    intercept[IllegalArgumentException](makeExec(1, 2, 0L))
    intercept[IllegalArgumentException](makeExec(0, 2, 0L))
    intercept[IllegalArgumentException](makeExec(4, -1, 0L))

    val execUnbounded = makeExec(32, 3, 0L)
    assert(execUnbounded.computeFanOut(0) == 32)
    assert(execUnbounded.computeFanOut(1) == 16)
    assert(execUnbounded.computeFanOut(2) == 8)
    assert(execUnbounded.computeFanOut(10) == 2)

    // Large Long memoryThreshold must not overflow Int conversion.
    val execHuge = makeExec(32, 2, Long.MaxValue)
    assert(execHuge.computeFanOut(0) == 32)
    assert(execHuge.computeFanOut(1) == 16)

    // Tight memoryThreshold bounds fan-out to avoid excessive concurrent writer buffers.
    val execTight = makeExec(64, 2, 512L * 1024)
    assert(execTight.computeFanOut(0) == 4)
    assert(execTight.computeFanOut(1) == 4)

    // Missing non-empty spill file must fail loudly instead of silently returning empty.
    val uid = java.util.UUID.randomUUID()
    val missingFile = new File(
      System.getProperty("java.io.tmpdir"),
      s"nonexistent_shj_bucket_$uid.tmp")
    assert(!missingFile.exists())
    val badBucket = new SpillBucket(TempLocalBlockId(uid), missingFile, 5L, 128L)
    intercept[IOException] {
      execUnbounded.readBucket(badBucket, 1)
    }
    // Truncated/empty file with non-zero expected rowCount must also fail loudly.
    val truncFile = File.createTempFile("shj_trunc_", ".tmp")
    try {
      val truncBucket = new SpillBucket(
        TempLocalBlockId(java.util.UUID.randomUUID()), truncFile, 3L, 0L)
      intercept[IOException] {
        val it = execUnbounded.readBucket(truncBucket, 1)
        while (it.hasNext) it.next()
      }
      assert(execUnbounded.trackedOpenStreamCount == 0)
      assert(!truncFile.exists())
    } finally {
      truncFile.delete()
    }
    // Mid-row truncated file (valid row size header, truncated payload) must also fail loudly
    // and clean up stream + file immediately.
    val midTruncFile = File.createTempFile("shj_mid_trunc_", ".tmp")
    try {
      val midBlockId = TempLocalBlockId(java.util.UUID.randomUUID())
      val rawOut = new java.io.FileOutputStream(midTruncFile)
      val out = org.apache.spark.SparkEnv.get.serializerManager.wrapStream(midBlockId, rawOut)
      try {
        // UnsafeRowSerializer header: 4-byte row size (64 bytes) followed by only 4 bytes.
        out.write(Array[Byte](0, 0, 0, 64, 1, 2, 3, 4))
      } finally {
        out.close()
      }
      val midTruncBucket = new SpillBucket(midBlockId, midTruncFile, 1L, 8L)
      intercept[IOException] {
        val it = execUnbounded.readBucket(midTruncBucket, 1)
        while (it.hasNext) it.next()
      }
      assert(execUnbounded.trackedOpenStreamCount == 0)
      assert(!midTruncFile.exists())
    } finally {
      midTruncFile.delete()
    }
    // Empty bucket (rowCount == 0) is still safely treated as empty iterator.
    val emptyBucket = new SpillBucket(TempLocalBlockId(uid), missingFile, 0L, 0L)
    assert(execUnbounded.readBucket(emptyBucket, 1).isEmpty)
  }
}
