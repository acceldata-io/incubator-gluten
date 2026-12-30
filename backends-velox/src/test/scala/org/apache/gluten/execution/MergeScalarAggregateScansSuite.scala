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
package org.apache.gluten.execution

import org.apache.gluten.config.VeloxConfig

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper

class MergeScalarAggregateScansSuite
  extends VeloxWholeStageTransformerSuite
  with AdaptiveSparkPlanHelper {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  private val enabled = VeloxConfig.MERGE_SCALAR_AGGREGATE_SCANS_ENABLED.key
  private val maxFilters = VeloxConfig.MERGE_SCALAR_AGGREGATE_SCANS_MAX_FILTERS.key

  override def beforeAll(): Unit = {
    super.beforeAll()
    createTPCHNotNullTables()
  }

  private def readsLineitem(output: Seq[Attribute]): Boolean =
    output.exists(_.name.startsWith("l_"))

  /** Returns the number of native and vanilla scans of lineitem. */
  private def scanCounts(df: DataFrame): (Int, Int) = {
    val native = collectWithSubqueries(df.queryExecution.executedPlan) {
      case s: FileSourceScanExecTransformer if readsLineitem(s.output) => s
    }
    val vanilla = collectWithSubqueries(df.queryExecution.executedPlan) {
      case s: FileSourceScanExec if readsLineitem(s.output) => s
    }
    (native.size, vanilla.size)
  }

  /** Checks the results against vanilla Spark, and that every scan is native. */
  private def check(query: String, expectedScans: Int): Unit = {
    Seq("true", "false").foreach {
      aqe =>
        withSQLConf(enabled -> "true", "spark.sql.adaptive.enabled" -> aqe) {
          runQueryAndCompare(query)(df => assert(scanCounts(df) == ((expectedScans, 0))))
        }
    }
  }

  private def bucket(lo: Int, hi: Int): String = {
    val from = s"FROM lineitem WHERE l_quantity BETWEEN $lo AND $hi"
    s"""CASE WHEN (SELECT count(*) $from) > 100
       |THEN (SELECT avg(l_discount) $from)
       |ELSE (SELECT avg(l_extendedprice) $from) END""".stripMargin
  }

  private val outer = "FROM region WHERE r_regionkey = 1"

  // The same shape as TPC-DS q9.
  private val bucketQuery =
    (0 until 5).map(i => bucket(i * 10 + 1, i * 10 + 10)).mkString("SELECT ", ", ", s" $outer")

  test("different filters are merged into one scan") {
    check(bucketQuery, 1)
  }

  test("empty, overlapping and missing filters") {
    check(
      s"""SELECT (SELECT count(*) FROM lineitem WHERE l_quantity > 1000),
         |  (SELECT avg(l_tax) FROM lineitem WHERE l_quantity > 1000),
         |  (SELECT sum(l_tax) FROM lineitem WHERE l_quantity < 30),
         |  (SELECT sum(l_tax) FROM lineitem WHERE l_quantity > 20),
         |  (SELECT count(*) FROM lineitem)
         |$outer""".stripMargin,
      1
    )
  }

  test("subqueries that are not safe to merge are left alone") {
    // Distinct aggregates over different columns would each add a copy of every row.
    check(
      s"""SELECT (SELECT count(DISTINCT l_suppkey) FROM lineitem WHERE l_quantity < 10),
         |  (SELECT count(DISTINCT l_partkey) FROM lineitem WHERE l_quantity > 40)
         |$outer""".stripMargin,
      2
    )
    check(
      s"""SELECT (SELECT sum(l_tax / l_discount) FROM lineitem WHERE l_discount <> 0),
         |  (SELECT sum(l_tax) FROM lineitem WHERE l_quantity > 40)
         |$outer""".stripMargin,
      2
    )
  }

  test("distinct aggregates over the same column are merged") {
    check(
      s"""SELECT (SELECT count(DISTINCT l_suppkey) FROM lineitem WHERE l_quantity < 10),
         |  (SELECT count(DISTINCT l_suppkey) FROM lineitem WHERE l_quantity > 40),
         |  (SELECT sum(l_tax) FROM lineitem WHERE l_quantity > 40)
         |$outer""".stripMargin,
      1
    )
  }

  // The same shape as TPC-DS q28.
  test("cross-joined aggregates are merged into one scan") {
    def branch(i: Int, lo: Int, hi: Int): String =
      s"""(SELECT avg(l_extendedprice) p$i, count(l_extendedprice) c$i,
         |  count(DISTINCT l_extendedprice) d$i
         |FROM lineitem
         |WHERE l_quantity BETWEEN $lo AND $hi AND (l_discount < 0.05 OR l_tax > 0.0$i)) b$i
         |""".stripMargin
    check(
      (0 until 4).map(i => branch(i, i * 10 + 1, i * 10 + 10)).mkString("SELECT * FROM ", ", ", ""),
      1)
  }

  test("cross-joined aggregates keep their column order next to other inputs") {
    check(
      """SELECT * FROM
        |  (SELECT count(*) a FROM lineitem WHERE l_quantity < 10) s1,
        |  (SELECT count(*) r, max(r_regionkey) m FROM region) s2,
        |  (SELECT sum(l_tax) b FROM lineitem WHERE l_quantity > 40) s3,
        |  (SELECT count(*) c FROM lineitem WHERE l_quantity > 1000) s4
        |""".stripMargin,
      1
    )
    // The same input for every aggregate. No filter flags are needed.
    check(
      """SELECT * FROM
        |  (SELECT count(*) a FROM lineitem WHERE l_quantity < 10) s1,
        |  (SELECT sum(l_tax) b FROM lineitem WHERE l_quantity < 10) s2
        |""".stripMargin,
      1
    )
  }

  // The same shape as TPC-DS q88.
  test("aggregates over the same joins with different filters are merged") {
    def branch(i: Int, priority: String): String =
      s"""(SELECT count(*) c$i FROM lineitem, orders, supplier
         |WHERE l_orderkey = o_orderkey AND l_suppkey = s_suppkey AND s_nationkey < 20
         |  AND o_orderpriority = '$priority' AND o_totalprice > ${i * 1000}) s$i
         |""".stripMargin
    val priorities = Seq("1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED")
    check(
      priorities.zipWithIndex
        .map { case (p, i) => branch(i, p) }
        .mkString("SELECT * FROM ", ", ", ""),
      1)
    // Scalar subqueries over the same joins.
    check(
      s"""SELECT
         |  (SELECT count(*) FROM lineitem, orders
         |   WHERE l_orderkey = o_orderkey AND o_orderpriority = '1-URGENT'),
         |  (SELECT avg(l_tax) FROM lineitem, orders
         |   WHERE l_orderkey = o_orderkey AND o_orderpriority = '5-LOW' AND l_quantity > 10)
         |$outer""".stripMargin,
      1
    )
  }

  test("cross-joined aggregates that differ in more than filters are left alone") {
    // Different joins.
    check(
      """SELECT * FROM
        |  (SELECT count(*) a FROM lineitem, orders
        |   WHERE l_orderkey = o_orderkey AND o_totalprice > 1000) s1,
        |  (SELECT count(*) b FROM lineitem, supplier
        |   WHERE l_suppkey = s_suppkey AND s_nationkey < 20) s2
        |""".stripMargin,
      2
    )
    // Not a cross join.
    check(
      """SELECT * FROM
        |  (SELECT count(*) a FROM lineitem WHERE l_quantity < 10) s1
        |  JOIN (SELECT count(*) b FROM lineitem WHERE l_quantity > 40) s2 ON a < b
        |""".stripMargin,
      2
    )
  }

  test("maxFilters and the enabled flag") {
    withSQLConf(maxFilters -> "4") {
      check(bucketQuery, 5)
    }
    withSQLConf(enabled -> "false") {
      runQueryAndCompare(bucketQuery)(df => assert(scanCounts(df) == ((5, 0))))
    }
  }
}
