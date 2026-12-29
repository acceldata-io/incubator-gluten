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
package org.apache.gluten.extension

import org.apache.gluten.config.VeloxConfig

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{PLAN_EXPRESSION, SCALAR_SUBQUERY}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}

import scala.collection.mutable

/**
 * Merges uncorrelated scalar subqueries that aggregate the same file table under different filters,
 * so the table is scanned once. TPC-DS q9 goes from five `store_sales` scans to one.
 *
 * {{{
 *   (SELECT count(*) FROM t WHERE c1), (SELECT avg(x) FROM t WHERE c2)
 * }}}
 * becomes two field reads of one shared subquery:
 * {{{
 *   SELECT struct(count(*) FILTER (WHERE f1), avg(x) FILTER (WHERE f2))
 *   FROM (SELECT x, c1 AS f1, c2 AS f2 FROM t WHERE c1 OR c2)
 * }}}
 *
 * An aggregate without GROUP BY always returns one row, so the results are unchanged. Every
 * reference holds the same merged plan, so Spark's subquery reuse executes it once.
 *
 * Spark's own MergeScalarSubqueries needs identical filters before Spark 4.2. This rule runs before
 * it, on subqueries that are already optimized.
 */
case class MergeScalarAggregateScans(spark: SparkSession)
  extends Rule[LogicalPlan]
  with PredicateHelper {
  import MergeScalarAggregateScans._

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (
      !VeloxConfig.get.enableMergeScalarAggregateScans ||
      !plan.containsPattern(SCALAR_SUBQUERY)
    ) {
      return plan
    }

    val candidates = mutable.LinkedHashMap.empty[ExprId, Candidate]
    plan.foreach(_.expressions.foreach(_.foreach {
      case s: ScalarSubquery if s.outerAttrs.isEmpty && s.joinCond.isEmpty =>
        toCandidate(s.plan).foreach(candidates.put(s.exprId, _))
      case _ =>
    }))

    // Keep first-seen order so that the generated plan is deterministic.
    val groups = mutable.LinkedHashMap.empty[LogicalPlan, mutable.ArrayBuffer[(ExprId, Candidate)]]
    candidates.foreach {
      case (id, c) =>
        groups.getOrElseUpdate(c.relation.canonicalized, mutable.ArrayBuffer.empty) += ((id, c))
    }

    val replacements = groups.values.flatMap(g => merge(g.toSeq)).toMap
    if (replacements.isEmpty) {
      plan
    } else {
      plan.transformAllExpressionsWithPruning(_.containsPattern(SCALAR_SUBQUERY)) {
        case s: ScalarSubquery if replacements.contains(s.exprId) => replacements(s.exprId)
      }
    }
  }

  /** Matches Aggregate(no grouping) over an optional Project and Filter over a file relation. */
  private def toCandidate(plan: LogicalPlan): Option[Candidate] = plan match {
    // Match by type, because the arity of Aggregate differs between Spark versions.
    case agg: Aggregate if agg.groupingExpressions.isEmpty && agg.aggregateExpressions.size == 1 =>
      val (project, belowProject) = agg.child match {
        case Project(list, c) => (list, c)
        case c => (Nil, c)
      }
      val (condition, source) = belowProject match {
        case Filter(cond, c) => (Some(cond), c)
        case c => (None, c)
      }
      val aliases = AttributeMap(project.collect { case a: Alias => a.toAttribute -> a.child })
      val output = agg.aggregateExpressions.head match {
        case a: Alias => a.child
        case other => other
      }
      val result = output.transform {
        case a: Attribute if aliases.contains(a) => aliases(a)
      }
      source match {
        case r: LogicalRelation
            if r.relation.isInstanceOf[HadoopFsRelation] && !r.isStreaming &&
              isSafeResult(result) && condition.forall(isSafeCondition) =>
          Some(Candidate(result, condition.map(splitConjunctivePredicates).getOrElse(Nil), r))
        case _ => None
      }
    case _ => None
  }

  private def isSafeResult(result: Expression): Boolean = {
    val aggs = result.collect { case ae: AggregateExpression => ae }
    aggs.nonEmpty && !result.containsPattern(PLAN_EXPRESSION) && result.deterministic &&
    aggs.forall(
      ae =>
        // Several distinct aggregates with different filters would be planned with Expand.
        !ae.isDistinct && ae.filter.isEmpty &&
          ae.aggregateFunction.children.forall(isSafeInput))
  }

  /**
   * Velox computes aggregate inputs before it applies the mask, so an input must not be able to
   * fail on a row that its own filter would have removed, e.g. `avg(a / b) WHERE b <> 0`.
   */
  private def isSafeInput(e: Expression): Boolean = e match {
    case _: Attribute | _: Literal => true
    case UnscaledValue(child) => isSafeInput(child)
    case c: Cast => Cast.canUpCast(c.child.dataType, c.dataType) && isSafeInput(c.child)
    case _ => false
  }

  private def isSafeCondition(e: Expression): Boolean =
    e.deterministic && !e.containsPattern(PLAN_EXPRESSION)

  private def merge(group: Seq[(ExprId, Candidate)]): Seq[(ExprId, Expression)] = {
    val target = group.head._2.relation
    // Each subquery has its own attribute IDs for the relation. Map them by position.
    val aligned = group.map { case (id, c) => id -> c.alignTo(target) }

    // Same filters are handled well by Spark's own rule, so only act when the filters differ.
    val distinctFilters = aligned.map(_._2).foldLeft(Vector.empty[ExpressionSet]) {
      (seen, c) =>
        val set = ExpressionSet(c.conjuncts)
        if (seen.contains(set)) seen else seen :+ set
    }
    if (
      distinctFilters.size < 2 ||
      distinctFilters.size > VeloxConfig.get.mergeScalarAggregateScansMaxFilters
    ) {
      return Nil
    }

    // Conjuncts that every subquery has stay as plain filters, which keeps their pushdown.
    val common = distinctFilters.reduce(_ intersect _)
    val residuals = distinctFilters.map(_.filterNot(common.contains).toSeq)

    // Different partition predicates may each prune to a few partitions. Scanning the union of them
    // with the union of the columns can be slower, so leave those subqueries alone.
    val partitionColumns = AttributeSet(partitionAttributes(target))
    if (residuals.exists(_.exists(_.references.intersect(partitionColumns).nonEmpty))) {
      return Nil
    }

    // One flag per distinct filter, so each filter is evaluated once for all of its aggregates.
    val flags = residuals.zipWithIndex.map {
      case (Seq(), _) => None
      case (r, i) => Some(Alias(r.reduceLeft(And), s"_filter_$i")())
    }
    val rowFilter = common.toSeq ++ {
      if (flags.contains(None)) None else flags.flatten.map(_.child).reduceOption(Or)
    }

    // Identical subqueries share one struct field.
    val fieldOf = mutable.LinkedHashMap.empty[(Int, Expression), Alias]
    val ordinals = aligned.map {
      case (id, c) =>
        val filterIndex = distinctFilters.indexOf(ExpressionSet(c.conjuncts))
        val key = (filterIndex, c.result.canonicalized)
        fieldOf.getOrElseUpdate(
          key, {
            val masked = c.result.transform {
              case ae: AggregateExpression =>
                ae.copy(
                  filter = flags(filterIndex).map(_.toAttribute),
                  resultId = NamedExpression.newExprId)
            }
            Alias(masked, s"_agg_${fieldOf.size}")()
          }
        )
        id -> fieldOf.keysIterator.indexOf(key)
    }
    val fields = fieldOf.values.toSeq

    val needed = AttributeSet(fields.flatMap(_.references))
    val filtered = rowFilter.reduceLeftOption(And).map(Filter(_, target)).getOrElse(target)
    // The subquery is already optimized, so prune the columns here.
    val pruned = Project(target.output.filter(needed.contains) ++ flags.flatten, filtered)
    val aggregate = Aggregate(Nil, fields, pruned)
    val struct = CreateNamedStruct(
      fields.flatMap(f => Seq(Literal(f.name), f.toAttribute)))
    val merged = Project(Seq(Alias(struct, "mergedValue")()), aggregate)

    logInfo(
      s"Merged ${group.size} scalar subqueries with ${distinctFilters.size} different filters " +
        "into one scan.")
    ordinals.map { case (id, ordinal) => id -> GetStructField(ScalarSubquery(merged), ordinal) }
  }

  private def partitionAttributes(relation: LogicalRelation): Seq[Attribute] =
    relation.relation match {
      case fs: HadoopFsRelation =>
        val resolver = conf.resolver
        relation.output.filter(a => fs.partitionSchema.exists(p => resolver(p.name, a.name)))
      case _ => Nil
    }
}

object MergeScalarAggregateScans {
  private case class Candidate(
      result: Expression,
      conjuncts: Seq[Expression],
      relation: LogicalRelation) {

    def alignTo(target: LogicalRelation): Candidate = {
      val mapping = AttributeMap(relation.output.zip(target.output))
      def align(e: Expression): Expression = e.transform {
        case a: Attribute => mapping.getOrElse(a, a)
      }
      copy(result = align(result), conjuncts = conjuncts.map(align), relation = target)
    }
  }
}
