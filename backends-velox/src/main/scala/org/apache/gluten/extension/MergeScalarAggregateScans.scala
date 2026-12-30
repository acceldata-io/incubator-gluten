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
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}

import scala.collection.mutable

/**
 * Merges aggregates without GROUP BY that read the same file tables under different filters, so the
 * tables are scanned once. It handles two shapes:
 *
 * Uncorrelated scalar subqueries (TPC-DS q9 goes from five `store_sales` scans to one):
 * {{{
 *   (SELECT count(*) FROM t WHERE c1), (SELECT avg(x) FROM t WHERE c2)
 * }}}
 * become two field reads of one shared subquery:
 * {{{
 *   SELECT struct(count(*) FILTER (WHERE f1), avg(x) FILTER (WHERE f2))
 *   FROM (SELECT x, c1 AS f1, c2 AS f2 FROM t WHERE c1 OR c2)
 * }}}
 *
 * Cross-joined aggregates in FROM (TPC-DS q28 and q88):
 * {{{
 *   SELECT * FROM (SELECT count(*) a FROM t WHERE c1) s1, (SELECT count(*) b FROM t WHERE c2) s2
 * }}}
 * become one aggregate:
 * {{{
 *   SELECT count(*) FILTER (WHERE f1) a, count(*) FILTER (WHERE f2) b
 *   FROM (SELECT c1 AS f1, c2 AS f2 FROM t WHERE c1 OR c2)
 * }}}
 *
 * The inputs may be inner joins of file tables, as long as they are the same apart from their
 * filters. The differing filters become flag columns that are carried up through the joins.
 *
 * An aggregate without GROUP BY always returns one row, so the results are unchanged. Every scalar
 * subquery reference holds the same merged plan, so Spark's subquery reuse executes it once.
 *
 * Spark's own MergeScalarSubqueries needs identical filters before Spark 4.2. This rule runs before
 * it, on plans that are already optimized.
 */
case class MergeScalarAggregateScans(spark: SparkSession)
  extends Rule[LogicalPlan]
  with PredicateHelper {
  import MergeScalarAggregateScans._

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!VeloxConfig.get.enableMergeScalarAggregateScans) {
      return plan
    }
    mergeJoinedAggregates(mergeScalarSubqueries(plan))
  }

  // ---------------------------------------------------------------------------------------------
  // Scalar subqueries
  // ---------------------------------------------------------------------------------------------

  private def mergeScalarSubqueries(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsPattern(SCALAR_SUBQUERY)) {
      return plan
    }

    // Keep first-seen order so that the generated plan is deterministic.
    val candidates = mutable.LinkedHashMap.empty[ExprId, Aggregate]
    plan.foreach(_.expressions.foreach(_.foreach {
      case s: ScalarSubquery if s.outerAttrs.isEmpty && s.joinCond.isEmpty =>
        s.plan match {
          case agg: Aggregate if agg.aggregateExpressions.size == 1 && isMergeable(agg) =>
            candidates.put(s.exprId, agg)
          case _ =>
        }
      case _ =>
    }))

    val replacements = groupBySources(candidates.toSeq)(_._2).flatMap(mergeSubqueries).toMap
    if (replacements.isEmpty) {
      plan
    } else {
      plan.transformAllExpressionsWithPruning(_.containsPattern(SCALAR_SUBQUERY)) {
        case s: ScalarSubquery if replacements.contains(s.exprId) => replacements(s.exprId)
      }
    }
  }

  private def mergeSubqueries(group: Seq[(ExprId, Aggregate)]): Seq[(ExprId, Expression)] = {
    val aggregates = group.map(_._2)
    val aligned = align(aggregates.map(_.child)) match {
      // Same filters are handled well by Spark's own rule, so only act when the filters differ.
      case Some(a) if a.flags.distinct.size >= 2 && withinLimits(a, aggregates) => a
      case _ => return Nil
    }
    val flagOf = new FlagResolver(aligned)

    // Identical subqueries share one struct field.
    val fieldOf = mutable.LinkedHashMap.empty[(Option[ExprId], Expression), Alias]
    val ordinals = group.zipWithIndex.map {
      case ((id, agg), i) =>
        val result = rewrite(stripAlias(agg.aggregateExpressions.head), aligned.maps(i))
        val flag = flagOf(i)
        val key = (flag.map(_.exprId), result.canonicalized)
        fieldOf.getOrElseUpdate(key, Alias(mask(result, flag), s"_agg_${fieldOf.size}")())
        id -> fieldOf.keysIterator.indexOf(key)
    }
    val fields = fieldOf.values.toSeq

    val aggregate = Aggregate(Nil, fields, prune(aligned.plan, fields, flagOf.combined))
    val struct = CreateNamedStruct(fields.flatMap(f => Seq(Literal(f.name), f.toAttribute)))
    val merged = Project(Seq(Alias(struct, "mergedValue")()), aggregate)

    logInfo(
      s"Merged ${group.size} scalar subqueries with ${aligned.flags.distinct.size} different " +
        "filters into one scan.")
    ordinals.map { case (id, ordinal) => id -> GetStructField(ScalarSubquery(merged), ordinal) }
  }

  // ---------------------------------------------------------------------------------------------
  // Cross-joined aggregates
  // ---------------------------------------------------------------------------------------------

  private def mergeJoinedAggregates(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsAllPatterns(JOIN, AGGREGATE)) {
      return plan
    }
    plan.transformDownWithPruning(_.containsAllPatterns(JOIN, AGGREGATE)) {
      case j: Join if isCrossJoin(j) => mergeCrossJoin(j).getOrElse(j)
    }
  }

  private def isCrossJoin(plan: LogicalPlan): Boolean = plan match {
    case j: Join =>
      (j.joinType == Inner || j.joinType == Cross) && j.condition.isEmpty && j.hint == JoinHint.NONE
    case _ => false
  }

  private def crossJoinInputs(plan: LogicalPlan): Seq[LogicalPlan] = plan match {
    case j: Join if isCrossJoin(j) => crossJoinInputs(j.left) ++ crossJoinInputs(j.right)
    case other => Seq(other)
  }

  private def mergeCrossJoin(join: Join): Option[LogicalPlan] = {
    val inputs = crossJoinInputs(join)
    val candidates = inputs.zipWithIndex.collect {
      case (agg: Aggregate, i) if isMergeable(agg) => (i, agg)
    }

    // The merged aggregate takes the place of the first aggregate of its group.
    val mergedAt = mutable.Map.empty[Int, Aggregate]
    val removed = mutable.Set.empty[Int]
    groupBySources(candidates)(_._2).foreach {
      group =>
        mergeAggregates(group.map(_._2)).foreach {
          merged =>
            mergedAt(group.head._1) = merged
            removed ++= group.tail.map(_._1)
            logInfo(s"Merged ${group.size} cross-joined aggregates into one.")
        }
    }
    if (mergedAt.isEmpty) {
      return None
    }

    val remaining = inputs.zipWithIndex.collect {
      case (input, i) if !removed.contains(i) => mergedAt.getOrElse(i, input)
    }
    val rebuilt = remaining.reduceLeft[LogicalPlan] {
      case (left, right) => Join(left, right, Inner, None, JoinHint.NONE)
    }
    // The parents refer to the columns by ID, but the column order must also stay the same.
    if (rebuilt.output.map(_.exprId) == join.output.map(_.exprId)) {
      Some(rebuilt)
    } else {
      Some(Project(join.output, rebuilt))
    }
  }

  /** Every aggregate returns exactly one row, so one aggregate can return all of their columns. */
  private def mergeAggregates(aggregates: Seq[Aggregate]): Option[Aggregate] = {
    align(aggregates.map(_.child)).filter(withinLimits(_, aggregates)).map {
      aligned =>
        val flagOf = new FlagResolver(aligned)
        val outputs = aggregates.zipWithIndex.flatMap {
          case (agg, i) =>
            // Keep the IDs of the output columns, because the parents refer to them.
            agg.aggregateExpressions.map {
              e => mask(rewrite(e, aligned.maps(i)), flagOf(i)).asInstanceOf[NamedExpression]
            }
        }
        Aggregate(Nil, outputs, prune(aligned.plan, outputs, flagOf.combined))
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Shared
  // ---------------------------------------------------------------------------------------------

  /** An aggregate without GROUP BY, with results and an input that are safe to merge. */
  private def isMergeable(agg: Aggregate): Boolean = {
    // Match by type, because the arity of Aggregate differs between Spark versions.
    agg.groupingExpressions.isEmpty && agg.aggregateExpressions.forall(isSafeResult) &&
    isSupportedInput(agg.child)
  }

  private def isSafeResult(result: Expression): Boolean = {
    val aggs = result.collect { case ae: AggregateExpression => ae }
    aggs.nonEmpty && !result.containsPattern(PLAN_EXPRESSION) && result.deterministic &&
    // Velox computes aggregate inputs before it applies the mask, so an input must not be able to
    // fail on a row that its own filter would have removed, e.g. `avg(a / b) WHERE b <> 0`.
    aggs.forall(ae => ae.filter.isEmpty && ae.aggregateFunction.children.forall(isSafe))
  }

  /**
   * Filters, projections and inner joins over file tables. After the merge they see rows that only
   * some of the aggregates wanted, so their expressions must not be able to fail on such a row.
   */
  private def isSupportedInput(plan: LogicalPlan): Boolean = plan match {
    case r: LogicalRelation => r.relation.isInstanceOf[HadoopFsRelation] && !r.isStreaming
    case Filter(condition, child) =>
      condition.deterministic && !condition.containsPattern(PLAN_EXPRESSION) &&
      isSupportedInput(child)
    case Project(list, child) => list.forall(isSafe) && isSupportedInput(child)
    case j: Join =>
      (j.joinType == Inner || j.joinType == Cross) && j.condition.forall(isSafe) &&
      isSupportedInput(j.left) && isSupportedInput(j.right)
    case _ => false
  }

  private def isSafe(e: Expression): Boolean = e match {
    case _: Attribute | _: Literal => true
    case _: And | _: Or | _: Not | _: IsNull | _: IsNotNull | _: BinaryComparison | _: In =>
      e.children.forall(isSafe)
    case s: InSet => isSafe(s.child)
    case a: Alias => isSafe(a.child)
    case UnscaledValue(child) => isSafe(child)
    case c: Cast => Cast.canUpCast(c.child.dataType, c.dataType) && isSafe(c.child)
    case _ => false
  }

  /** Only aggregates that read the same tables in the same order can be merged. */
  private def groupBySources[T](items: Seq[T])(aggregate: T => Aggregate): Seq[Seq[T]] = {
    val groups = mutable.LinkedHashMap.empty[Seq[LogicalPlan], mutable.ArrayBuffer[T]]
    items.foreach {
      item =>
        val sources = aggregate(item).child.collectLeaves().map(_.canonicalized)
        groups.getOrElseUpdate(sources, mutable.ArrayBuffer.empty) += item
    }
    groups.values.map(_.toSeq).filter(_.size >= 2).toSeq
  }

  private def withinLimits(aligned: Aligned, aggregates: Seq[Aggregate]): Boolean = {
    // Distinct aggregates over different columns would each add a copy of every row (Expand).
    val distinctInputs = aggregates.zip(aligned.maps).flatMap {
      case (agg, map) =>
        agg.aggregateExpressions.flatMap(_.collect {
          case ae: AggregateExpression if ae.isDistinct =>
            ExpressionSet(ae.aggregateFunction.children.map(rewrite(_, map)))
        })
    }
    distinctInputs.distinct.size <= 1 &&
    aligned.flags.distinct.size <= VeloxConfig.get.mergeScalarAggregateScansMaxFilters
  }

  /**
   * Merges plans that are the same apart from their filters. Each plan gets a list of flag columns
   * of the merged plan: a row of the merged plan belongs to the plan when all of them are true.
   */
  private def align(plans: Seq[LogicalPlan]): Option[Aligned] = {
    val head = plans.head
    if (plans.tail.forall(_.canonicalized == head.canonicalized)) {
      // Each plan has its own attribute IDs. Map them by position.
      val maps = plans.map(p => AttributeMap(p.output.zip(head.output)))
      Some(Aligned(head, maps, plans.map(_ => Nil)))
    } else if (plans.exists(_.isInstanceOf[Filter])) {
      alignFilters(plans)
    } else if (plans.forall(_.isInstanceOf[Project])) {
      alignProjects(plans.map(_.asInstanceOf[Project]))
    } else if (plans.forall(_.isInstanceOf[Join])) {
      alignJoins(plans.map(_.asInstanceOf[Join]))
    } else {
      None
    }
  }

  private def alignFilters(plans: Seq[LogicalPlan]): Option[Aligned] = {
    val (conditions, children) = plans.map {
      case Filter(condition, child) => (splitConjunctivePredicates(condition), child)
      case other => (Nil, other)
    }.unzip
    align(children).flatMap {
      below =>
        val filters = conditions.zip(below.maps).map {
          case (conjuncts, map) => ExpressionSet(conjuncts.map(rewrite(_, map)))
        }
        // Conjuncts that every plan has stay as plain filters, which keeps their pushdown.
        val common = filters.reduce(_ intersect _)
        val residuals = filters.map(_.filterNot(common.contains).toSeq)

        // The filters now also see rows that only the other plans kept below.
        val seesMoreRows = below.flags.exists(_.nonEmpty)
        // Different partition predicates may each prune to a few partitions. Scanning the union of
        // them with the union of the columns can be slower, so leave those plans alone.
        val partitionColumns = AttributeSet(partitionAttributes(below.plan))
        if (
          (seesMoreRows && !filters.forall(_.forall(isSafe))) ||
          residuals.exists(_.exists(_.references.intersect(partitionColumns).nonEmpty))
        ) {
          None
        } else {
          // One flag per distinct filter, so each filter is evaluated once for all of its plans.
          val flagOf = mutable.LinkedHashMap.empty[(Seq[ExprId], ExpressionSet), Alias]
          val terms = below.flags.zip(residuals).map { case (flags, residual) => flags ++ residual }
          val flags = below.flags.zip(residuals).zip(terms).map {
            case ((childFlags, Seq()), _) => childFlags
            case ((childFlags, residual), term) =>
              val key = (childFlags.map(_.exprId), ExpressionSet(residual))
              Seq(
                flagOf
                  .getOrElseUpdate(key, Alias(term.reduceLeft(And), s"_filter_${flagOf.size}")())
                  .toAttribute)
          }
          // A plan without a flag keeps every row, so there is nothing to filter then.
          val rowFilter = if (terms.exists(_.isEmpty)) {
            None
          } else {
            terms.map(_.reduceLeft(And)).distinct.reduceLeftOption(Or)
          }
          val filtered = (common.toSeq ++ rowFilter)
            .reduceLeftOption(And)
            .map(Filter(_, below.plan))
            .getOrElse(below.plan)
          val plan = if (flagOf.isEmpty) {
            filtered
          } else {
            Project(filtered.output ++ flagOf.values, filtered)
          }
          Some(Aligned(plan, below.maps, flags))
        }
    }
  }

  private def alignProjects(projects: Seq[Project]): Option[Aligned] = {
    align(projects.map(_.child)).map {
      below =>
        val merged = mutable.ArrayBuffer.empty[NamedExpression]
        val maps = projects.zip(below.maps).map {
          case (project, map) =>
            AttributeMap(project.projectList.map {
              e =>
                val rewritten = rewrite(e, map).asInstanceOf[NamedExpression]
                val existing = merged.find {
                  case a: Alias if rewritten.isInstanceOf[Alias] =>
                    a.child.semanticEquals(rewritten.asInstanceOf[Alias].child)
                  case other => other.exprId == rewritten.exprId
                }
                e.toAttribute -> existing.getOrElse {
                  merged += rewritten
                  rewritten
                }.toAttribute
            })
        }
        val listed = merged.map(_.exprId).toSet
        val flags = below.flags.flatten.distinct.filterNot(f => listed.contains(f.exprId))
        Aligned(Project(merged.toSeq ++ flags, below.plan), maps, below.flags)
    }
  }

  private def alignJoins(joins: Seq[Join]): Option[Aligned] = {
    val head = joins.head
    if (!joins.forall(j => j.joinType == head.joinType && j.hint == head.hint)) {
      return None
    }
    for {
      left <- align(joins.map(_.left))
      right <- align(joins.map(_.right))
      maps = left.maps.zip(right.maps).map { case (l, r) => AttributeMap(l.toSeq ++ r.toSeq) }
      conditions = joins.zip(maps).map {
        case (j, map) =>
          j.condition.map(c => ExpressionSet(splitConjunctivePredicates(rewrite(c, map))))
      }
      if conditions.distinct.size == 1
    } yield {
      val condition = head.condition.map(rewrite(_, maps.head))
      val flags = left.flags.zip(right.flags).map { case (l, r) => l ++ r }
      Aligned(Join(left.plan, right.plan, head.joinType, condition, head.hint), maps, flags)
    }
  }

  /** The plan is already optimized, so prune the columns here. */
  private def prune(
      plan: LogicalPlan,
      outputs: Seq[NamedExpression],
      combinedFlags: Seq[Alias]): LogicalPlan = {
    val needed = AttributeSet(outputs.flatMap(_.references))
    Project(plan.output.filter(needed.contains) ++ combinedFlags, plan)
  }

  private def partitionAttributes(plan: LogicalPlan): Seq[Attribute] = plan match {
    // Match by type, because the arity of LogicalRelation differs between Spark versions.
    case r: LogicalRelation =>
      r.relation match {
        case fs: HadoopFsRelation =>
          val resolver = conf.resolver
          r.output.filter(a => fs.partitionSchema.exists(p => resolver(p.name, a.name)))
        case _ => Nil
      }
    case _ => Nil
  }
}

object MergeScalarAggregateScans {

  /**
   * @param plan
   *   the merged plan
   * @param maps
   *   for each original plan, its output attributes mapped to those of the merged plan
   * @param flags
   *   for each original plan, the flag columns that select its rows. Empty selects every row.
   */
  private case class Aligned(
      plan: LogicalPlan,
      maps: Seq[AttributeMap[Attribute]],
      flags: Seq[Seq[Attribute]])

  /** Gives each original plan one flag column for its aggregates, or none if it keeps all rows. */
  private class FlagResolver(aligned: Aligned) {
    private val aliases = mutable.LinkedHashMap.empty[Seq[ExprId], Alias]

    def apply(i: Int): Option[Attribute] = aligned.flags(i) match {
      case Seq() => None
      case Seq(flag) => Some(flag)
      case flags =>
        // Flags from both sides of a join. An aggregate filter must be a single column.
        val alias = aliases.getOrElseUpdate(
          flags.map(_.exprId),
          Alias(flags.reduceLeft[Expression](And), s"_filter_and_${aliases.size}")())
        Some(alias.toAttribute)
    }

    /** The flags that were created here and still have to be projected. Call after `apply`. */
    def combined: Seq[Alias] = aliases.values.toSeq
  }

  private def rewrite(e: Expression, map: AttributeMap[Attribute]): Expression = e.transform {
    case a: Attribute => map.getOrElse(a, a)
  }

  private def stripAlias(e: Expression): Expression = e match {
    case a: Alias => a.child
    case other => other
  }

  private def mask(e: Expression, flag: Option[Attribute]): Expression = e.transform {
    case ae: AggregateExpression =>
      ae.copy(filter = flag, resultId = NamedExpression.newExprId)
  }
}
