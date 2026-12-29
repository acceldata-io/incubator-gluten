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

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{Attribute, EqualTo, Expression, GreaterThan, GreaterThanOrEqual, In, IsNotNull, LessThan, LessThanOrEqual, Literal}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, DateType, Decimal, DecimalType, IntegerType, LongType, StringType, TimestampType}
import org.apache.spark.unsafe.types.UTF8String

import org.apache.iceberg.expressions.{And => IcebergAnd, Expression => IcebergExpression, NamedReference, UnboundPredicate}
import org.apache.iceberg.expressions.Expression.Operation

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

/**
 * Runtime filters of an Iceberg scan as filters of the native scan.
 *
 * Spark hands a runtime filter (the join keys of the other side of a join) to the Iceberg scan,
 * which drops the files that cannot match. An Iceberg build that also skips Parquet row groups with
 * it keeps the filter on the scan for its readers. The native reader does not use Iceberg's
 * readers, so that filter is given to it as a scan filter here: the native scan then skips row
 * groups by their statistics and drops the remaining rows that cannot match.
 *
 * The filter is known only once the subqueries of the runtime filters have run, that is when the
 * stage of the scan is about to start.
 */
object IcebergRuntimeFilters extends Logging {

  val ENABLED = "spark.gluten.sql.columnar.iceberg.runtimeFilterPushdown.enabled"

  /** IN lists with more values than this are given to the native scan as a value range. */
  val MAX_IN_VALUES = "spark.gluten.sql.columnar.iceberg.runtimeFilterPushdown.maxInValues"

  def enabled: Boolean = SQLConf.get.getConfString(ENABLED, "false").toBoolean

  def maxInValues: Int = SQLConf.get.getConfString(MAX_IN_VALUES, "10000").toInt

  /**
   * The runtime filter the scan keeps for skipping row groups, if this Iceberg build has one and
   * the scan was filtered. Stock Iceberg has no such method, so it is looked up by name.
   */
  def rowGroupFilter(scan: Scan): Option[IcebergExpression] = {
    try {
      var clazz: Class[_] = scan.getClass
      var result: Option[IcebergExpression] = None
      while (clazz != null && result.isEmpty) {
        clazz.getDeclaredMethods.find(
          m => m.getName == "rowGroupFilter" && m.getParameterCount == 0) match {
          case Some(method) =>
            method.setAccessible(true)
            method.invoke(scan) match {
              case e: IcebergExpression => result = Some(e)
              case _ => return None
            }
          case None => clazz = clazz.getSuperclass
        }
      }
      result
    } catch {
      case NonFatal(e) =>
        logWarning(s"Cannot read the runtime filter of ${scan.getClass.getName}", e)
        None
    }
  }

  /**
   * The conjuncts of an Iceberg filter as Spark expressions on the scan's output. A conjunct that
   * cannot be expressed is left out, which only makes the filter keep more rows.
   */
  def convert(
      filter: IcebergExpression,
      output: Seq[Attribute],
      maxInValues: Int): Seq[Expression] = {
    conjuncts(filter).flatMap {
      case p: UnboundPredicate[_] =>
        p.term() match {
          case ref: NamedReference[_] =>
            output
              .find(_.name == ref.name())
              .orElse(output.find(_.name.equalsIgnoreCase(ref.name())))
              .map(convertPredicate(p, _, maxInValues))
              .getOrElse(Nil)
          case _ => Nil
        }
      case _ => Nil
    }
  }

  private def conjuncts(e: IcebergExpression): Seq[IcebergExpression] = e match {
    case and: IcebergAnd => conjuncts(and.left()) ++ conjuncts(and.right())
    case other => Seq(other)
  }

  private def convertPredicate(
      p: UnboundPredicate[_],
      attr: Attribute,
      maxInValues: Int): Seq[Expression] = {
    def one: Option[Literal] =
      Option(p.literal()).flatMap(l => literal(l.value(), attr.dataType))
    p.op() match {
      case Operation.IN =>
        val values = p.literals().asScala.toSeq.map(l => literal(l.value(), attr.dataType))
        if (values.isEmpty || values.exists(_.isEmpty)) {
          Nil
        } else if (values.size <= maxInValues) {
          Seq(In(attr, values.flatten))
        } else {
          val ordering = TypeUtils.getInterpretedOrdering(attr.dataType)
          val sorted = values.flatten.sortBy(_.value)(ordering)
          Seq(GreaterThanOrEqual(attr, sorted.head), LessThanOrEqual(attr, sorted.last))
        }
      case Operation.EQ => one.map(EqualTo(attr, _)).toSeq
      case Operation.LT => one.map(LessThan(attr, _)).toSeq
      case Operation.LT_EQ => one.map(LessThanOrEqual(attr, _)).toSeq
      case Operation.GT => one.map(GreaterThan(attr, _)).toSeq
      case Operation.GT_EQ => one.map(GreaterThanOrEqual(attr, _)).toSeq
      case Operation.NOT_NULL => Seq(IsNotNull(attr))
      case _ => Nil
    }
  }

  /** An Iceberg literal value as a Spark literal of the column's type. */
  private def literal(value: Any, dataType: DataType): Option[Literal] = {
    val converted: Option[Any] = (dataType, value) match {
      case (IntegerType | DateType, n: Number) => Some(n.intValue())
      case (LongType | TimestampType, n: Number) => Some(n.longValue())
      case (StringType, s: CharSequence) => Some(UTF8String.fromString(s.toString))
      case (d: DecimalType, b: java.math.BigDecimal) if b.scale() == d.scale =>
        Some(Decimal(b, d.precision, d.scale))
      case _ => None
    }
    converted.map(Literal(_, dataType))
  }
}
