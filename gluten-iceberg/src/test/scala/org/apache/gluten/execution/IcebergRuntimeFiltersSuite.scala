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

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, EqualTo, GreaterThanOrEqual, In, IsNotNull, LessThanOrEqual, Literal}
import org.apache.spark.sql.types.{DecimalType, DoubleType, IntegerType, LongType, StringType}
import org.apache.spark.unsafe.types.UTF8String

import org.apache.iceberg.expressions.Expressions
import org.scalatest.funsuite.AnyFunSuite

class IcebergRuntimeFiltersSuite extends AnyFunSuite {

  private val item = AttributeReference("ss_item_sk", IntegerType)()
  private val ticket = AttributeReference("ss_ticket_number", LongType)()
  private val name = AttributeReference("name", StringType)()
  private val price = AttributeReference("price", DecimalType(7, 2))()
  private val ratio = AttributeReference("ratio", DoubleType)()
  private val output = Seq(item, ticket, name, price, ratio)

  private def convert(filter: org.apache.iceberg.expressions.Expression, max: Int = 100) =
    IcebergRuntimeFilters.convert(filter, output, max)

  test("an IN list on a column of the scan") {
    val in =
      Expressions.in("ss_item_sk", Integer.valueOf(3), Integer.valueOf(1), Integer.valueOf(2))
    assert(convert(in) == Seq(In(item, Seq(Literal(3), Literal(1), Literal(2)))))
    val longs = Expressions.in("ss_ticket_number", java.lang.Long.valueOf(7L))
    assert(convert(longs) == Seq(In(ticket, Seq(Literal(7L)))))
    val strings = Expressions.in("name", "a", "b")
    assert(
      convert(strings) == Seq(
        In(
          name,
          Seq(
            Literal(UTF8String.fromString("a"), StringType),
            Literal(UTF8String.fromString("b"), StringType)))))
  }

  test("an IN list with more values than the limit becomes a range") {
    val in =
      Expressions.in("ss_item_sk", Integer.valueOf(30), Integer.valueOf(10), Integer.valueOf(20))
    assert(
      convert(in, max = 2) ==
        Seq(GreaterThanOrEqual(item, Literal(10)), LessThanOrEqual(item, Literal(30))))
  }

  test("conjuncts are converted one by one") {
    val filter = Expressions.and(
      Expressions.in("ss_item_sk", Integer.valueOf(1)),
      Expressions.and(
        Expressions.greaterThanOrEqual("ss_ticket_number", java.lang.Long.valueOf(5L)),
        Expressions.notNull("name"))
    )
    assert(
      convert(filter) == Seq(
        In(item, Seq(Literal(1))),
        GreaterThanOrEqual(ticket, Literal(5L)),
        IsNotNull(name)))
    assert(
      convert(Expressions.equal("price", new java.math.BigDecimal("12.50"))) ==
        Seq(EqualTo(
          price,
          Literal(org.apache.spark.sql.types.Decimal("12.50"), DecimalType(7, 2)))))
  }

  test("what cannot be expressed is left out") {
    // a column the scan does not read
    assert(convert(Expressions.in("missing", Integer.valueOf(1))).isEmpty)
    // a type that is not filtered by file bounds
    assert(convert(Expressions.in("ratio", java.lang.Double.valueOf(1.0))).isEmpty)
    // a value of another type than the column
    assert(convert(Expressions.in("ss_item_sk", "x")).isEmpty)
    // predicates other than comparisons with values
    assert(convert(Expressions.isNull("name")).isEmpty)
    assert(
      convert(Expressions.or(
        Expressions.equal("name", "a"),
        Expressions.equal("name", "b"))).isEmpty)
    // the other conjuncts stay
    assert(
      convert(Expressions.and(Expressions.isNull("name"), Expressions.notNull("ss_item_sk"))) ==
        Seq(IsNotNull(item)))
    assert(convert(Expressions.alwaysTrue()).isEmpty)
  }
}
