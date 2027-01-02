/*
 * Copyright 2014-2026 Netflix, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.netflix.atlas.core.model

import com.netflix.atlas.core.stacklang.Interpreter
import munit.FunSuite

class FilterSuite extends FunSuite {

  private val start = 0L
  private val step = 60000L
  private val context = EvalContext(start, start + step, step)

  test("empty result from filtering constant expression") {
    val expr = FilterExpr.Filter(
      MathExpr.Constant(1),
      MathExpr.GreaterThan(MathExpr.Constant(1), MathExpr.Constant(2))
    )
    assert(expr.eval(context, Nil).data.isEmpty)
  }

  test("empty filtered result with binary operation, lhs") {
    val filteredExpr = FilterExpr.Filter(
      MathExpr.Constant(1),
      MathExpr.GreaterThan(MathExpr.Constant(1), MathExpr.Constant(2))
    )
    val expr = MathExpr.Add(filteredExpr, MathExpr.Constant(2))
    assert(expr.eval(context, Nil).data.isEmpty)
  }

  test("empty filtered result with binary operation, rhs") {
    val filteredExpr = FilterExpr.Filter(
      MathExpr.Constant(1),
      MathExpr.GreaterThan(MathExpr.Constant(1), MathExpr.Constant(2))
    )
    val expr = MathExpr.Add(MathExpr.Constant(2), filteredExpr)
    assert(expr.eval(context, Nil).data.isEmpty)
  }

  test("empty filtered result with binary operation, both sides") {
    val filteredExpr = FilterExpr.Filter(
      MathExpr.Constant(1),
      MathExpr.GreaterThan(MathExpr.Constant(1), MathExpr.Constant(2))
    )
    val expr = MathExpr.Add(filteredExpr, filteredExpr)
    assert(expr.eval(context, Nil).data.isEmpty)
  }

  private val interpreter = Interpreter(FilterVocabulary.allWords)

  private def parse(str: String): TimeSeriesExpr = {
    interpreter.execute(str).stack match {
      case ModelDataTypes.TimeSeriesExprType(t) :: Nil => t
      case _                                           => throw new MatchError(str)
    }
  }

  test("toString for max,:stat") {
    val expr =
      "name,sps,:eq,:sum,(,app,),:by,name,sps,:eq,:sum,(,app,),:by,max,:stat,5.0,:const,:gt,:filter"
    assertEquals(parse(expr).toString, expr)
  }

  test("toString for stat-max") {
    val expr = "name,sps,:eq,:sum,(,app,),:by,:stat-max,5.0,:const,:gt,:filter"
    assertEquals(parse(expr).toString, expr)
  }

  test("toString for several stat-aggr uses") {
    val filter = ":stat-max,:stat-avg,5.0,:const,:add,:div,:stat-min,:gt"
    val expr = s"name,sps,:eq,:sum,(,app,),:by,$filter,:filter"
    assertEquals(parse(expr).toString, expr)
  }

  /** Error ratio by node, it is NaN for nodes `b` and `d` that have errors, but no requests. */
  private def errorRatio(op: String): List[TimeSeries] = {
    def ts(name: String, node: String, value: Double): TimeSeries = {
      val seq = new FunctionTimeSeq(DsType.Gauge, step, _ => value)
      TimeSeries(Map("name" -> name, "node" -> node), seq)
    }
    val data = List(("a", 1, 10), ("b", 1, 0), ("c", 5, 10), ("d", 1, 0), ("e", 3, 10)).flatMap {
      case (node, errors, requests) =>
        List(ts("errors", node, errors), ts("requests", node, requests))
    }
    val expr = s"name,errors,:eq,(,node,),:by,name,requests,:eq,(,node,),:by,:div,max,2,:$op"
    parse(expr).eval(context, data).data
  }

  List("topk", "topk-others-min", "topk-others-max", "topk-others-sum", "topk-others-avg").foreach {
    op =>
      test(s"$op: NaN has the lowest priority") {
        assertEquals(errorRatio(op).map(_.tags("node")).toSet - "--others--", Set("c", "e"))
      }
  }

  test("bottomk: NaN has the lowest priority") {
    assertEquals(errorRatio("bottomk").map(_.tags("node")).toSet, Set("a", "e"))
  }
}
