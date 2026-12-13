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
package com.netflix.atlas.chart

import com.netflix.atlas.chart.model.GraphDef
import com.netflix.atlas.chart.model.LineDef
import com.netflix.atlas.chart.model.LineStyle
import com.netflix.atlas.chart.model.PlotDef
import com.netflix.atlas.core.model.ArrayTimeSeq
import com.netflix.atlas.core.model.DsType
import com.netflix.atlas.core.model.TimeSeries
import munit.FunSuite

import java.time.Instant

class LegendEntriesPerPlotSuite extends FunSuite {

  private val engine = new DefaultGraphEngine
  private val max = GraphConstants.MaxLinesInLegend
  private val step = 60000L

  private def lines(n: Int, style: LineStyle = LineStyle.LINE): List[LineDef] = {
    val seq = new ArrayTimeSeq(DsType.Gauge, 0L, step, Array(1.0))
    (0 until n).toList.map { i =>
      LineDef(TimeSeries(Map("name" -> s"a$i"), seq), lineStyle = style)
    }
  }

  private def graphDef(plots: PlotDef*): GraphDef = {
    GraphDef(
      startTime = Instant.ofEpochMilli(0L),
      endTime = Instant.ofEpochMilli(step),
      plots = plots.toList
    )
  }

  test("all of the lines fit") {
    val gdef = graphDef(PlotDef(lines(max / 2)), PlotDef(lines(max / 2)))
    assertEquals(engine.legendEntriesPerPlot(gdef), max)
  }

  test("lines exactly at the limit still fit") {
    val gdef = graphDef(PlotDef(lines(max / 2)), PlotDef(lines(max - max / 2)))
    assertEquals(engine.legendEntriesPerPlot(gdef), max)
  }

  test("one line over the limit is shared") {
    val gdef = graphDef(PlotDef(lines(max / 2)), PlotDef(lines(max - max / 2 + 1)))
    assertEquals(engine.legendEntriesPerPlot(gdef), max / 2)
  }

  test("limit is shared by the plots over the limit") {
    val gdef = graphDef(PlotDef(lines(max)), PlotDef(lines(max)))
    assertEquals(engine.legendEntriesPerPlot(gdef), max / 2)
  }

  test("plot with only heatmap lines does not take a share") {
    val heatmap = PlotDef(lines(3, LineStyle.HEATMAP))
    val gdef = graphDef(heatmap, PlotDef(lines(max + 10)))
    assertEquals(engine.legendEntriesPerPlot(gdef), max)
  }

  test("plots that list entries share the limit with a heatmap only plot") {
    val heatmap = PlotDef(lines(3, LineStyle.HEATMAP))
    val gdef = graphDef(heatmap, PlotDef(lines(max)), PlotDef(lines(max)))
    assertEquals(engine.legendEntriesPerPlot(gdef), max / 2)
  }

  test("only heatmap lines") {
    val gdef = graphDef(PlotDef(lines(3, LineStyle.HEATMAP)))
    assertEquals(engine.legendEntriesPerPlot(gdef), max)
  }
}
