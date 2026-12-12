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
package com.netflix.atlas.chart.graphics

import com.netflix.atlas.chart.model.GraphDef
import com.netflix.atlas.chart.model.Layout
import com.netflix.atlas.chart.model.LineDef
import com.netflix.atlas.chart.model.LineStyle
import com.netflix.atlas.chart.model.PlotDef
import com.netflix.atlas.core.model.ArrayTimeSeq
import com.netflix.atlas.core.model.DsType
import com.netflix.atlas.core.model.TimeSeries
import munit.FunSuite

import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset

class TimeSeriesGraphSuite extends FunSuite {

  private val step = 60000L

  private val twoZones: List[ZoneId] = List(ZoneOffset.UTC, ZoneId.of("US/Pacific"))

  private def heatmapGraph(
    height: Int,
    layout: Layout,
    onlyGraph: Boolean,
    zones: List[ZoneId]
  ): GraphDef = {
    val values = Array.tabulate(10)(i => i * 100.0)
    val seq = new ArrayTimeSeq(DsType.Gauge, 0L, step, values)
    val line = LineDef(TimeSeries(Map("name" -> "a"), seq), lineStyle = LineStyle.HEATMAP)
    GraphDef(
      startTime = Instant.ofEpochMilli(0L),
      endTime = Instant.ofEpochMilli(step * 10L),
      plots = List(PlotDef(List(line))),
      height = height,
      layout = layout,
      onlyGraph = onlyGraph,
      timezones = zones
    )
  }

  /**
    * The value axis ticks for the area that `draw` uses for the canvas, the graph height
    * without the time axes. `draw` passes the same range to the value axis and the grid.
    */
  private def drawnTicks(graph: TimeSeriesGraph): List[Double] = {
    val timeAxisH = if (graph.graphDef.onlyGraph) 10 else graph.timeAxis.height
    val chartEnd = graph.height - timeAxisH * graph.timeAxes.size
    graph.yaxes.head.ticks(0, chartEnd).map(_.v)
  }

  // Check a range of heights, the number of ticks only changes at some of them
  private def check(
    layout: Layout,
    onlyGraph: Boolean,
    zones: List[ZoneId] = List(ZoneOffset.UTC)
  ): Unit = {
    (0 to 500).foreach { height =>
      val graph = TimeSeriesGraph(heatmapGraph(height, layout, onlyGraph, zones))
      val heatmap = graph.heatmaps(0)
      assertEquals(
        heatmap.yTicks.map(_.v).toList,
        drawnTicks(graph),
        s"height=$height layout=$layout onlyGraph=$onlyGraph"
      )
    }
  }

  test("heatmap cells use the same ticks as the value axis") {
    check(Layout.CANVAS, onlyGraph = false)
  }

  test("heatmap cells use the same ticks as the value axis: fixed height") {
    check(Layout.IMAGE, onlyGraph = false)
  }

  test("heatmap cells use the same ticks as the value axis: only graph") {
    check(Layout.CANVAS, onlyGraph = true)
  }

  test("heatmap cells use the same ticks as the value axis: multiple time axes") {
    check(Layout.CANVAS, onlyGraph = false, twoZones)
    check(Layout.IMAGE, onlyGraph = false, twoZones)
    check(Layout.CANVAS, onlyGraph = true, twoZones)
  }
}
