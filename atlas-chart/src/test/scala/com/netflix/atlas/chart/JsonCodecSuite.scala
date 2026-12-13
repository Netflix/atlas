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
import com.netflix.atlas.chart.model.Layout
import com.netflix.atlas.chart.model.LineDef
import com.netflix.atlas.chart.model.LineStyle
import com.netflix.atlas.chart.model.PlotDef
import com.netflix.atlas.core.model.ArrayTimeSeq
import com.netflix.atlas.core.model.DsType
import com.netflix.atlas.core.model.TimeSeries
import com.netflix.atlas.json3.Json
import munit.FunSuite

import java.io.ByteArrayInputStream
import java.time.Instant
import java.time.ZoneId

class JsonCodecSuite extends FunSuite {

  private def graphDef(hints: Set[String]): GraphDef = {
    val step = 60_000L
    GraphDef(
      plots = List(PlotDef(List(LineDef(TimeSeries.noData(step))))),
      startTime = Instant.ofEpochMilli(0L),
      endTime = Instant.ofEpochMilli(step),
      renderingHints = hints
    )
  }

  private def fromJson(json: String): GraphDef = {
    JsonCodec.decode(new ByteArrayInputStream(json.getBytes("UTF-8")))
  }

  test("decode - graph-metadata: required only") {
    val json =
      """
        |[
        |    {
        |        "type": "graph-metadata",
        |        "startTime": 0,
        |        "endTime": 60000,
        |        "timezones": [
        |            "Z"
        |        ],
        |        "step": 60000,
        |        "width": 400,
        |        "height": 200,
        |        "layout": "CANVAS",
        |        "zoom": 1,
        |        "legendType": "LABELS_WITH_STATS",
        |        "onlyGraph": false,
        |        "warnings": []
        |    }
        |]
        |""".stripMargin
    val gdef = fromJson(json)
    assertEquals(gdef.startTime.toEpochMilli, 0L)
    assertEquals(gdef.endTime.toEpochMilli, 60_000L)
    assertEquals(gdef.timezones, List(ZoneId.of("Z")))
    assertEquals(gdef.step, 60_000L)
    assertEquals(gdef.width, 400)
    assertEquals(gdef.height, 200)
    assertEquals(gdef.layout, Layout.CANVAS)
    assertEquals(gdef.zoom, 1.0)
    assertEquals(gdef.legendType.toString, "LABELS_WITH_STATS")
    assertEquals(gdef.onlyGraph, false)
    assertEquals(gdef.warnings, List.empty)
    assertEquals(gdef.themeName, "light")
  }

  test("rendering hint: none") {
    val gdef = graphDef(Set.empty)
    val str = JsonCodec.encode(gdef)
    assert(str.contains(""""type":"graph-image""""))
  }

  test("rendering hint: no-image") {
    val gdef = graphDef(Set("no-image"))
    val str = JsonCodec.encode(gdef)
    assert(!str.contains(""""type":"graph-image""""))
  }

  test("encode - heatmap yTicks match the image for any height and layout") {
    val step = 60_000L
    val values = Array.tabulate(10)(i => i * 100.0)
    val seq = new ArrayTimeSeq(DsType.Gauge, 0L, step, values)
    val line = LineDef(TimeSeries(Map("name" -> "a"), seq), lineStyle = LineStyle.HEATMAP)
    List(0, 40, 64, 200, 1500).foreach { height =>
      Layout.values().foreach { layout =>
        val gdef = GraphDef(
          plots = List(PlotDef(List(line))),
          startTime = Instant.ofEpochMilli(0L),
          endTime = Instant.ofEpochMilli(step * 10L),
          height = height,
          layout = layout,
          title = Some("heatmap"),
          renderingHints = Set("no-image")
        )
        // Same graph that is used to render the image, includes space for the title
        val expected =
          new DefaultGraphEngine().createGraph(gdef).heatmaps(0).yTicks.map(_.label).toList
        val json = JsonCodec.encode(gdef)
        val actual = "\"label\": ?\"([^\"]*)\"".r
          .findAllMatchIn(
            json.substring(json.indexOf("\"yTicks\""), json.indexOf("\"colorTicks\""))
          )
          .map(_.group(1))
          .toList
        assertEquals(actual, expected, s"height=$height layout=$layout")
      }
    }
  }

  test("encode - heatmap columns use the step of the heatmap lines") {
    // Hand built graph where the step of the line is not the step of the graph, the image
    // draws a column for each step of the line
    val lineStep = 120_000L
    val values = Array.tabulate(5)(i => i * 100.0)
    val seq = new ArrayTimeSeq(DsType.Gauge, 0L, lineStep, values)
    val line = LineDef(TimeSeries(Map("name" -> "a"), seq), lineStyle = LineStyle.HEATMAP)
    val gdef = GraphDef(
      plots = List(PlotDef(List(line))),
      startTime = Instant.ofEpochMilli(0L),
      endTime = Instant.ofEpochMilli(lineStep * 5L),
      step = 60_000L,
      renderingHints = Set("no-image")
    )
    val heatmap = new DefaultGraphEngine().createGraph(gdef).heatmaps(0)
    assertEquals(heatmap.step, lineStep)

    // One column for each step of the line, with the same counts as the image uses
    val entries = Json.decode[List[Map[String, Any]]](JsonCodec.encode(gdef))
    val data = entries.find(_.get("type").contains("heatmap")).get("data")
    val columns = data.asInstanceOf[Map[String, Any]]("values").asInstanceOf[List[List[Number]]]
    assertEquals(columns.size, 5)
    columns.zipWithIndex.foreach {
      case (column, i) =>
        val expected = (0 until heatmap.numberOfValueBuckets).map { y =>
          heatmap.count(i * lineStep, y)
        }
        assertEquals(column.map(_.doubleValue()), expected.toList, s"column $i")
    }
  }
}
