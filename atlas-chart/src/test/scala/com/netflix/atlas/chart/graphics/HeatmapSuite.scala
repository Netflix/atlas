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
import com.netflix.atlas.chart.model.LineDef
import com.netflix.atlas.chart.model.LineStyle
import com.netflix.atlas.chart.model.PlotDef
import com.netflix.atlas.core.model.DsType
import com.netflix.atlas.core.model.FunctionTimeSeq
import com.netflix.atlas.core.model.TagKey
import com.netflix.atlas.core.model.TimeSeries
import munit.FunSuite

import java.awt.image.BufferedImage
import java.time.Instant

class HeatmapSuite extends FunSuite {

  test("percentileBucketRange: timer") {
    val tags = Map(TagKey.percentile -> "T0042")
    assertEquals(Heatmap.percentileBucketRange(tags), Some(4.915e-5 -> 5.4611e-5))
  }

  test("percentileBucketRange: distribution summary") {
    val tags = Map(TagKey.percentile -> "D0042")
    assertEquals(Heatmap.percentileBucketRange(tags), Some(49150.0 -> 54611.0))
  }

  test("percentileBucketRange: unknown") {
    val tags = Map(TagKey.percentile -> "foo")
    assertEquals(Heatmap.percentileBucketRange(tags), None)
  }

  // Requests are aligned to the step, but a GraphDef created by hand doesn't have to be
  private def partialStepGraph(numSteps: Double): TimeSeriesGraph = {
    val step = 60000L
    val seq = new FunctionTimeSeq(DsType.Gauge, step, _ => 42.0)
    val line = LineDef(TimeSeries(Map("name" -> "a"), seq), lineStyle = LineStyle.HEATMAP)
    TimeSeriesGraph(
      GraphDef(
        startTime = Instant.ofEpochMilli(0L),
        endTime = Instant.ofEpochMilli((step * numSteps).toLong),
        plots = List(PlotDef(List(line)))
      )
    )
  }

  test("range that is not a whole number of steps: counts") {
    val graph = partialStepGraph(10.5)
    val heatmap = graph.heatmaps(0)
    // Every step up to the end of the range, including the partial one, has a count
    (0 until 11).foreach { i =>
      val total = (0 until heatmap.numberOfValueBuckets).map(y => heatmap.count(i * 60000L, y))
      assertEquals(total.sum, 1.0, s"step $i")
    }
  }

  test("range that is not a whole number of steps: draw") {
    val graph = partialStepGraph(10.5)
    val image = new BufferedImage(graph.width, graph.height, BufferedImage.TYPE_INT_ARGB)
    val g = image.createGraphics()
    try graph.draw(g, 0, 0, graph.width, graph.height)
    finally g.dispose()
  }

  test("range that is a whole number of steps") {
    val heatmap = partialStepGraph(10.0).heatmaps(0)
    (0 until 10).foreach { i =>
      val total = (0 until heatmap.numberOfValueBuckets).map(y => heatmap.count(i * 60000L, y))
      assertEquals(total.sum, 1.0, s"step $i")
    }
  }
}
