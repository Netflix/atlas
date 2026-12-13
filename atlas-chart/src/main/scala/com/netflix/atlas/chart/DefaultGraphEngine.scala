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

import java.awt.Font
import java.awt.RenderingHints
import java.awt.image.BufferedImage
import java.awt.image.RenderedImage
import java.time.Duration
import java.time.ZonedDateTime

import com.netflix.atlas.chart.graphics.ChartSettings
import com.netflix.atlas.chart.graphics.Element
import com.netflix.atlas.chart.graphics.HorizontalPadding
import com.netflix.atlas.chart.graphics.Text
import com.netflix.atlas.chart.graphics.TimeSeriesGraph
import com.netflix.atlas.chart.model.GraphDef
import com.netflix.atlas.core.util.Strings
import com.netflix.atlas.core.util.UnitPrefix
import com.netflix.iep.config.ConfigManager

class DefaultGraphEngine extends PngGraphEngine {

  private val renderingHints = {
    import scala.jdk.CollectionConverters.*
    val config = ConfigManager.dynamicConfig().getConfig("atlas.chart.rendering-hints")
    config.entrySet.asScala.toList.map { entry =>
      val k = getField(entry.getKey).asInstanceOf[RenderingHints.Key]
      val v = getField(entry.getValue.unwrapped.asInstanceOf[String])
      k -> v
    }
  }

  private def getField(name: String): AnyRef = {
    classOf[RenderingHints].getField(name).get(null)
  }

  override def name: String = "png"

  override def createImage(gdef: GraphDef): RenderedImage = {
    import com.netflix.atlas.chart.graphics.*

    val originalConfig = gdef.computeStats

    // Validate and clamp dimensions
    val validation =
      GraphConstants.validate(originalConfig.width, originalConfig.height, originalConfig.zoom)

    // Apply validated dimensions to the config
    val config = applyValidation(originalConfig, validation)

    val notices = List.newBuilder[String]
    notices ++= config.warnings
    notices ++= validation.warnings

    val aboveCanvas = aboveCanvasElements(config)
    val graph = newGraph(config, aboveCanvas)

    val belowCanvas = List.newBuilder[Element]
    if (config.showLegend) {
      val entriesPerPlot = legendEntriesPerPlot(config)
      val showStats = config.showLegendStats && graph.width >= ChartSettings.minWidthForStats
      belowCanvas += HorizontalPadding(5)
      if (config.plots.size > 1) {
        config.plots.zipWithIndex.foreach {
          case (plot, i) =>
            val label = plot.ylabel.map(s => s"Axis $i: $s").getOrElse(s"Axis $i")
            belowCanvas += Legend(
              config.theme.legend,
              plot,
              graph.heatmaps.get(i),
              Some(label),
              showStats,
              entriesPerPlot
            )
        }
      } else {
        config.plots.foreach { plot =>
          belowCanvas += Legend(
            config.theme.legend,
            plot,
            graph.heatmaps.get(0),
            None,
            showStats,
            entriesPerPlot
          )
        }
      }

      val frame = Strings.toString(Duration.between(config.startTime, config.endTime))
      val endTime = ZonedDateTime.ofInstant(config.endTime, config.timezone).toString
      val step = Strings.toString(Duration.ofMillis(config.step))
      val comment = "Frame: %s, End: %s, Step: %s".format(frame, endTime, step)
      belowCanvas += HorizontalPadding(15)
      belowCanvas += Text(
        comment,
        font = ChartSettings.smallFont,
        alignment = TextAlignment.LEFT,
        style = config.theme.legend.text
      )

      if (config.loadTime > 0 && config.stats.inputLines > 0) {
        val graphLines = config.plots.map(_.lines.size).sum
        val graphDatapoints = graphLines * config.numDatapoints
        val stats = "Fetch: %sms (L: %s, %s, %s; D: %s, %s, %s)".format(
          config.loadTime.toString,
          UnitPrefix.format(config.stats.inputLines.toDouble),
          UnitPrefix.format(config.stats.outputLines.toDouble),
          UnitPrefix.format(graphLines),
          UnitPrefix.format(config.stats.inputDatapoints.toDouble),
          UnitPrefix.format(config.stats.outputDatapoints.toDouble),
          UnitPrefix.format(graphDatapoints.toDouble)
        )
        belowCanvas += Text(
          stats,
          font = ChartSettings.smallFont,
          alignment = TextAlignment.LEFT,
          style = config.theme.legend.text
        )
      } else if (config.loadTime > 0) {
        val stats = "Fetch: %sms".format(config.loadTime.toString)
        belowCanvas += Text(
          stats,
          font = ChartSettings.smallFont,
          alignment = TextAlignment.LEFT,
          style = config.theme.legend.text
        )
      }
    }

    val noticeList = notices.result()
    if (noticeList.nonEmpty && config.showText) {
      val warnings = List.newBuilder[Element]
      warnings += Text(
        "Warnings",
        font = ChartSettings.normalFont.withStyle(Font.BOLD),
        alignment = TextAlignment.LEFT,
        style = config.theme.warnings.text
      )
      noticeList.foreach { notice =>
        warnings += HorizontalPadding(2)
        warnings += ListItem(
          Text(notice, alignment = TextAlignment.LEFT, style = config.theme.warnings.text)
        )
      }
      belowCanvas += HorizontalPadding(15)
      belowCanvas += Block(
        warnings.result(),
        background = Some(config.theme.warnings.background.color)
      )
    }

    val bgColor =
      if (noticeList.nonEmpty && (!config.showText || config.layout.isFixedHeight))
        config.theme.warnings.background.color
      else
        config.theme.image.background.color

    val above = aboveCanvas
    val below = belowCanvas.result()

    val parts = List.newBuilder[Element]
    parts ++= above
    parts += graph
    if (!config.layout.isFixedHeight)
      parts ++= below
    val elements = parts.result()

    val imgWidth = graph.width
    val imgHeight = height(elements, imgWidth)

    // Use validated zoom value from config
    val zoom = config.zoom
    val zoomWidth = (imgWidth * zoom).toInt
    val zoomHeight = (imgHeight * zoom).toInt
    val image = new BufferedImage(zoomWidth, zoomHeight, BufferedImage.TYPE_INT_ARGB)
    val g = image.createGraphics()
    renderingHints.foreach(h => g.setRenderingHint(h._1, h._2))
    g.scale(zoom, zoom)
    g.setColor(bgColor)
    g.fillRect(0, 0, imgWidth, imgHeight)

    var y = 0
    elements.foreach { element =>
      val h = element.getHeight(ChartSettings.refGraphics, imgWidth)
      element.draw(g, 0, y, imgWidth, y + h)
      y += h
    }

    image
  }

  /**
    * Returns the graph element that is used when rendering the image for `gdef`. This is
    * exposed so other outputs, such as the JSON encoding of heatmaps, can use the same
    * settings, e.g. the canvas height that is used to compute the value axis ticks.
    */
  private[chart] def createGraph(gdef: GraphDef): TimeSeriesGraph = {
    val validation = GraphConstants.validate(gdef.width, gdef.height, gdef.zoom)
    val config = applyValidation(gdef, validation)
    newGraph(config, aboveCanvasElements(config))
  }

  private def applyValidation(
    config: GraphDef,
    validation: GraphConstants.ValidationResult
  ): GraphDef = {
    config.copy(
      width = validation.clampedWidth,
      height = validation.clampedHeight,
      zoom = validation.clampedZoom
    )
  }

  private def aboveCanvasElements(config: GraphDef): List[Element] = {
    val aboveCanvas = List.newBuilder[Element]
    config.title.foreach { str =>
      if (config.showText)
        aboveCanvas += Text(str, font = ChartSettings.largeFont, style = config.theme.image.text)
          .truncate(config.width)
    }
    aboveCanvas += HorizontalPadding(5)
    aboveCanvas.result()
  }

  private def newGraph(config: GraphDef, aboveCanvas: List[Element]): TimeSeriesGraph = {
    val hoffset =
      if (config.layout.isFixedHeight) height(aboveCanvas, config.width) else 0
    TimeSeriesGraph(config.copy(height = config.height - hoffset))
  }

  /**
    * Maximum number of legend entries for each plot. If all of the lines fit within the limit,
    * then each plot can use all of it. Otherwise, the limit is shared by the plots that list
    * entries, a plot with only heatmap lines does not take a share.
    */
  private[chart] def legendEntriesPerPlot(config: GraphDef): Int = {
    val max = GraphConstants.MaxLinesInLegend
    if (config.numLines <= max) {
      max
    } else {
      math.max(1, max / config.plots.count(_.legendData.nonEmpty))
    }
  }

  private def height(elements: List[Element], w: Int): Int = {
    elements.foldLeft(0) { (acc, e) =>
      acc + e.getHeight(ChartSettings.refGraphics, w)
    }
  }
}
