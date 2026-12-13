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

import munit.FunSuite

import java.awt.Color
import java.awt.image.BufferedImage
import java.time.Instant
import java.time.ZoneId

class TimeAxisSuite extends FunSuite {

  test("tick marks use the style of the axis after the label for a daylight saving change") {
    // US daylight saving time started at 2024-03-10T10:00:00Z, label shows the change in red
    val start = Instant.parse("2024-03-09T20:00:00Z").toEpochMilli
    val end = Instant.parse("2024-03-10T20:00:00Z").toEpochMilli
    val axis = TimeAxis(Style(Color.BLACK), start, end, 60000L, ZoneId.of("US/Pacific"))

    val x1 = 50
    val x2 = 650
    val image = new BufferedImage(x2 + 50, axis.height + 10, BufferedImage.TYPE_INT_ARGB)
    val g = image.createGraphics()
    try {
      g.setColor(Color.WHITE)
      g.fillRect(0, 0, image.getWidth, image.getHeight)
      axis.draw(g, x1, 2, x2, axis.height + 2)
    } finally {
      g.dispose()
    }

    // The label for the change is red, otherwise the check below doesn't test the bug
    val red = Color.RED.getRGB
    val hasRed = (0 until image.getHeight).exists { y =>
      (0 until image.getWidth).exists(x => image.getRGB(x, y) == red)
    }
    assert(hasRed, "no red pixel, the label for the daylight saving change was not drawn")

    val xscale = axis.scale(x1, x2)
    val majorTicks = axis.ticks(x1, x2).filter(_.major).map(t => xscale(t.timestamp))
    assert(majorTicks.size > 3, majorTicks.toString)
    majorTicks.filter(px => px >= x1 && px <= x2).foreach { px =>
      // The tick mark is 4 pixels below the horizontal line of the axis, the labels start lower
      assertEquals(image.getRGB(px, 4), Color.BLACK.getRGB, s"tick mark at $px")
    }
  }
}
