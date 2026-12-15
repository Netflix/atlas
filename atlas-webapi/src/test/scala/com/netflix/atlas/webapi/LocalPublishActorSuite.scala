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
package com.netflix.atlas.webapi

import com.netflix.atlas.core.db.MemoryDatabase
import com.netflix.atlas.core.model.DatapointTuple
import com.netflix.atlas.core.model.DefaultSettings
import com.netflix.atlas.core.model.ItemId
import com.netflix.spectator.api.DefaultRegistry
import com.netflix.spectator.api.ManualClock
import com.typesafe.config.ConfigFactory
import munit.FunSuite

import scala.jdk.CollectionConverters.*

class LocalPublishActorSuite extends FunSuite {

  private val step = DefaultSettings.stepSize

  private def newProcessor(registry: DefaultRegistry) = {
    val db = new MemoryDatabase(
      registry,
      ConfigFactory.parseString("""
          |block-size = 60
          |num-blocks = 2
          |rebuild-frequency = 10s
          |test-mode = true
          |intern-while-building = true
        """.stripMargin)
    )
    new LocalPublishActor.DatapointProcessor(registry, db)
  }

  private def receivedByBucket(registry: DefaultRegistry): Map[String, Long] = {
    registry
      .counters()
      .iterator()
      .asScala
      .filter(_.id.name == "atlas.db.numMetricsReceived")
      .map(c => c.id.tags.asScala.find(_.key == "bucket").get.value -> c.count())
      .toMap
  }

  private def datapoint(name: String, timestamp: Long): DatapointTuple = {
    val tags = Map("name" -> name)
    DatapointTuple(
      ItemId(java.math.BigInteger.valueOf(name.hashCode.toLong & 0xFFFFFFFFL)),
      tags,
      timestamp,
      1.0
    )
  }

  test("age buckets are in the unit of the age") {
    val clock = new ManualClock()
    val registry = new DefaultRegistry(clock)
    val processor = newProcessor(registry)

    val now = 10 * step
    clock.setWallTime(now)
    processor.update(
      List(
        datapoint("fresh", now - 1), // a millisecond old
        datapoint("middle", now - step / 2), // half the step old
        datapoint("old", now - 5 * step), // well over the step
        datapoint("future", now + 1)
      )
    )

    val counts = receivedByBucket(registry)
    assertEquals(counts("future"), 1L)
    assertEquals(counts("old"), 1L)
    // Each datapoint should land in its own bucket. If the ages were read as nanoseconds, the
    // fresh, middle, and old values would all fall into the first bucket.
    assertEquals(counts.size, 4, counts.toString)
    assert(counts.values.forall(_ == 1L), counts.toString)
  }
}
