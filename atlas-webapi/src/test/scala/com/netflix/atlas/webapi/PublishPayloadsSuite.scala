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

import com.netflix.atlas.core.model.Datapoint
import com.netflix.atlas.core.model.DatapointTuple
import com.netflix.atlas.core.model.ItemIdCalculator
import com.netflix.atlas.core.util.SortedTagMap
import munit.FunSuite

import java.util.UUID
import scala.util.Random

class PublishPayloadsSuite extends FunSuite {

  private val timestamp = 1636116180000L

  // Valid ItemId for hand-written compact batch payloads, 16 bytes as hex.
  private val compactId = "0" * 32

  private def datapointTuples(n: Int): List[DatapointTuple] = {
    datapoints(n).map(_.toTuple)
  }

  private def datapoints(n: Int): List[Datapoint] = {
    (0 until n).toList.map { i =>
      val tags = SortedTagMap(
        "name" -> "test",
        "i"    -> i.toString,
        "u"    -> UUID.randomUUID().toString
      )
      val value = i match {
        case 0 => Double.NaN
        case 1 => Double.MinValue
        case 2 => Double.MaxValue
        case 3 => Double.MinPositiveValue
        case 4 => Double.NegativeInfinity
        case 5 => Double.PositiveInfinity
        case _ => Random.nextDouble()
      }
      Datapoint(tags, timestamp, value)
    }
  }

  test("encode and decode empty batch tuples") {
    val input = datapointTuples(0)
    val encoded = PublishPayloads.encodeBatch(Map.empty, input)
    val decoded = PublishPayloads.decodeBatch(encoded)
    assertEquals(decoded, input)
  }

  test("encode and decode empty batch") {
    val input = datapoints(0)
    val encoded = PublishPayloads.encodeBatchDatapoints(Map.empty, input)
    val decoded = PublishPayloads.decodeBatchDatapoints(encoded)
    assertEquals(decoded, input)
  }

  test("encode and decode batch tuples") {
    val input = datapointTuples(10)
    val encoded = PublishPayloads.encodeBatch(Map.empty, input)
    val decoded = PublishPayloads.decodeBatch(encoded)
    assert(decoded.head.value.isNaN)
    assertEquals(decoded.head.tags, input.head.tags)
    assertEquals(decoded.tail, input.tail)
  }

  test("encode and decode batch tuples with common tags") {
    val input = datapointTuples(10)
    val encoded = PublishPayloads.encodeBatch(Map("common" -> "v"), input)
    val decoded = PublishPayloads.decodeBatch(encoded)

    val expected = input.map { d =>
      val tags = d.tags + ("common" -> "v")
      val id = ItemIdCalculator.compute(tags)
      d.copy(id = id, tags = tags)
    }

    assert(decoded.head.value.isNaN)
    assertEquals(decoded.head.tags, expected.head.tags)
    assertEquals(decoded.tail, expected.tail)
  }

  test("encode and decode batch tuples with common tags conflict") {
    val input = datapointTuples(10)
    // value from metric should override
    val encoded = PublishPayloads.encodeBatch(Map("i" -> "c"), input)
    val decoded = PublishPayloads.decodeBatch(encoded)

    assert(decoded.head.value.isNaN)
    assertEquals(decoded.head.tags, input.head.tags)
    assertEquals(decoded.tail, input.tail)
  }

  test("decode batch tuples with common tags after data") {
    val input =
      """
        |{
        |  "metrics": [
        |    {
        |      "tags": {"name": "test", "a": "1", "b": "2"},
        |      "timestamp": 1651170761000,
        |      "value": 1.0
        |    }
        |  ],
        |  "tags": {"common": "v", "b": "3"}
        |}
        |""".stripMargin
    val decoded = PublishPayloads.decodeBatch(input)

    val tags = Map("name" -> "test", "a" -> "1", "b" -> "2", "common" -> "v")
    val id = ItemIdCalculator.compute(tags)
    val expected = List(
      DatapointTuple(
        id = id,
        tags = tags,
        timestamp = 1651170761000L,
        value = 1.0
      )
    )

    assertEquals(decoded, expected)
  }

  test("decode batch with common tags and no metrics") {
    assertEquals(PublishPayloads.decodeBatch("""{"tags": {"a": "1"}}"""), Nil)
    assertEquals(PublishPayloads.decodeBatchDatapoints("""{"tags": {"a": "1"}}"""), Nil)
  }

  test("decode batch tuples with a datapoint without tags") {
    val common = Map("name" -> "test", "a" -> "1")
    val dp = """{"timestamp": 1651170761000, "value": 1.0}"""

    // Common tags before data, the datapoint has the common tags
    val before =
      PublishPayloads.decodeBatch(s"""{"tags": {"name": "test", "a": "1"}, "metrics": [$dp]}""")
    assertEquals(before.map(_.tags), List(common))
    assertEquals(before.map(_.id), List(ItemIdCalculator.compute(common)))

    // Common tags after data
    val after =
      PublishPayloads.decodeBatch(s"""{"metrics": [$dp], "tags": {"name": "test", "a": "1"}}""")
    assertEquals(after.map(_.tags), List(common))
    assertEquals(after.map(_.id), List(ItemIdCalculator.compute(common)))

    // No tags at all, it is left to the validation to reject it
    val none = PublishPayloads.decodeBatch(s"""{"metrics": [$dp]}""")
    assertEquals(none.map(_.tags), List(Map.empty[String, String]))
  }

  test("decode batch datapoints with a datapoint without tags") {
    val dp = """{"timestamp": 1651170761000, "value": 1.0}"""
    val before =
      PublishPayloads.decodeBatchDatapoints(s"""{"tags": {"a": "1"}, "metrics": [$dp]}""")
    assertEquals(before.map(_.tags), List(Map("a" -> "1")))
    val after = PublishPayloads.decodeBatchDatapoints(s"""{"metrics": [$dp], "tags": {"a": "1"}}""")
    assertEquals(after.map(_.tags), List(Map("a" -> "1")))
    val none = PublishPayloads.decodeBatchDatapoints(s"""{"metrics": [$dp]}""")
    assertEquals(none.map(_.tags), List(Map.empty[String, String]))
  }

  test("decode batch with a metric that is not an object") {
    val dp = """{"tags": {"name": "a"}, "timestamp": 1651170761000, "value": 1.0}"""
    // Not dropped, the next item is not read as the fields of the item that is not an object
    val inputs = List("42", "\"a\"", "null", "[]", "[1]", "true")
    inputs.foreach { bad =>
      val json = s"""{"metrics": [$bad, $dp]}"""
      val e1 = intercept[IllegalArgumentException](PublishPayloads.decodeBatch(json))
      assert(e1.getMessage.startsWith("expected START_OBJECT but received"), e1.getMessage)
      intercept[IllegalArgumentException](PublishPayloads.decodeBatchDatapoints(json))
      intercept[IllegalArgumentException](PublishPayloads.decodeList(s"[$bad, $dp]"))
      // At the end of the list
      intercept[IllegalArgumentException](
        PublishPayloads.decodeBatch(s"""{"metrics": [$dp, $bad]}""")
      )
    }
  }

  test("decode batch tuples with common tags before and after data") {
    val metrics =
      """
        |"metrics": [
        |  {
        |    "tags": {"name": "test", "a": "1", "b": "2"},
        |    "timestamp": 1651170761000,
        |    "value": 1.0
        |  }
        |]
        |""".stripMargin
    val inputBefore = s"""{"tags": {"common": "v", "b": "3"}, $metrics}"""
    val inputAfter = s"""{$metrics, "tags": {"common": "v", "b": "3"}}"""

    val decodedBefore = PublishPayloads.decodeBatch(inputBefore)
    val decodedAfter = PublishPayloads.decodeBatch(inputAfter)

    assertEquals(decodedBefore, decodedAfter)
  }

  test("decode batch datapoints with common tags before and after data") {
    val metrics =
      """
        |"metrics": [
        |  {
        |    "tags": {"name": "test", "a": "1", "b": "2"},
        |    "timestamp": 1651170761000,
        |    "value": 1.0
        |  }
        |]
        |""".stripMargin
    val inputBefore = s"""{"tags": {"common": "v", "b": "3"}, $metrics}"""
    val inputAfter = s"""{$metrics, "tags": {"common": "v", "b": "3"}}"""

    val decodedBefore = PublishPayloads.decodeBatchDatapoints(inputBefore)
    val decodedAfter = PublishPayloads.decodeBatchDatapoints(inputAfter)

    assertEquals(decodedBefore, decodedAfter)
  }

  test("encode and decode batch") {
    val input = datapoints(10)
    val encoded = PublishPayloads.encodeBatchDatapoints(Map.empty, input)
    val decoded = PublishPayloads.decodeBatchDatapoints(encoded)
    assert(decoded.head.value.isNaN)
    assertEquals(decoded.head.tags, input.head.tags)
    assertEquals(decoded.tail, input.tail)
  }

  test("decode compact batch with interning returns canonical tag maps") {
    val input = datapointTuples(10)
    val encoded = PublishPayloads.encodeCompactBatch(input)

    def decodeInterned(): List[DatapointTuple] = {
      val parser = com.netflix.atlas.json3.Json.newJsonParser(encoded)
      val consumer = PublishConsumer.datapointList
      try PublishPayloads.decodeCompactBatch(parser, consumer, intern = true)
      finally parser.close()
      consumer.toList
    }

    // Correctness: interned decode yields the same content as the input.
    val first = decodeInterned()
    assert(first.head.value.isNaN)
    assertEquals(first.head.tags, input.head.tags)
    assertEquals(first.tail, input.tail)

    // Decoding again must hit the interner via the scratch probe and return the same canonical
    // tag map instances rather than freshly allocated copies.
    val second = decodeInterned()
    first.zip(second).foreach {
      case (a, b) =>
        assert(
          a.tags.asInstanceOf[AnyRef] eq b.tags.asInstanceOf[AnyRef],
          s"tags not canonical across decodes: ${a.tags}"
        )
    }
  }

  test("encode and decode empty compact batch tuples") {
    val input = datapointTuples(0)
    val encoded = PublishPayloads.encodeCompactBatch(input)
    val decoded = PublishPayloads.decodeCompactBatch(encoded)
    assertEquals(decoded, input)
  }

  test("encode and decode compact batch tuples") {
    val input = datapointTuples(10)
    val encoded = PublishPayloads.encodeCompactBatch(input)
    val decoded = PublishPayloads.decodeCompactBatch(encoded)
    assert(decoded.head.value.isNaN)
    assertEquals(decoded.head.tags, input.head.tags)
    assertEquals(decoded.tail, input.tail)
  }

  test("compact batch rejects negative string table size") {
    val e = intercept[IllegalArgumentException] {
      PublishPayloads.decodeCompactBatch("[-1,0]")
    }
    assert(e.getMessage.contains("invalid or exceeds limit"), e.getMessage)
  }

  test("compact batch rejects a string table size beyond the range of an int") {
    val e = intercept[IllegalArgumentException] {
      PublishPayloads.decodeCompactBatch("[9999999999,0]")
    }
    assert(e.getMessage.contains("string table size is invalid"), e.getMessage)
  }

  test("compact batch rejects negative datapoint count") {
    val e = intercept[IllegalArgumentException] {
      PublishPayloads.decodeCompactBatch(s"""[1,"a",-1,"$compactId",1,0,0,1234,1.0]""")
    }
    assert(e.getMessage.contains("number of datapoints is invalid"), e.getMessage)
  }

  test("compact batch rejects negative tag count") {
    val payload = s"""[1,"a",1,"$compactId",-1,0,1.0]"""
    val e = intercept[IllegalArgumentException] {
      PublishPayloads.decodeCompactBatch(payload)
    }
    assert(e.getMessage.contains("invalid or exceeds limit"), e.getMessage)
  }

  test("compact batch rejects string table index past the table size") {
    val payload = s"""[1,"a",1,"$compactId",1,0,1,1234,1.0]"""
    val e = intercept[IllegalArgumentException] {
      PublishPayloads.decodeCompactBatch(payload)
    }
    assert(e.getMessage.contains("string table index is out of bounds"), e.getMessage)
  }

  test("compact batch cannot read stale entries from a reused string table") {
    // The string table array is cached per thread and only grown, never cleared. A payload
    // declaring a smaller table must not be able to reach entries left by an earlier payload
    // decoded on the same thread.
    val first = s"""[3,"k","secret","z",1,"$compactId",1,0,1,1234,1.0]"""
    val decoded = PublishPayloads.decodeCompactBatch(first)
    assertEquals(decoded.head.tags, Map("k" -> "secret"))

    val second = s"""[1,"a",1,"$compactId",1,0,1,1234,1.0]"""
    val e = intercept[IllegalArgumentException] {
      PublishPayloads.decodeCompactBatch(second)
    }
    assert(e.getMessage.contains("string table index is out of bounds"), e.getMessage)
  }

  test("encode and decode empty tuples list") {
    val input = datapointTuples(0)
    val encoded = PublishPayloads.encodeList(input)
    val decoded = PublishPayloads.decodeList(encoded)
    assertEquals(decoded, input)
  }

  test("encode and decode tuples list") {
    val input = datapointTuples(10)
    val encoded = PublishPayloads.encodeList(input)
    val decoded = PublishPayloads.decodeList(encoded)
    assert(decoded.head.value.isNaN)
    assertEquals(decoded.head.tags, input.head.tags)
    assertEquals(decoded.tail, input.tail)
  }

  test("datapoints: encode and decode batch tuples") {
    val input = datapointTuples(10)
    val encoded = PublishPayloads.encodeBatch(Map.empty, input)
    val decoded = PublishPayloads.decodeBatchDatapoints(encoded)
    assert(decoded.head.value.isNaN)
    assertEquals(decoded.head.tags, input.head.tags)
    assertEquals(decoded.tail, input.tail.map(_.toDatapoint))
  }
}
