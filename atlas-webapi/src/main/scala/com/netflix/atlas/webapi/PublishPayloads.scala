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

import scala.util.Using
import com.netflix.atlas.core.model.Datapoint
import com.netflix.atlas.core.model.DatapointTuple
import com.netflix.atlas.core.model.ItemId
import com.netflix.atlas.core.model.TaggedItem
import com.netflix.atlas.core.util.Interner
import com.netflix.atlas.core.util.InternMap
import com.netflix.atlas.core.util.RefIntHashMap
import com.netflix.atlas.core.util.SortedTagMap
import com.netflix.atlas.core.util.Streams
import com.netflix.atlas.json3.Json
import tools.jackson.core.JsonGenerator
import tools.jackson.core.JsonParser
import tools.jackson.core.JsonToken

object PublishPayloads {

  import com.netflix.atlas.json3.JsonParserHelper.*

  type TagMap = Map[String, String]

  // Maximum size of arrays allocated based on input data. This is used as a sanity
  // check in case a bad payload comes in with a really large size for an array that
  // could exhaust memory.
  private final val maxArraySize = 100_000

  // Maximum number of tags for a single datapoint in the compact format. The flat key/value
  // array allocated per datapoint holds twice the tag count, so this is half of `maxArraySize`
  // to keep that allocation within the overall array limit.
  private final val maxTagsPerDatapoint = maxArraySize / 2

  // Maximum number of tags allowed. This will be used to help pre-size buffers when
  // processing tag data.
  private final val maxPermittedTags = ApiSettings.maxPermittedTags

  // Used to store string tables used when decoding a batch. Allows the string table
  // arrays to be reused to reduce allocations.
  private final val stringArrays = new ThreadLocal[Array[String]]

  // Reusable per-thread probe for building each datapoint's tag map in the compact batch decode.
  // The grow-only `buffer` holds the flat key/value strings; the probe doubles as the equality
  // predicate for the interner lookup so a hit allocates nothing (no scratch map, no reallocation
  // when the tag count varies between datapoints).
  private final class TagsProbe extends InternMap.InternProbe[Map[String, String]] {

    private[this] var buffer = new Array[String](32)
    private[this] var length = 0

    /**
      * Grow the buffer to hold at least `n` entries and mark `n` as the active prefix the probe
      * compares against, returning the buffer for the caller to fill. Setting the length here
      * keeps it from drifting out of sync with the buffer.
      */
    def prepare(n: Int): Array[String] = {
      if (buffer.length < n) buffer = new Array[String](n)
      length = n
      buffer
    }

    def matches(m: Map[String, String]): Boolean = m match {
      case s: SortedTagMap => s.dataEquals(buffer, length)
      case _               => false
    }

    // Called only on an interner miss, so a hit allocates nothing. Copies the active prefix of
    // the reusable buffer into a permanent, exact-size array for the interned map.
    def create(): Map[String, String] = {
      SortedTagMap.createUnsafe(java.util.Arrays.copyOf(buffer, length), length)
    }
  }

  private final val tagProbes = new ThreadLocal[TagsProbe]

  private def tagsProbe(): TagsProbe = {
    var probe = tagProbes.get()
    if (probe == null) {
      probe = new TagsProbe
      tagProbes.set(probe)
    }
    probe
  }

  private def decodeTags(parser: JsonParser, commonTags: TagMap, intern: Boolean): TagMap = {
    val strInterner = Interner.forStrings
    val b = SortedTagMap.builder(maxPermittedTags)
    if (commonTags != null) b.addAll(commonTags)
    foreachField(parser) {
      case key =>
        val value = parser.nextStringValue()
        if (value != null) {
          if (intern)
            b.add(strInterner.intern(key), strInterner.intern(value))
          else
            b.add(key, value)
        }
    }
    if (intern) TaggedItem.internTagsShallow(b.compact()) else b.result()
  }

  private def getValue(parser: JsonParser): Double = {
    import tools.jackson.core.JsonToken.*
    parser.nextToken() match {
      case START_ARRAY        => nextDouble(parser)
      case VALUE_NUMBER_FLOAT => parser.getValueAsDouble()
      case VALUE_STRING       => java.lang.Double.valueOf(parser.getString())
      case t                  => fail(parser, s"expected VALUE_NUMBER_FLOAT but received $t")
    }
  }

  private def decode(parser: JsonParser, commonTags: TagMap, intern: Boolean): DatapointTuple = {
    var tags: TagMap = null
    var timestamp: Long = -1L
    var value: Double = Double.NaN
    foreachField(parser) {
      case "tags"      => tags = decodeTags(parser, commonTags, intern)
      case "timestamp" => timestamp = nextLong(parser)
      case "value"     => value = nextDouble(parser)
      case "start"     => timestamp = nextLong(parser) // Legacy support
      case "values"    => value = getValue(parser)
      case _           => // Ignore unknown fields
        parser.nextToken()
        parser.skipChildren()
    }
    // A datapoint without tags has the common tags, if there are any yet. Without any tags it is
    // left to the validation to reject it, instead of failing on a null.
    val dpTags = tagsOrDefault(tags, commonTags)
    val id = if (intern) TaggedItem.createId(dpTags) else TaggedItem.computeId(dpTags)
    DatapointTuple(id, dpTags, timestamp, value)
  }

  /**
    * Check that the item that is being read is an object. Otherwise the fields of the next
    * item would be read as if they belonged to this one, and the item would be dropped.
    */
  private def requireObject(parser: JsonParser): JsonParser = {
    val t = parser.currentToken()
    if (t != JsonToken.START_OBJECT) fail(parser, s"expected START_OBJECT but received $t")
    parser
  }

  private def tagsOrDefault(tags: TagMap, commonTags: TagMap): TagMap = {
    if (tags != null) tags else if (commonTags != null) commonTags else Map.empty
  }

  /**
    * Parse a single datapoint.
    *
    * @param parser
    *     Parser for JSON input.
    * @param intern
    *     If true, then strings and the final tag map will be interned as the data is being
    *     parsed.
    */
  private def decodeDatapoint(parser: JsonParser, intern: Boolean = false): DatapointTuple = {
    decode(parser, null, intern)
  }

  /**
    * Parse a single datapoint.
    */
  private[webapi] def decodeDatapoint(json: String): DatapointTuple = {
    val parser = Json.newJsonParser(json)
    try decodeDatapoint(parser)
    finally parser.close()
  }

  /**
    * Parse batch of datapoints encoded as an object. Common tags to all datapoints can be
    * placed at the top level to avoid repetition.
    *
    * @param parser
    *     Parser for JSON input.
    * @param intern
    *     If true, then strings and the final tag map will be interned as the data is being
    *     parsed.
    */
  def decodeBatch(parser: JsonParser, intern: Boolean = false): List[DatapointTuple] = {
    var tags: Map[String, String] = null
    var metrics: List[DatapointTuple] = null
    var tagsLoadedFirst = false
    foreachField(parser) {
      case "tags"    => tags = decodeTags(parser, null, intern)
      case "metrics" =>
        tagsLoadedFirst = tags != null
        val builder = List.newBuilder[DatapointTuple]
        foreachItem(parser) { builder += decode(requireObject(parser), tags, intern) }
        metrics = builder.result()
    }

    // If the tags were loaded first they got merged with the datapoints while parsing. Otherwise
    // they need to be merged here.
    if (metrics == null) {
      Nil
    } else if (tagsLoadedFirst || tags == null) {
      metrics
    } else {
      metrics.map { d =>
        val metricTags = tags ++ d.tags
        val id = if (intern) TaggedItem.createId(metricTags) else TaggedItem.computeId(metricTags)
        d.copy(id = id, tags = metricTags)
      }
    }
  }

  /**
    * Parse batch of datapoints encoded as an object. Common tags to all datapoints can be
    * placed at the top level to avoid repetition.
    */
  def decodeBatch(json: String): List[DatapointTuple] = {
    val parser = Json.newJsonParser(json)
    try decodeBatch(parser)
    finally parser.close()
  }

  private def decodeDatapoint(parser: JsonParser, commonTags: TagMap): Datapoint = {
    var tags: TagMap = null
    var timestamp: Long = -1L
    var value: Double = Double.NaN
    foreachField(parser) {
      case "tags"      => tags = decodeTags(parser, commonTags, intern = false)
      case "timestamp" => timestamp = nextLong(parser)
      case "value"     => value = nextDouble(parser)
      case "start"     => timestamp = nextLong(parser) // Legacy support
      case "values"    => value = getValue(parser)
      case _           => // Ignore unknown fields
        parser.nextToken()
        parser.skipChildren()
    }
    Datapoint(tagsOrDefault(tags, commonTags), timestamp, value)
  }

  /**
    * Parse batch of datapoints encoded as an object. Common tags to all datapoints can be
    * placed at the top level to avoid repetition. This variant will emit `Datapoint` instances
    * to avoid computation of the ids.
    *
    * @param parser
    *     Parser for JSON input.
    */
  def decodeBatchDatapoints(parser: JsonParser): List[Datapoint] = {
    var tags: Map[String, String] = null
    var metrics: List[Datapoint] = null
    var tagsLoadedFirst = false
    foreachField(parser) {
      case "tags"    => tags = decodeTags(parser, null, intern = false)
      case "metrics" =>
        tagsLoadedFirst = tags != null
        val builder = List.newBuilder[Datapoint]
        foreachItem(parser) { builder += decodeDatapoint(requireObject(parser), tags) }
        metrics = builder.result()
    }

    // If the tags were loaded first they got merged with the datapoints while parsing. Otherwise
    // they need to be merged here.
    if (metrics == null) {
      Nil
    } else if (tagsLoadedFirst || tags == null) {
      metrics
    } else {
      metrics.map(d => d.copy(tags = tags ++ d.tags))
    }
  }

  /**
    * Parse batch of datapoints encoded as an object. Common tags to all datapoints can be
    * placed at the top level to avoid repetition.
    */
  def decodeBatchDatapoints(json: String): List[Datapoint] = {
    val parser = Json.newJsonParser(json)
    try decodeBatchDatapoints(parser)
    finally parser.close()
  }

  /**
    * Read a count from the input and check that it is within the permitted range. The value is
    * read as a long so that a value outside the range of an int is reported as an invalid count
    * rather than surfacing as a coercion failure from the parser. The `name` is included in the
    * message so a rejected payload indicates which count was bad.
    */
  private def nextSize(parser: JsonParser, name: String, max: Int = maxArraySize): Int = {
    val size = nextLong(parser)
    if (size < 0 || size > max) {
      throw new IllegalArgumentException(
        s"$name is invalid or exceeds limit ($size, max: $max)"
      )
    }
    size.toInt
  }

  /**
    * Read an index into the string table and return the corresponding entry. The bound is the
    * number of entries actually populated for this payload, not the length of the array: the
    * array is reused across requests on the same thread and may be longer, with stale entries
    * from a previous payload past `tableSize`.
    */
  private def nextTableString(parser: JsonParser, table: Array[String], tableSize: Int): String = {
    val i = nextInt(parser)
    if (i < 0 || i >= tableSize) {
      throw new IllegalArgumentException(
        s"string table index is out of bounds ($i, size: $tableSize)"
      )
    }
    table(i)
  }

  private def getOrCreateStringArray(size: Int): Array[String] = {
    var array = stringArrays.get()
    if (array == null || array.length < size) {
      array = new Array[String](size)
      stringArrays.set(array)
    }
    array
  }

  /**
    * Batch format that is less repetitive for string data and more efficient to process
    * than the normal batch format encoded as an object. Data is encoded as a flattened
    * array with the following structure:
    *
    * ```
    * [
    *   size of string table,
    *   ... strings in table...,
    *
    *   number of datapoints,
    *   foreach datapoint:
    *     id computed based on tags,
    *     number of tags,
    *     foreach tag:
    *       int for key position in string table,
    *       int for value position in string table,
    *     timestamp,
    *     value,
    * ]
    * ```
    *
    * @param parser
    *     Parser for JSON input.
    * @param consumer
    *     Consumer that will be called with each datapoint that is extracted from the input.
    * @param intern
    *     If true, then strings and the final tag map will be interned as the data is being
    *     parsed.
    */
  def decodeCompactBatch(
    parser: JsonParser,
    consumer: PublishConsumer,
    intern: Boolean = false
  ): Unit = {
    val strInterner = Interner.forStrings

    requireNextToken(parser, JsonToken.START_ARRAY)
    val size = nextSize(parser, "string table size")
    val table = getOrCreateStringArray(size)
    var i = 0
    while (i < size) {
      val s = nextString(parser)
      table(i) = if (intern) strInterner.intern(s) else s
      i += 1
    }

    val numDatapointTuples = nextSize(parser, "number of datapoints", Int.MaxValue)
    // `intern` is fixed for the whole batch, so branch once and run a specialized loop rather
    // than re-checking it per datapoint.
    if (intern) decodeCompactTuplesInterned(parser, table, size, numDatapointTuples, consumer)
    else decodeCompactTuplesRaw(parser, table, size, numDatapointTuples, consumer)
  }

  private def decodeCompactTuplesRaw(
    parser: JsonParser,
    table: Array[String],
    tableSize: Int,
    numTuples: Int,
    consumer: PublishConsumer
  ): Unit = {
    var i = 0
    while (i < numTuples) {
      val id = ItemId(nextString(parser))
      val numTags = nextSize(parser, "tag count", maxTagsPerDatapoint)
      val len = 2 * numTags
      val tagsArray = new Array[String](len)
      var j = 0
      while (j < numTags) {
        tagsArray(2 * j) = nextTableString(parser, table, tableSize)
        tagsArray(2 * j + 1) = nextTableString(parser, table, tableSize)
        j += 1
      }
      val tags = SortedTagMap.createUnsafe(tagsArray, len)
      val timestamp = nextLong(parser)
      val value = getValue(parser)
      consumer.consume(id, tags, timestamp, value)
      i += 1
    }
  }

  private def decodeCompactTuplesInterned(
    parser: JsonParser,
    table: Array[String],
    tableSize: Int,
    numTuples: Int,
    consumer: PublishConsumer
  ): Unit = {
    // One timestamp and one reusable probe for the whole batch. For steady-state publishes the
    // same series report repeatedly, so the probe usually hits the interner and the per-datapoint
    // `String[]` + map allocation is avoided entirely; on a miss a permanent exact-size copy is
    // interned.
    val wallTime = TaggedItem.currentWallTime
    val probe = tagsProbe()
    var i = 0
    while (i < numTuples) {
      val id = TaggedItem.internId(ItemId(nextString(parser)), wallTime)
      val numTags = nextSize(parser, "tag count", maxTagsPerDatapoint)
      val len = 2 * numTags
      val buffer = probe.prepare(len)
      var j = 0
      while (j < numTags) {
        buffer(2 * j) = nextTableString(parser, table, tableSize)
        buffer(2 * j + 1) = nextTableString(parser, table, tableSize)
        j += 1
      }
      val hashCode = SortedTagMap.computeHashCode(buffer, len)
      // Single chain walk: returns the existing map on a hit (no allocation) or interns a copy
      // built by `probe.create()` on a miss. Avoids the separate probe + intern double scan.
      val tags = TaggedItem.getOrInternTagsShallow(hashCode, probe, wallTime)
      val timestamp = nextLong(parser)
      val value = getValue(parser)
      consumer.consume(id, tags, timestamp, value)
      i += 1
    }
  }

  /**
    * Batch format that is less repetitive for string data and more efficient to process
    * than the normal batch format encoded as an object.
    */
  def decodeCompactBatch(json: String): List[DatapointTuple] = {
    val parser = Json.newJsonParser(json)
    val consumer = PublishConsumer.datapointList
    try decodeCompactBatch(parser, consumer)
    finally parser.close()
    consumer.toList
  }

  /**
    * Parse batch of datapoints encoded as a list.
    *
    * @param parser
    *     Parser for JSON input.
    * @param intern
    *     If true, then strings and the final tag map will be interned as the data is being
    *     parsed.
    */
  def decodeList(parser: JsonParser, intern: Boolean = false): List[DatapointTuple] = {
    val builder = List.newBuilder[DatapointTuple]
    foreachItem(parser) {
      builder += decode(requireObject(parser), null, intern)
    }
    builder.result()
  }

  /**
    * Parse batch of datapoints encoded as a list.
    */
  def decodeList(json: String): List[DatapointTuple] = {
    val parser = Json.newJsonParser(json)
    try decodeList(parser)
    finally parser.close()
  }

  private def encodeTags(gen: JsonGenerator, tags: Map[String, String]): Unit = {
    gen.writeObjectPropertyStart("tags")
    tags.foreachEntry(gen.writeStringProperty)
    gen.writeEndObject()
  }

  private def encodeDatapoint(gen: JsonGenerator, d: DatapointTuple): Unit = {
    gen.writeStartObject()
    encodeTags(gen, d.tags)
    gen.writeNumberProperty("timestamp", d.timestamp)
    gen.writeNumberProperty("value", d.value)
    gen.writeEndObject()
  }

  private[webapi] def encodeDatapoint(d: DatapointTuple): String = {
    Streams.string { w =>
      Using.resource(Json.newJsonGenerator(w)) { gen =>
        encodeDatapoint(gen, d)
      }
    }
  }

  private def encodeBatchDatapoint(gen: JsonGenerator, d: Datapoint): Unit = {
    gen.writeStartObject()
    encodeTags(gen, d.tags)
    gen.writeNumberProperty("timestamp", d.timestamp)
    gen.writeNumberProperty("value", d.value)
    gen.writeEndObject()
  }

  /**
    * Encode batch of datapoints.
    */
  def encodeBatch(gen: JsonGenerator, tags: TagMap, values: List[DatapointTuple]): Unit = {
    gen.writeStartObject()
    encodeTags(gen, tags)
    gen.writeArrayPropertyStart("metrics")
    values.foreach(v => encodeDatapoint(gen, v))
    gen.writeEndArray()
    gen.writeEndObject()
  }

  /**
    * Encode batch of datapoints.
    */
  def encodeBatch(tags: TagMap, values: List[DatapointTuple]): String = {
    Streams.string { w =>
      Using.resource(Json.newJsonGenerator(w)) { gen =>
        encodeBatch(gen, tags, values)
      }
    }
  }

  def encodeBatchDatapoints(gen: JsonGenerator, tags: TagMap, values: List[Datapoint]): Unit = {
    gen.writeStartObject()
    encodeTags(gen, tags)
    gen.writeArrayPropertyStart("metrics")
    values.foreach(v => encodeBatchDatapoint(gen, v))
    gen.writeEndArray()
    gen.writeEndObject()
  }

  def encodeBatchDatapoints(tags: TagMap, values: List[Datapoint]): String = {
    Streams.string { w =>
      Using.resource(Json.newJsonGenerator(w)) { gen =>
        encodeBatchDatapoints(gen, tags, values)
      }
    }
  }

  private def encodeStringTable(
    gen: JsonGenerator,
    values: List[DatapointTuple]
  ): RefIntHashMap[String] = {
    val stringPositions = new RefIntHashMap[String](100)
    values.foreach { value =>
      value.tags.foreachEntry { (k, v) =>
        stringPositions.putIfAbsent(k, stringPositions.size)
        stringPositions.putIfAbsent(v, stringPositions.size)
      }
    }

    val tmp = new Array[String](stringPositions.size)
    stringPositions.foreach { (s, i) =>
      tmp(i) = s
    }
    gen.writeNumber(tmp.length)
    var i = 0
    while (i < tmp.length) {
      gen.writeString(tmp(i))
      i += 1
    }

    stringPositions
  }

  /**
    * Encode batch of datapoints as using compact format. See decodeCompactBatch method for
    * details.
    */
  def encodeCompactBatch(gen: JsonGenerator, values: List[DatapointTuple]): Unit = {
    gen.writeStartArray()

    val table = encodeStringTable(gen, values)

    gen.writeNumber(values.size)
    values.foreach { value =>
      // id
      gen.writeString(value.id.toString)

      // tags
      gen.writeNumber(value.tags.size)
      SortedTagMap(value.tags).foreachEntry { (k, v) =>
        gen.writeNumber(table.get(k, -1))
        gen.writeNumber(table.get(v, -1))
      }

      // timestamp
      gen.writeNumber(value.timestamp)

      // value
      gen.writeNumber(value.value)
    }

    gen.writeEndArray()
  }

  /**
    * Encode batch of datapoints as using compact format. See decodeCompactBatch method for
    * details.
    */
  def encodeCompactBatch(values: List[DatapointTuple]): String = {
    Streams.string { w =>
      Using.resource(Json.newJsonGenerator(w)) { gen =>
        encodeCompactBatch(gen, values)
      }
    }
  }

  /**
    * Encode batch of datapoints as a list.
    */
  def encodeList(gen: JsonGenerator, values: List[DatapointTuple]): Unit = {
    gen.writeStartArray()
    values.foreach(v => encodeDatapoint(gen, v))
    gen.writeEndArray()
  }

  /**
    * Encode batch of datapoints as a list.
    */
  def encodeList(values: List[DatapointTuple]): String = {
    Streams.string { w =>
      Using.resource(Json.newJsonGenerator(w)) { gen =>
        encodeList(gen, values)
      }
    }
  }
}
