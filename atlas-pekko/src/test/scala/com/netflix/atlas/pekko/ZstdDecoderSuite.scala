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
package com.netflix.atlas.pekko

import com.github.luben.zstd.Zstd
import com.github.luben.zstd.ZstdOutputStream
import munit.FunSuite
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.ByteString

import java.io.ByteArrayOutputStream
import java.util.Random
import scala.concurrent.Await
import scala.concurrent.duration.*

class ZstdDecoderSuite extends FunSuite {

  private implicit val system: ActorSystem = ActorSystem("ZstdDecoderSuite")

  override def afterAll(): Unit = {
    Await.ready(system.terminate(), 30.seconds)
  }

  private def random(n: Int): ByteString = {
    val data = new Array[Byte](n)
    new Random(42).nextBytes(data)
    ByteString(data)
  }

  private def zstd(data: ByteString): ByteString = ByteString(Zstd.compress(data.toArray))

  private def decode(decoder: ZstdDecoder, chunks: Seq[ByteString]): Seq[ByteString] = {
    val future = Source(chunks.toList).via(decoder.decoderFlow).runWith(Sink.seq)
    Await.result(future, 30.seconds)
  }

  private def decode(chunks: Seq[ByteString]): Seq[ByteString] = decode(ZstdDecoder, chunks)

  test("encoding") {
    assertEquals(ZstdDecoder.encoding.value, "zstd")
  }

  test("decode") {
    val data = random(10000)
    assertEquals(decode(List(zstd(data))).reduce(_ ++ _), data)
  }

  test("decode empty") {
    assertEquals(decode(Nil), Nil)
    assertEquals(decode(List(ByteString.empty)), Nil)
  }

  test("decode empty frame") {
    assertEquals(decode(List(zstd(ByteString.empty))), Nil)
  }

  test("decode one byte at a time") {
    val data = random(3000)
    val chunks = zstd(data).grouped(1).toList
    assertEquals(decode(chunks).reduce(_ ++ _), data)
  }

  test("decode multiple frames, split in the middle of a frame") {
    val a = random(5000)
    val b = random(7000)
    val all = zstd(a) ++ zstd(b)
    val chunks = all.grouped(333).toList
    assertEquals(decode(chunks).reduce(_ ++ _), a ++ b)
  }

  test("no chunk is larger than the max") {
    val data = random(100000)
    val chunks = decode(new ZstdDecoder(1000), List(zstd(data)))
    assert(chunks.forall(_.length <= 1000), chunks.map(_.length).max)
    assertEquals(chunks.reduce(_ ++ _), data)
  }

  test("data that compresses well and is larger than the max") {
    val data = ByteString(Array.fill[Byte](1024 * 1024)('a'))
    val chunks = decode(new ZstdDecoder(4096), List(zstd(data)))
    assert(chunks.forall(_.length <= 4096))
    assertEquals(chunks.map(_.length.toLong).sum, data.length.toLong)
  }

  test("truncated frame fails") {
    val compressed = zstd(random(10000))
    intercept[IllegalStateException] {
      decode(List(compressed.take(compressed.length - 3)))
    }
  }

  test("truncated frame fails, with only the header") {
    val compressed = zstd(random(10000))
    intercept[IllegalStateException] {
      decode(List(compressed.take(4)))
    }
  }

  test("not zstd data fails") {
    intercept[Exception] {
      decode(List(ByteString("this is not compressed")))
    }
  }

  test("garbage after a frame fails") {
    val data = random(1000)
    intercept[Exception] {
      decode(List(zstd(data) ++ ByteString("garbage")))
    }
  }

  private def zstdWithWindow(windowLog: Int, data: ByteString): ByteString = {
    val baos = new ByteArrayOutputStream()
    val out = new ZstdOutputStream(baos)
    out.setWindowLog(windowLog)
    out.write(data.toArray)
    out.close()
    ByteString(baos.toByteArray)
  }

  test("window at the limit is accepted") {
    val data = random(1000)
    val compressed = zstdWithWindow(ZstdDecoder.MaxWindowLog, data)
    assertEquals(decode(List(compressed)).reduce(_ ++ _), data)
  }

  test("window over the limit fails") {
    val compressed = zstdWithWindow(ZstdDecoder.MaxWindowLog + 1, random(1000))
    val e = intercept[Exception](decode(List(compressed)))
    assert(e.getMessage.contains("too much memory"), e.getMessage)
  }

  test("max bytes per chunk must be positive") {
    intercept[IllegalArgumentException](new ZstdDecoder(0))
  }

  test("withMaxBytesPerChunk") {
    val decoder = ZstdDecoder.withMaxBytesPerChunk(100)
    assertEquals(decoder.maxBytesPerChunk, 100)
    assertEquals(decoder.encoding, ZstdDecoder.encoding)
  }
}
