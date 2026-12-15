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

import munit.FunSuite
import org.apache.pekko.http.scaladsl.model.headers.HttpEncodings
import org.apache.pekko.http.scaladsl.model.headers.`Content-Encoding`
import org.apache.pekko.util.ByteString

import java.io.ByteArrayOutputStream
import java.util.Random
import scala.util.Using

class ContentCodingSuite extends FunSuite {

  private val data = {
    val bytes = new Array[Byte](50000)
    new Random(42).nextBytes(bytes)
    // Add data that compresses to be sure it is not a copy
    ByteString(bytes) ++ ByteString(Array.fill[Byte](50000)('a'))
  }

  private def read(bytes: ByteString): ByteString = {
    Using.resource(ByteStringInputStream.create(bytes)) { in =>
      ByteString(in.readAllBytes())
    }
  }

  ContentCoding.values.foreach { coding =>
    test(s"$coding: compress and read") {
      assertEquals(read(coding.compress(data)), data)
    }

    test(s"$coding: compress empty") {
      assertEquals(read(coding.compress(ByteString.empty)), ByteString.empty)
    }

    test(s"$coding: wrap, written in pieces") {
      val baos = new ByteArrayOutputStream()
      Using.resource(coding.wrap(baos)) { out =>
        data.grouped(1000).foreach(g => out.write(g.toArray))
      }
      assertEquals(read(ByteString(baos.toByteArray)), data)
    }

    test(s"$coding: wrap closes the stream that was wrapped") {
      var closed = false
      val baos = new ByteArrayOutputStream() {
        override def close(): Unit = {
          closed = true
          super.close()
        }
      }
      coding.wrap(baos).close()
      assert(closed)
    }
  }

  test("identity: data is the same") {
    assertEquals(ContentCoding.Identity.compress(data), data)
    assertEquals(ContentCoding.Identity.headers, Nil)
  }

  test("gzip and zstd: data is compressed") {
    assert(ContentCoding.Gzip.compress(data).length < data.length)
    assert(ContentCoding.Zstd.compress(data).length < data.length)
  }

  test("headers match the data") {
    assertEquals(ContentCoding.Gzip.headers, List(`Content-Encoding`(HttpEncodings.gzip)))
    assertEquals(ContentCoding.Zstd.headers, List(`Content-Encoding`(ZstdDecoder.encoding)))
    assertEquals(ContentCoding.Zstd.headers.map(_.value), List("zstd"))
    assertEquals(ContentCoding.Gzip.headers.map(_.value), List("gzip"))
  }

  test("data starts with the magic number that is read") {
    assertEquals(ContentCoding.Gzip.compress(data).take(2), ByteString(0x1F, 0x8B))
    assertEquals(ContentCoding.Zstd.compress(data).take(4), ByteString(0x28, 0xB5, 0x2F, 0xFD))
  }

  test("parse") {
    assertEquals(ContentCoding.parse("none"), ContentCoding.Identity)
    assertEquals(ContentCoding.parse("gzip"), ContentCoding.Gzip)
    assertEquals(ContentCoding.parse("zstd"), ContentCoding.Zstd)
    assertEquals(ContentCoding.parse(" GZip "), ContentCoding.Gzip)
    ContentCoding.values.foreach(c => assertEquals(ContentCoding.parse(c.name), c))
  }

  test("parse: unknown name") {
    val e = intercept[IllegalArgumentException](ContentCoding.parse("br"))
    assertEquals(e.getMessage, "invalid content coding 'br', expected: none, gzip, zstd")
    intercept[IllegalArgumentException](ContentCoding.parse(""))
  }
}
