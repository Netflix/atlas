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

import com.github.luben.zstd.ZstdOutputStream
import org.apache.pekko.http.scaladsl.model.HttpHeader
import org.apache.pekko.http.scaladsl.model.headers.HttpEncodings
import org.apache.pekko.http.scaladsl.model.headers.`Content-Encoding`
import org.apache.pekko.util.ByteString

import java.io.ByteArrayOutputStream
import java.io.OutputStream
import java.util.Locale
import java.util.zip.Deflater
import java.util.zip.GZIPOutputStream
import scala.util.Using

/**
  * How the body of a request is compressed. The header and the compression of the body have to
  * agree, a request that says it is gzip and has a body that is not will be rejected. This keeps
  * both in one place: use `headers` for the request and `wrap` for the stream that the body is
  * written to. The data is recognized when it is read, see [[ByteStringInputStream]], and the
  * servers based on [[RequestHandler]] understand all of these.
  */
sealed trait ContentCoding {

  /** Name that is used to select it in a configuration. */
  def name: String

  /**
    * Headers to add to the request so the receiver knows how the body is compressed. Empty if
    * the body is not compressed.
    */
  def headers: List[HttpHeader]

  /**
    * Wrap the stream to compress what is written to it. The stream that is returned has to be
    * closed to finish the data, closing it will close the stream that was wrapped.
    */
  def wrap(out: OutputStream): OutputStream

  /** Compress the data. */
  def compress(data: ByteString): ByteString = {
    val baos = new ByteArrayOutputStream()
    Using.resource(wrap(baos)) { out =>
      out.write(data.toArray)
    }
    ByteString.fromArrayUnsafe(baos.toByteArray)
  }

  override def toString: String = name
}

object ContentCoding {

  /** Body is not compressed, the name in a configuration is `none`. */
  case object Identity extends ContentCoding {

    override val name: String = "none"

    override val headers: List[HttpHeader] = Nil

    override def wrap(out: OutputStream): OutputStream = out
  }

  /** Body is compressed with gzip, using the fastest level. */
  case object Gzip extends ContentCoding {

    override val name: String = "gzip"

    override val headers: List[HttpHeader] = List(`Content-Encoding`(HttpEncodings.gzip))

    override def wrap(out: OutputStream): OutputStream = {
      new GZIPOutputStream(out) {
        `def`.setLevel(Deflater.BEST_SPEED)
      }
    }
  }

  /** Body is compressed with Zstandard, using the default level. */
  case object Zstd extends ContentCoding {

    override val name: String = "zstd"

    override val headers: List[HttpHeader] = List(`Content-Encoding`(ZstdDecoder.encoding))

    override def wrap(out: OutputStream): OutputStream = new ZstdOutputStream(out)
  }

  /** All of the supported values. */
  val values: List[ContentCoding] = List(Identity, Gzip, Zstd)

  /**
    * Find the value for a name, ignoring case. This is meant for settings, so an unknown name is
    * an error rather than a silent fallback to something else.
    */
  def parse(name: String): ContentCoding = {
    val lower = name.trim.toLowerCase(Locale.ROOT)
    values
      .find(_.name == lower)
      .getOrElse {
        val expected = values.map(_.name).mkString(", ")
        throw new IllegalArgumentException(s"invalid content coding '$name', expected: $expected")
      }
  }
}
