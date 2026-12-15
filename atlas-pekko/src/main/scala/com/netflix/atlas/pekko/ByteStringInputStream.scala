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

import java.io.InputStream
import java.util.Objects
import org.apache.pekko.util.ByteString

import com.github.luben.zstd.ZstdInputStream
import java.util.zip.GZIPInputStream

/**
  * Wraps a `ByteString` to allow it to be read from code expecting an `InputStream`. This
  * can be used to avoid allocating a temporary array and using `ByteArrayInputStream`.
  */
class ByteStringInputStream(data: ByteString) extends InputStream {

  private val buffers = data.asByteBuffers.iterator
  private var current = buffers.next()

  private def nextBuffer(): Unit = {
    while (!current.hasRemaining && buffers.hasNext) {
      current = buffers.next()
    }
  }

  override def read(): Int = {
    nextBuffer()
    if (current.hasRemaining) current.get() & 255 else -1
  }

  override def read(bytes: Array[Byte], offset: Int, length: Int): Int = {
    Objects.checkFromIndexSize(offset, length, bytes.length)
    if (length == 0) return 0
    nextBuffer()
    if (!current.hasRemaining) -1
    else {
      val amount = math.min(current.remaining(), length)
      current.get(bytes, offset, amount)
      amount
    }
  }

  override def available(): Int = {
    nextBuffer()
    current.remaining()
  }
}

object ByteStringInputStream {

  // Magic header to recognize GZIP compressed data
  // http://www.zlib.org/rfc-gzip.html#file-format
  private val gzipMagicHeader = ByteString(Array(0x1F.toByte, 0x8B.toByte))

  // Magic number to recognize Zstandard compressed data (0xFD2FB528 in little endian)
  // https://datatracker.ietf.org/doc/html/rfc8878#section-3.1.1
  private val zstdMagicHeader =
    ByteString(Array(0x28.toByte, 0xB5.toByte, 0x2F.toByte, 0xFD.toByte))

  /**
    * Create an InputStream for reading the content of the ByteString. If the data is
    * gzip or Zstandard compressed, then it will be wrapped in a GZIPInputStream or
    * ZstdInputStream to handle the decompression of the data. This can be handled at the
    * server layer, but it may be preferable to decompress while parsing into the final
    * object model to reduce the need to allocate an intermediate ByteString of the
    * uncompressed data.
    */
  def create(data: ByteString): InputStream = {
    if (data.startsWith(gzipMagicHeader))
      new GZIPInputStream(new ByteStringInputStream(data))
    else if (data.startsWith(zstdMagicHeader))
      new ZstdInputStream(new ByteStringInputStream(data)).setLongMax(ZstdDecoder.MaxWindowLog)
    else
      new ByteStringInputStream(data)
  }
}
