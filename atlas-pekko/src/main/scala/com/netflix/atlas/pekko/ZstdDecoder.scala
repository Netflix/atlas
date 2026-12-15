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

import com.github.luben.zstd.ZstdDecompressCtx
import org.apache.pekko.NotUsed
import org.apache.pekko.http.scaladsl.coding.Decoder
import org.apache.pekko.http.scaladsl.model.headers.HttpEncoding
import org.apache.pekko.stream.Attributes
import org.apache.pekko.stream.FlowShape
import org.apache.pekko.stream.Inlet
import org.apache.pekko.stream.Outlet
import org.apache.pekko.stream.scaladsl.Flow
import org.apache.pekko.stream.stage.GraphStage
import org.apache.pekko.stream.stage.GraphStageLogic
import org.apache.pekko.stream.stage.InHandler
import org.apache.pekko.stream.stage.OutHandler
import org.apache.pekko.util.ByteString

import java.nio.ByteBuffer

/**
  * Decoder for requests with `Content-Encoding: zstd`. Pekko HTTP only has coders for gzip and
  * deflate. This can be used with the `decodeRequestWith` directive. The data is decoded as it
  * arrives and no chunk of the decoded data is larger than `maxBytesPerChunk`.
  */
class ZstdDecoder(override val maxBytesPerChunk: Int = Decoder.MaxBytesPerChunkDefault)
    extends Decoder {

  require(maxBytesPerChunk > 0, "maxBytesPerChunk must be positive")

  // Value for the `Content-Encoding` header: `zstd`
  override val encoding: HttpEncoding = HttpEncoding.custom("zstd")

  override def withMaxBytesPerChunk(newMaxBytesPerChunk: Int): Decoder = {
    new ZstdDecoder(newMaxBytesPerChunk)
  }

  override def decoderFlow: Flow[ByteString, ByteString, NotUsed] = {
    Flow[ByteString].via(new ZstdDecoder.DecompressStage(maxBytesPerChunk))
  }
}

object ZstdDecoder extends ZstdDecoder(Decoder.MaxBytesPerChunkDefault) {

  /**
    * Largest window, as a power of 2, that a frame can use. The window size is chosen by the
    * sender and the decoder has to allocate it, a frame can ask for up to 128 MiB. The limit is
    * 8 MiB, the size that the format recommends all decoders support. The default levels of
    * compressors use smaller windows.
    * https://datatracker.ietf.org/doc/html/rfc8878#section-3.1.1.1.2
    */
  val MaxWindowLog: Int = 23

  /**
    * Stream stage that decompresses Zstandard frames. A body can have multiple frames, the data
    * of each is concatenated. The stream fails if it ends in the middle of a frame or if the data
    * is not valid.
    */
  private class DecompressStage(maxBytesPerChunk: Int)
      extends GraphStage[FlowShape[ByteString, ByteString]] {

    private val in = Inlet[ByteString]("ZstdDecoder.in")
    private val out = Outlet[ByteString]("ZstdDecoder.out")

    override val shape: FlowShape[ByteString, ByteString] = FlowShape(in, out)

    override def createLogic(inheritedAttributes: Attributes): GraphStageLogic = {
      new GraphStageLogic(shape) with InHandler with OutHandler {

        private val ctx = new ZstdDecompressCtx().setLongMax(ZstdDecoder.MaxWindowLog)

        // Reused output buffer, the data is copied to an exact size array for each chunk so
        // small outputs do not retain a `maxBytesPerChunk` sized array
        private val dst = ByteBuffer.allocate(maxBytesPerChunk)

        // True if some of a frame has been read and the end of it has not
        private var midFrame = false

        override def onPush(): Unit = {
          val chunks = decompress(grab(in))
          if (chunks.isEmpty) pull(in) else emitMultiple(out, chunks)
        }

        override def onPull(): Unit = pull(in)

        override def onUpstreamFinish(): Unit = {
          if (midFrame)
            failStage(new IllegalStateException("zstd data is truncated, frame is not complete"))
          else
            completeStage()
        }

        override def postStop(): Unit = ctx.close()

        private def decompress(data: ByteString): List[ByteString] = {
          val src = ByteBuffer.wrap(data.toArray)
          val chunks = List.newBuilder[ByteString]
          var more = src.hasRemaining
          while (more) {
            dst.clear()
            val endOfFrame = ctx.decompressByteBufferStream(dst, src)
            midFrame = !endOfFrame
            val filled = !dst.hasRemaining
            dst.flip()
            if (dst.hasRemaining) {
              val bytes = new Array[Byte](dst.remaining())
              dst.get(bytes)
              chunks += ByteString.fromArrayUnsafe(bytes)
            }
            if (endOfFrame) ctx.reset()
            // Within a frame the output can be pending in the decompressor if the buffer was
            // filled. At the end of a frame all output has been written, the input only has
            // data left if there are more frames.
            more = src.hasRemaining || (!endOfFrame && filled)
          }
          chunks.result()
        }

        setHandlers(in, out, this)
      }
    }
  }
}
