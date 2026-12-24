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
package com.netflix.atlas.lwcapi

import com.netflix.atlas.json3.JsonSupport
import com.netflix.atlas.pekko.StreamOps
import com.netflix.spectator.api.DefaultRegistry
import com.netflix.spectator.api.ManualClock
import com.netflix.spectator.impl.StepLong
import munit.FunSuite
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.Keep
import org.apache.pekko.stream.scaladsl.Sink

import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.CountDownLatch
import scala.concurrent.Await
import scala.concurrent.duration.Duration

class QueueHandlerSuite extends FunSuite {

  test("messages that are dropped because the queue is full are counted as dropped") {
    implicit val system: ActorSystem = ActorSystem(getClass.getSimpleName)

    val clock = new ManualClock()
    val meta = StreamMetadata(
      "id",
      clock = clock,
      receivedMessages = new StepLong(0, clock, 60_000),
      droppedMessages = new StepLong(0, clock, 60_000)
    )

    // The sink does not take more than one element until the latch is released, so with a
    // queue of one most of the offers have to be dropped
    val latch = new CountDownLatch(1)
    val blockingQueue = new ArrayBlockingQueue[Seq[JsonSupport]](1)
    val (queue, done) = StreamOps
      .wrapBlockingQueue[Seq[JsonSupport]](
        new DefaultRegistry(),
        "test",
        blockingQueue,
        dropNew = true
      )
      .toMat(Sink.foreach[Seq[JsonSupport]](_ => latch.await()))(Keep.both)
      .run()
    val handler = new QueueHandler(meta, queue)

    try {
      (0 until 10).foreach(_ => handler.offer(Seq(StreamMetadata("a"))))

      clock.setWallTime(60_000)
      val received = meta.receivedMessages.poll()
      val dropped = meta.droppedMessages.poll()
      assertEquals(received + dropped, 10L)
      assert(dropped >= 7L, s"dropped = $dropped")
    } finally {
      // Always release the sink and shutdown, otherwise a failed assertion leaves a blocked
      // stream thread and a running actor system behind
      latch.countDown()
      queue.complete()
      Await.ready(done, Duration.Inf)
      Await.ready(system.terminate(), Duration.Inf)
    }
  }
}
