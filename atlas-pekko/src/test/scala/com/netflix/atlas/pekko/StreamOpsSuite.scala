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

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Keep
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.stream.testkit.scaladsl.TestSink
import org.apache.pekko.stream.testkit.scaladsl.TestSource
import com.netflix.spectator.api.DefaultRegistry
import com.netflix.spectator.api.ManualClock
import com.netflix.spectator.api.Registry
import com.netflix.spectator.api.Utils
import munit.FunSuite

import java.util.concurrent.ArrayBlockingQueue
import scala.concurrent.Await
import scala.concurrent.Future
import scala.concurrent.Promise
import scala.concurrent.duration.*
import scala.util.Success

class StreamOpsSuite extends FunSuite {

  import OpportunisticEC.*

  private implicit val system: ActorSystem = ActorSystem(getClass.getSimpleName)

  private def checkOfferedCounts(registry: Registry, expected: Map[String, Any]): Unit = {
    import scala.jdk.CollectionConverters.*
    registry
      .stream()
      .iterator()
      .asScala
      .flatMap(_.measure().iterator().asScala)
      .filter(m => m.id().name().equals("pekko.stream.offeredToQueue"))
      .foreach { m =>
        val result = Utils.getTagValue(m.id(), "result")
        expected.get(result) match {
          case Some(v: Double) =>
            assertEquals(m.value(), v, result)
          case Some((mn: Double, mx: Double)) =>
            assert(m.value() >= mn && m.value() <= mx, s"$result = ${m.value()}")
          case _ =>
            assertEquals(m.value(), 0.0, result)
        }
      }
  }

  test("blocking queue, enqueued") {
    val registry = new DefaultRegistry()
    val source = StreamOps.blockingQueue[Int](registry, "test", 10)
    val queue = source.toMat(Sink.ignore)(Keep.left).run()
    Seq(1, 2, 3, 4).foreach(queue.offer)
    queue.complete()
    checkOfferedCounts(registry, Map("enqueued" -> 4.0))
  }

  test("blocking queue, droppedQueueFull") {
    val registry = new DefaultRegistry()
    val source = StreamOps.blockingQueue[Future[Int]](registry, "test", 1)
    val streamStarted = new CountDownLatch(1)
    val queue = source
      .flatMapConcat(Source.future)
      .map { value =>
        streamStarted.countDown()
        value
      }
      .toMat(Sink.ignore)(Keep.left)
      .run()

    // wait for stream to start and first item to pass through
    queue.offer(Promise.successful(0).future)
    streamStarted.await()

    val promise = Promise[Int]()
    queue.offer(promise.future) // will pass through without going to the queue
    queue.offer(promise.future) // fills the 1 slot in the queue
    Seq(2, 3, 4, 5).foreach(i => queue.offer(Future(i)))
    promise.complete(Success(1))
    queue.complete()
    // Whether the second offer passes straight through on downstream demand or lands in the single
    // queue slot races with the stream's async demand signaling, so the split between enqueued and
    // dropped can drift by one (the total of 7 offers is fixed). Match the range form used by the
    // wrapBlockingQueue variant of this test.
    checkOfferedCounts(
      registry,
      Map("enqueued" -> (2.0 -> 3.0), "droppedQueueFull" -> (4.0 -> 5.0))
    )
  }

  test("blocking queue, droppedQueueClosed") {
    val registry = new DefaultRegistry()
    val source = StreamOps.blockingQueue[Int](registry, "test", 1)
    val queue = source
      .toMat(Sink.ignore)(Keep.left)
      .run()
    queue.offer(1)
    queue.complete()
    Seq(2, 3, 4, 5).foreach(i => queue.offer(i))
    checkOfferedCounts(registry, Map("enqueued" -> 1.0, "droppedQueueClosed" -> 4.0))
  }

  test("blocking queue, offer returns false when the new value is dropped") {
    val registry = new DefaultRegistry()
    val queue = new StreamOps.BlockingSourceQueue[Int](
      registry,
      "test",
      new ArrayBlockingQueue[Int](1),
      dropNew = true
    )
    assert(queue.offer(1))
    assert(!queue.offer(2))
    assert(!queue.offer(3))
    checkOfferedCounts(registry, Map("enqueued" -> 1.0, "droppedQueueFull" -> 2.0))
  }

  test("blocking queue, offer returns true when the oldest value is dropped") {
    val registry = new DefaultRegistry()
    val queue = new StreamOps.BlockingSourceQueue[Int](
      registry,
      "test",
      new ArrayBlockingQueue[Int](1),
      dropNew = false
    )
    assert(queue.offer(1))
    assert(queue.offer(2))
    assertEquals(queue.poll(), 2)
    checkOfferedCounts(registry, Map("enqueued" -> 2.0, "droppedQueueFull" -> 1.0))
  }

  test("blocking queue, offer returns false when closed") {
    val registry = new DefaultRegistry()
    val queue = new StreamOps.BlockingSourceQueue[Int](
      registry,
      "test",
      new ArrayBlockingQueue[Int](1),
      dropNew = true
    )
    queue.complete()
    assert(!queue.offer(1))
  }

  test("blocking queue, complete with no data") {
    val registry = new DefaultRegistry()
    val source = StreamOps.blockingQueue[Int](registry, "test", 1)
    val latch = new CountDownLatch(1)
    val (queue, fut) = source
      .toMat(Sink.foreach(_ => latch.countDown()))(Keep.both)
      .run()
    queue.offer(1)
    latch.await()
    queue.complete()
    Await.ready(fut, Duration.Inf)
  }

  test("blocking queue, not open after completed") {
    val registry = new DefaultRegistry()
    val source = StreamOps.blockingQueue[Int](registry, "test", 1)
    val queue = source
      .toMat(Sink.ignore)(Keep.left)
      .run()
    assert(queue.isOpen)

    queue.offer(1)
    assert(queue.isOpen)
    checkOfferedCounts(registry, Map("enqueued" -> 1.0, "droppedQueueClosed" -> 0.0))

    queue.complete()
    assert(!queue.isOpen)
    queue.offer(1)
    checkOfferedCounts(registry, Map("enqueued" -> 1.0, "droppedQueueClosed" -> 1.0))
  }

  test("wrap blocking queue, enqueued") {
    val registry = new DefaultRegistry()
    val blockingQueue = new ArrayBlockingQueue[Int](10)
    val source = StreamOps.wrapBlockingQueue[Int](registry, "test", blockingQueue)
    val queue = source.toMat(Sink.ignore)(Keep.left).run()
    Seq(1, 2, 3, 4).foreach(queue.offer)
    queue.complete()
    checkOfferedCounts(registry, Map("enqueued" -> 4.0))
  }

  test("wrap blocking queue, droppedQueueFull") {
    val registry = new DefaultRegistry()
    val blockingQueue = new ArrayBlockingQueue[Future[Int]](1)
    val source = StreamOps.wrapBlockingQueue[Future[Int]](registry, "test", blockingQueue)
    val streamStarted = new CountDownLatch(1)
    val queue = source
      .flatMapConcat(Source.future)
      .map { value =>
        streamStarted.countDown()
        value
      }
      .toMat(Sink.ignore)(Keep.left)
      .run()

    // wait for stream to start and first item to pass through
    queue.offer(Promise.successful(0).future)
    streamStarted.await()

    val promise = Promise[Int]()
    queue.offer(promise.future) // will pass through
    Seq(2, 3, 4, 5).foreach(i => queue.offer(Future(i)))
    promise.complete(Success(1))
    queue.complete()
    checkOfferedCounts(
      registry,
      Map("enqueued" -> (2.0 -> 3.0), "droppedQueueFull" -> (3.0 -> 4.0))
    )
  }

  test("wrap blocking queue, droppedQueueFull, dropOld") {
    val registry = new DefaultRegistry()
    val blockingQueue = new ArrayBlockingQueue[Future[Int]](1)
    val source = StreamOps.wrapBlockingQueue[Future[Int]](registry, "test", blockingQueue, false)
    val streamStarted = new CountDownLatch(1)
    val queue = source
      .flatMapConcat(Source.future)
      .map { value =>
        streamStarted.countDown()
        value
      }
      .toMat(Sink.ignore)(Keep.left)
      .run()

    // wait for stream to start and first item to pass through
    queue.offer(Promise.successful(0).future)
    streamStarted.await()

    val promise = Promise[Int]()
    queue.offer(promise.future) // will pass through
    Seq(2, 3, 4, 5).foreach(i => queue.offer(Future(i)))
    promise.complete(Success(1))
    queue.complete()
    // when using drop old, all items will get enqueued
    checkOfferedCounts(registry, Map("enqueued" -> 6.0, "droppedQueueFull" -> (3.0 -> 4.0)))
  }

  test("wrap blocking queue, droppedQueueClosed") {
    val registry = new DefaultRegistry()
    val blockingQueue = new ArrayBlockingQueue[Int](1)
    val source = StreamOps.wrapBlockingQueue[Int](registry, "test", blockingQueue)
    val queue = source
      .toMat(Sink.ignore)(Keep.left)
      .run()
    queue.offer(1)
    queue.complete()
    Seq(2, 3, 4, 5).foreach(i => queue.offer(i))
    checkOfferedCounts(registry, Map("enqueued" -> 1.0, "droppedQueueClosed" -> 4.0))
  }

  test("wrap blocking queue, complete with no data") {
    val registry = new DefaultRegistry()
    val blockingQueue = new ArrayBlockingQueue[Int](1)
    val source = StreamOps.wrapBlockingQueue[Int](registry, "test", blockingQueue)
    val latch = new CountDownLatch(1)
    val (queue, fut) = source
      .toMat(Sink.foreach(_ => latch.countDown()))(Keep.both)
      .run()
    queue.offer(1)
    latch.await()
    queue.complete()
    Await.ready(fut, Duration.Inf)
  }

  test("wrap blocking queue, not open after completed") {
    val registry = new DefaultRegistry()
    val blockingQueue = new ArrayBlockingQueue[Int](1)
    val source = StreamOps.wrapBlockingQueue[Int](registry, "test", blockingQueue)
    val queue = source
      .toMat(Sink.ignore)(Keep.left)
      .run()
    assert(queue.isOpen)

    queue.offer(1)
    assert(queue.isOpen)
    checkOfferedCounts(registry, Map("enqueued" -> 1.0, "droppedQueueClosed" -> 0.0))

    queue.complete()
    assert(!queue.isOpen)
    queue.offer(1)
    checkOfferedCounts(registry, Map("enqueued" -> 1.0, "droppedQueueClosed" -> 1.0))
  }

  private def checkCounts(registry: Registry, name: String, expected: Map[String, Any]): Unit = {
    import scala.jdk.CollectionConverters.*
    registry
      .stream()
      .iterator()
      .asScala
      .flatMap(_.measure().iterator().asScala)
      .filter(m => m.id().name().equals(s"pekko.stream.$name"))
      .foreach { m =>
        val value = Utils.getTagValue(m.id(), "statistic")
        val stat = if (value == null) "count" else value
        expected.get(stat) match {
          case Some(v: Double) =>
            assertEquals(m.value(), v, stat)
          case Some((mn: Double, mx: Double)) =>
            assert(m.value() >= mn && m.value() <= mx, stat)
          case _ =>
            assertEquals(m.value(), 0.0, stat)
        }
      }
  }

  private def testMonitorFlow(name: String, expected: Map[String, Double]): Unit = {
    val clock = new ManualClock()
    val registry = new DefaultRegistry(clock)
    val future = Source(0 until 10)
      .via(StreamOps.monitorFlow(registry, "test"))
      .map(i => clock.setMonotonicTime(i * 3))
      .runWith(Sink.ignore)
    Await.result(future, Duration.Inf)
    checkCounts(registry, name, expected)
  }

  test("monitor flow: number of events") {
    testMonitorFlow("numEvents", Map("count" -> 10.0))
  }

  test("monitor flow: downstream delay") {
    testMonitorFlow("downstreamDelay", Map("count" -> 10.0, "totalTime" -> 27.0))
  }

  test("monitor flow: upstream delay") {
    testMonitorFlow("upstreamDelay", Map("count" -> 10.0, "totalTime" -> 0.0))
  }

  private class Message(latch: CountDownLatch, val data: Source[Int, NotUsed]) {

    def dispose(mat: Materializer): Unit = {
      data
        .map { v =>
          latch.countDown()
          v
        }
        .runWith(Sink.ignore)(mat)
    }
  }

  test("map") {
    val latch = new CountDownLatch(100)
    val future = Source(0 until 10)
      .map { _ =>
        new Message(latch, Source(0 until 10))
      }
      .via(StreamOps.map { (msg, mat) =>
        msg.dispose(mat)
      })
      .runWith(Sink.ignore)
    Await.result(future, Duration.Inf)
    latch.await(1, TimeUnit.MINUTES)
  }

  test("flatMapConcat") {
    val latch = new CountDownLatch(100)
    val future = Source(0 until 10)
      .map { _ =>
        new Message(latch, Source(0 until 10))
      }
      .via(StreamOps.flatMapConcat { (msg, mat) =>
        msg.dispose(mat)
        msg.data
      })
      .runWith(Sink.ignore)
    Await.result(future, Duration.Inf)
    latch.await(1, TimeUnit.MINUTES)
  }

  test("supervision strategy") {
    val registry = new DefaultRegistry()
    val future = Source
      .single(42)
      .map(_ / 0)
      .withAttributes(StreamOps.supervisionStrategy(registry))
      .runWith(Sink.ignore)
    Await.ready(future, Duration.Inf)

    val c = registry.counter("pekko.stream.exceptions", "error", "ArithmeticException")
    assertEquals(c.count(), 1L)
  }

  test("unique") {
    val future = Source(List(1, 1, 2, 3, 3, 3, 4, 5, 6, 6, 7, 1))
      .via(StreamOps.unique())
      .runWith(Sink.seq[Int])
    val vs = Await.result(future, Duration.Inf)
    // Only consecutive repeated values are filtered out, so the final 1 should get repeated
    assertEquals(vs, List(1, 2, 3, 4, 5, 6, 7, 1))
  }

  test("unique timeout") {
    val clock = new ManualClock
    clock.setWallTime(0)
    var count = 0

    val future = Source(List(1, 1, 1, 2, 2, 2))
      .map(v => {
        count += 1
        // Set the timestamp same as value count, simulating 1 value per ms
        clock.setWallTime(count)
        v
      })
      .via(StreamOps.unique(1, clock))
      .runWith(Sink.seq[Int])
    val vs = Await.result(future, Duration.Inf)
    assertEquals(vs, List(1, 1, 2, 2))
  }

  test("repeatLastReceived, steady updates") {
    val input = List(1, 1, 2, 3, 3, 3, 4, 5, 6, 6, 7, 1)
    val future = Source(input)
      .via(StreamOps.repeatLastReceived(30.seconds))
      .runWith(Sink.seq[Int])
    val vs = Await.result(future, Duration.Inf)
    assertEquals(vs, input)
  }

  test("repeatLastReceived") {
    val future = Source
      .repeat(1)
      .via(StreamOps.unique())
      .via(StreamOps.repeatLastReceived(1.millis))
      .take(10)
      .runWith(Sink.seq[Int])
    val vs = Await.result(future, Duration.Inf)
    assertEquals(vs, (0 until 10).map(_ => 1).toList)
  }

  private def bufferedCount(registry: Registry): Long = {
    val id = registry.createId("pekko.stream.bufferEvents", "id", "test", "result", "buffered")
    registry.counter(id).count()
  }

  private def droppedCount(registry: Registry): Long = {
    val id = registry.createId("pekko.stream.bufferEvents", "id", "test", "result", "dropped")
    registry.counter(id).count()
  }

  test("buffer, no drops") {
    val registry = new DefaultRegistry()
    val future = Source(1 to 10)
      .via(StreamOps.buffer(registry, "test", 100))
      .runWith(Sink.seq[Int])
    val result = Await.result(future, Duration.Inf)
    assertEquals(result.toList, (1 to 10).toList)
    assertEquals(bufferedCount(registry), 10L)
    assertEquals(droppedCount(registry), 0L)
  }

  test("buffer, drops") {
    val registry = new DefaultRegistry()
    val future = Source(1 to 100)
      .via(StreamOps.buffer[Int](registry, "test", 1))
      .throttle(1, 1.second)
      .runWith(Sink.ignore)
    Await.result(future, Duration.Inf)
    assert(bufferedCount(registry) < 100)
    assert(droppedCount(registry) > 0)
  }

  test("buffer, upstream completes with items in buffer") {
    val registry = new DefaultRegistry()
    val future = Source(1 to 5)
      .via(StreamOps.buffer(registry, "test", 10))
      .runWith(Sink.seq[Int])
    val result = Await.result(future, Duration.Inf)
    assertEquals(result.toList, (1 to 5).toList)
    assertEquals(droppedCount(registry), 0L)
  }

  test("collectBytes: small chunks") {
    import org.apache.pekko.util.ByteString
    val chunks = List(
      ByteString("Hello "),
      ByteString("world"),
      ByteString("!")
    )
    val future = Source(chunks)
      .via(StreamOps.collectBytes(1000))
      .runWith(Sink.head)
    val result = Await.result(future, Duration.Inf)
    assertEquals(result.utf8String, "Hello world!")
  }

  test("collectBytes: empty stream") {
    import org.apache.pekko.util.ByteString
    val future = Source
      .empty[ByteString]
      .via(StreamOps.collectBytes(1000))
      .runWith(Sink.head)
    val result = Await.result(future, Duration.Inf)
    assertEquals(result, ByteString.empty)
  }

  test("collectBytes: single chunk") {
    import org.apache.pekko.util.ByteString
    val chunk = ByteString("test")
    val future = Source
      .single(chunk)
      .via(StreamOps.collectBytes(1000))
      .runWith(Sink.head)
    val result = Await.result(future, Duration.Inf)
    assertEquals(result, chunk)
  }

  test("collectBytes: exceeds size limit") {
    import org.apache.pekko.util.ByteString
    val chunks = (0 until 100).map(_ => ByteString("x" * 100))
    val future = Source(chunks)
      .via(StreamOps.collectBytes(500)) // 500 byte limit, will exceed
      .runWith(Sink.head)

    intercept[IllegalStateException] {
      Await.result(future, Duration.Inf)
    }
  }

  test("collectBytes: exactly at size limit") {
    import org.apache.pekko.util.ByteString
    val chunks = List(
      ByteString("x" * 50),
      ByteString("y" * 50)
    )
    val future = Source(chunks)
      .via(StreamOps.collectBytes(100)) // Exactly 100 bytes
      .runWith(Sink.head)
    val result = Await.result(future, Duration.Inf)
    assertEquals(result.size, 100)
  }

  test("collectBytes: uses config default") {
    import org.apache.pekko.util.ByteString
    val chunks = List(
      ByteString("Hello "),
      ByteString("from "),
      ByteString("config")
    )
    val future = Source(chunks)
      .via(StreamOps.collectBytes) // Uses default from config
      .runWith(Sink.head)
    val result = Await.result(future, Duration.Inf)
    assertEquals(result.utf8String, "Hello from config")
  }

  test("collectBytes: large data within limit") {
    import org.apache.pekko.util.ByteString
    val chunkSize = 1024 // 1 KB
    val numChunks = 100
    val chunks = (0 until numChunks).map(_ => ByteString("x" * chunkSize))
    val future = Source(chunks)
      .via(StreamOps.collectBytes(200 * 1024)) // 200 KB limit
      .runWith(Sink.head)
    val result = Await.result(future, Duration.Inf)
    assertEquals(result.size, chunkSize * numChunks)
  }

  //
  // onDownstreamAbort
  //
  // These tests drive both ends of the stream with probes so the ordering is explicit.
  // `upstream.expectCancellation()` only returns once the cancellation has propagated all
  // the way to the source, which is strictly after the stage under test has handled it.
  // That gives a happens-before edge without relying on timing.
  //

  test("onDownstreamAbort: action runs when downstream cancels early") {
    val causes = new ArrayBlockingQueue[Throwable](1)
    val (upstream, downstream) = TestSource[Int]()
      .via(StreamOps.onDownstreamAbort[Int](causes.add))
      .toMat(TestSink[Int]())(Keep.both)
      .run()

    downstream.request(1)
    upstream.sendNext(1)
    downstream.expectNext(1)
    downstream.cancel()

    upstream.expectCancellation()
    assertEquals(causes.size(), 1)
  }

  test("onDownstreamAbort: action does not run when upstream completes first") {
    val causes = new ArrayBlockingQueue[Throwable](1)
    val (upstream, downstream) = TestSource[Int]()
      .via(StreamOps.onDownstreamAbort[Int](causes.add))
      .toMat(TestSink[Int]())(Keep.both)
      .run()

    downstream.request(1)
    upstream.sendNext(1)
    downstream.expectNext(1)
    upstream.sendComplete()
    downstream.expectComplete()

    assertEquals(causes.size(), 0)
  }

  test("onDownstreamAbort: action does not run when upstream fails") {
    val causes = new ArrayBlockingQueue[Throwable](1)
    val (upstream, downstream) = TestSource[Int]()
      .via(StreamOps.onDownstreamAbort[Int](causes.add))
      .toMat(TestSink[Int]())(Keep.both)
      .run()

    downstream.request(1)
    upstream.sendError(new IllegalStateException("boom"))
    downstream.expectError()

    assertEquals(causes.size(), 0)
  }

  test("onDownstreamAbort: failure in the action does not mask the cancellation") {
    val (upstream, downstream) = TestSource[Int]()
      .via(StreamOps.onDownstreamAbort[Int](_ => throw new IllegalStateException("boom")))
      .toMat(TestSink[Int]())(Keep.both)
      .run()

    downstream.request(1)
    upstream.sendNext(1)
    downstream.expectNext(1)
    downstream.cancel()

    upstream.expectCancellation()
  }
}
