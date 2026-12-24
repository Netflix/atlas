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

import com.netflix.iep.config.ConfigManager

import java.util.concurrent.TimeUnit
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.ActorAttributes
import org.apache.pekko.stream.Attributes
import org.apache.pekko.stream.BoundedSourceQueue
import org.apache.pekko.stream.FlowShape
import org.apache.pekko.stream.Graph
import org.apache.pekko.stream.Inlet
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.Outlet
import org.apache.pekko.stream.QueueOfferResult
import org.apache.pekko.stream.SourceShape
import org.apache.pekko.stream.Supervision
import org.apache.pekko.stream.scaladsl.Flow
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.stream.stage.GraphStage
import org.apache.pekko.stream.stage.GraphStageLogic
import org.apache.pekko.stream.stage.InHandler
import org.apache.pekko.stream.stage.OutHandler
import org.apache.pekko.stream.stage.TimerGraphStageLogic
import org.apache.pekko.util.ByteString
import com.netflix.spectator.api.Clock
import com.netflix.spectator.api.Registry
import com.typesafe.scalalogging.StrictLogging
import org.apache.pekko.stream.stage.GraphStageWithMaterializedValue

import java.util.concurrent.BlockingQueue
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

/**
  * Utility functions for commonly used operations on Pekko streams. Most of these are for
  * the purpose of getting additional instrumentation into the behavior of the stream.
  */
object StreamOps extends StrictLogging {

  /**
    * Return attributes for running a stream with a supervision strategy that will provide
    * some insight into exceptions.
    *
    * @param registry
    *     Registry to use for reporting metrics.
    */
  def supervisionStrategy(registry: Registry): Attributes = {
    ActorAttributes.withSupervisionStrategy { t =>
      registry
        .counter("pekko.stream.exceptions", "error", t.getClass.getSimpleName)
        .increment()
      logger.warn(s"exception from stream stage", t)
      Supervision.Stop
    }
  }

  /**
    * Creates a queue source based on a `BoundedSourceQueue`. Values offered to the queue
    * will be emitted by the source. Can be used to get metrics when using `Source.queue(size)`
    * that was introduced in [#29770].
    *
    * [#29770]: https://github.com/pekko/pekko/pull/29770
    *
    * The bounded source queue should be preferred to `Source.queue(*, strategy)`
    * or `Source.actorRef` that can have unbounded memory use if the consumer cannot keep
    * up with the rate of data being offered ([#25798]).
    *
    * [#25798]: https://github.com/pekko/pekko/issues/25798
    *
    * @param registry
    *     Spectator registry to manage metrics for this queue.
    * @param id
    *     Dimension used to distinguish a particular queue usage.
    * @param size
    *     Number of enqueued items to allow before triggering the overflow strategy.
    * @return
    *     Source that emits values offered to the queue.
    */
  def blockingQueue[T](registry: Registry, id: String, size: Int): Source[T, SourceQueue[T]] = {
    Source.queue(size).mapMaterializedValue(q => new SourceQueue[T](registry, id, q))
  }

  final class SourceQueue[T] private[pekko] (
    registry: Registry,
    id: String,
    queue: BoundedSourceQueue[T]
  ) {

    private val baseId = registry.createId("pekko.stream.offeredToQueue", "id", id)
    private val enqueued = registry.counter(baseId.withTag("result", "enqueued"))
    private val dropped = registry.counter(baseId.withTag("result", "droppedQueueFull"))
    private val closed = registry.counter(baseId.withTag("result", "droppedQueueClosed"))
    private val failed = registry.counter(baseId.withTag("result", "droppedQueueFailure"))

    @volatile private var completed: Boolean = false

    /**
      * Add the value into the queue if there is room. Returns true if the value was successfully
      * enqueued.
      */
    def offer(value: T): Boolean = {
      queue.offer(value) match {
        case QueueOfferResult.Enqueued    => enqueued.increment(); true
        case QueueOfferResult.Dropped     => dropped.increment(); false
        case QueueOfferResult.QueueClosed => closed.increment(); false
        case QueueOfferResult.Failure(_)  => failed.increment(); false
      }
    }

    /**
      * Indicate that the use of the queue is complete. This will allow the associated stream
      * to finish processing elements and then shutdown. Any new elements offered to the queue
      * will be dropped.
      */
    def complete(): Unit = {
      queue.complete()
      completed = true
    }

    /** Check if the queue is open to take more data. */
    def isOpen: Boolean = !completed

    /** The approximate number of entries in the queue. */
    def size: Int = queue.size()
  }

  /**
    * Wraps a `BlockingQueue` as a source. This can be a useful alternative to Pekko's
    * BoundedSourceQueue when you want more control over the queue implementation. If no
    * data is available in the queue when the downstream is ready, then it will poll the
    * queue several times a second and forward data downstream when it is detected.
    *
    * The blocking queue should not be used directly. Use the materialized view to ensure
    * that metrics are reported properly and you can detect if the stream is still running.
    *
    * @param registry
    *     Spectator registry to manage metrics for this queue.
    * @param id
    *     Dimension used to distinguish a particular queue usage.
    * @param queue
    *     Blocking queue to use as the source of data.
    * @param dropNew
    *     Controls the behavior of dropping elements if the queue is full. If true, then
    *     new elements that arrive will be dropped. If false, then it will remove old elements
    *     from the queue until it is successfully able to insert the new element.
    * @return
    *     Source that emits values offered to the queue.
    */
  def wrapBlockingQueue[T](
    registry: Registry,
    id: String,
    queue: BlockingQueue[T],
    dropNew: Boolean = true
  ): Source[T, BlockingSourceQueue[T]] = {
    val sourceQueue = new BlockingSourceQueue[T](registry, id, queue, dropNew)
    Source.fromGraph(new BlockingQueueSource[T](sourceQueue))
  }

  final class BlockingSourceQueue[V] private[pekko] (
    registry: Registry,
    id: String,
    queue: BlockingQueue[V],
    dropNew: Boolean
  ) {

    private val baseId = registry.createId("pekko.stream.offeredToQueue", "id", id)
    private val enqueued = registry.counter(baseId.withTag("result", "enqueued"))
    private val dropped = registry.counter(baseId.withTag("result", "droppedQueueFull"))
    private val closed = registry.counter(baseId.withTag("result", "droppedQueueClosed"))

    @volatile private var completed: Boolean = false

    /**
      * Add the value into the queue if there is room. Returns true if the value was successfully
      * enqueued. Returns false if the value was dropped because the queue is closed, or because
      * it is full and the new values are dropped. If the oldest values are dropped to make room
      * for the new one, then the new value is enqueued and this returns true.
      */
    def offer(value: V): Boolean = {
      if (completed) {
        closed.increment()
        return false
      }

      if (dropNew) {
        // If the queue is full, then drop the new value that just arrived
        if (queue.offer(value)) {
          enqueued.increment()
        } else {
          dropped.increment()
          return false
        }
      } else {
        // If the queue is full, then drop old items in the queue
        while (!queue.offer(value)) {
          queue.poll()
          dropped.increment()
        }
        enqueued.increment()
      }
      true
    }

    private[pekko] def poll(): V = queue.poll()

    /**
      * Indicate that the use of the queue is complete. This will allow the associated stream
      * to finish processing elements and then shutdown. Any new elements offered to the queue
      * will be dropped.
      */
    def complete(): Unit = {
      completed = true
    }

    /** Complete the queue and clear any pending elements. */
    def completeAndClear(): Unit = {
      completed = true
      queue.clear()
    }

    /** Check if the queue is open to take more data. */
    def isOpen: Boolean = !completed

    /** The approximate number of entries in the queue. */
    def size: Int = queue.size()

    /** Check if queue has been marked complete and it is now empty. */
    def isCompleteAndEmpty: Boolean = completed && queue.isEmpty
  }

  private final class BlockingQueueSource[V](queue: BlockingSourceQueue[V])
      extends GraphStageWithMaterializedValue[SourceShape[V], BlockingSourceQueue[V]] {

    private val out = Outlet[V]("BlockingQueueSource.out")

    override val shape: SourceShape[V] = SourceShape(out)

    override def createLogicAndMaterializedValue(
      inheritedAttributes: Attributes
    ): (TimerGraphStageLogic, BlockingSourceQueue[V]) = {

      val logic = new TimerGraphStageLogic(shape) with OutHandler {

        override def preStart(): Unit = {
          // If the queue is empty when pulled, then it will keep checking until some new
          // data is available. This mechanism is simpler than juggling async callbacks and
          // ensures the overhead is limited to the queue. There is some risk if there is
          // bursty data that it could increase the rate of drops due to the queue being full
          // while waiting for the delay.
          val config = materializer.system.settings.config
          val frequency = FiniteDuration(
            config.getDuration("atlas.pekko.blocking-queue.frequency").toMillis,
            TimeUnit.MILLISECONDS
          )
          scheduleWithFixedDelay(NotUsed, frequency, frequency)
        }

        override def postStop(): Unit = {
          queue.complete()
        }

        override def onTimer(timerKey: Any): Unit = {
          if (isAvailable(out))
            onPull()
          if (queue.isCompleteAndEmpty)
            completeStage()
        }

        override def onPull(): Unit = {
          val value = queue.poll()
          if (value != null)
            push(out, value)
        }

        setHandler(out, this)
      }

      logic -> queue
    }
  }

  /**
    * Stage that measures the flow of data through the stream. It will keep track of three
    * meters:
    *
    * - `pekko.stream.numEvents`: a simple counter indicating the number of events that flow
    *   through the stream.
    *
    * - `pekko.stream.downstreamDelay`: a timer measuring the delay for the downstream to
    *   request a new element from the stream after an item is pushed. This can be used to
    *   understand if the downstream cannot keep up and is introducing significant back
    *   pressure delays.
    *
    * - `pekko.stream.upstreamDelay`: a timer measuring the delay for the upstream to push
    *   a new element after one has been requested.
    *
    * Updates to meters will be batched so the updates may be delayed if used for a low
    * throughput stream.
    *
    * @param registry
    *     Spectator registry to manage metrics.
    * @param id
    *     Dimension used to distinguish a particular usage.
    */
  def monitorFlow[T](registry: Registry, id: String): Flow[T, T, NotUsed] = {
    Flow[T].via(new MonitorFlow[T](registry, id))
  }

  /**
    * Performs the specified action if the downstream cancels before the upstream has
    * completed. When used on the source for an HTTP response entity, this indicates the
    * client went away before the full response could be delivered.
    *
    * Note this is distinct from `watchTermination`, which completes successfully for a
    * downstream cancellation and so cannot be used to tell an abandoned stream apart from
    * one that finished normally.
    *
    * @param action
    *     Action to perform, passed the cause reported for the cancellation. For a normal
    *     cancellation this will be `SubscriptionWithCancelException.NoMoreElementsNeeded`.
    */
  def onDownstreamAbort[T](action: Throwable => Unit): Flow[T, T, NotUsed] = {
    Flow[T].via(new OnDownstreamAbort[T](action))
  }

  private final class OnDownstreamAbort[T](action: Throwable => Unit)
      extends GraphStage[FlowShape[T, T]] {

    private val in = Inlet[T]("OnDownstreamAbort.in")
    private val out = Outlet[T]("OnDownstreamAbort.out")

    override val shape: FlowShape[T, T] = FlowShape(in, out)

    override def createLogic(inheritedAttributes: Attributes): GraphStageLogic = {
      new GraphStageLogic(shape) with InHandler with OutHandler {

        private var upstreamDone = false

        override def onPush(): Unit = {
          push(out, grab(in))
        }

        override def onPull(): Unit = {
          pull(in)
        }

        override def onUpstreamFinish(): Unit = {
          upstreamDone = true
          completeStage()
        }

        override def onUpstreamFailure(t: Throwable): Unit = {
          upstreamDone = true
          failStage(t)
        }

        override def onDownstreamFinish(cause: Throwable): Unit = {
          // Do not let a failure in the action mask the cancellation itself. The cancellation
          // is propagated in a `finally` so it still happens if the action throws something
          // that is not caught below.
          try {
            if (!upstreamDone) action(cause)
          } catch {
            case NonFatal(e) => logger.warn("onDownstreamAbort action failed", e)
          } finally {
            cancelStage(cause)
          }
        }

        setHandlers(in, out, this)
      }
    }
  }

  private final class MonitorFlow[T](registry: Registry, id: String)
      extends GraphStage[FlowShape[T, T]] {

    private val numEvents = registry.counter("pekko.stream.numEvents", "id", id)
    private val upstreamTimer = registry.timer("pekko.stream.upstreamDelay", "id", id)
    private val downstreamTimer = registry.timer("pekko.stream.downstreamDelay", "id", id)

    private val in = Inlet[T]("MonitorBackpressure.in")
    private val out = Outlet[T]("MonitorBackpressure.out")

    override val shape: FlowShape[T, T] = FlowShape(in, out)

    override def createLogic(inheritedAttributes: Attributes): GraphStageLogic = {

      new GraphStageLogic(shape) with InHandler with OutHandler {

        import MonitorFlow.*

        private var lastUpdate = registry.clock().monotonicTime()
        private val numEventsUpdater = numEvents.batchUpdater(MeterBatchSize)
        private val upstreamUpdater = upstreamTimer.batchUpdater(MeterBatchSize)
        private val downstreamUpdater = downstreamTimer.batchUpdater(MeterBatchSize)

        private var upstreamStart = -1L
        private var downstreamStart = -1L

        override def onPush(): Unit = {
          val now = registry.clock().monotonicTime()
          numEventsUpdater.increment()
          if (upstreamStart != -1L) {
            upstreamUpdater.record(now - upstreamStart, TimeUnit.NANOSECONDS)
            upstreamStart = -1L
          }
          push(out, grab(in))
          downstreamStart = now
          if (now - lastUpdate > MeterUpdateInterval) {
            updateMeters(now)
          }
        }

        override def onPull(): Unit = {
          val now = registry.clock().monotonicTime()
          if (downstreamStart != -1L) {
            downstreamUpdater.record(now - downstreamStart, TimeUnit.NANOSECONDS)
            downstreamStart = -1L
          }
          pull(in)
          upstreamStart = now
        }

        override def onUpstreamFinish(): Unit = {
          updateMeters(registry.clock().monotonicTime())
          numEventsUpdater.close()
          upstreamUpdater.close()
          downstreamUpdater.close()
          super.onUpstreamFinish()
        }

        private def updateMeters(now: Long): Unit = {
          numEventsUpdater.flush()
          upstreamUpdater.flush()
          downstreamUpdater.flush()
          lastUpdate = now
        }

        setHandlers(in, out, this)
      }
    }
  }

  private object MonitorFlow {

    val MeterBatchSize: Int = 1_000_000
    val MeterUpdateInterval: Long = TimeUnit.SECONDS.toNanos(1L)
  }

  /**
    * Buffer elements in the stream with a fixed size buffer. If the buffer is full when a
    * new element arrives, the element will be dropped and a counter will be incremented.
    * This is similar to `Flow.buffer(size, OverflowStrategy.dropNew)`, but tracks the
    * number of dropped elements using a Spectator counter.
    *
    * @param registry
    *     Spectator registry for managing the drop counter.
    * @param id
    *     Id for the counter that will be incremented when an element is dropped.
    * @param size
    *     Maximum number of elements to buffer.
    * @return
    *     Flow that buffers elements and drops new arrivals when full.
    */
  def buffer[T](registry: Registry, id: String, size: Int): Flow[T, T, NotUsed] = {
    Flow[T].via(new BufferFlow[T](registry, id, size))
  }

  private final class BufferFlow[T](registry: Registry, id: String, size: Int)
      extends GraphStage[FlowShape[T, T]] {

    private val baseId = registry.createId("pekko.stream.bufferEvents", "id", id)
    private val bufferedCounter = registry.counter(baseId.withTag("result", "buffered"))
    private val droppedCounter = registry.counter(baseId.withTag("result", "dropped"))

    private val in = Inlet[T]("BufferFlow.in")
    private val out = Outlet[T]("BufferFlow.out")

    override val shape: FlowShape[T, T] = FlowShape(in, out)

    override def createLogic(inheritedAttributes: Attributes): TimerGraphStageLogic = {

      new TimerGraphStageLogic(shape) with InHandler with OutHandler {

        private val bufferedUpdater = bufferedCounter.batchUpdater(MonitorFlow.MeterBatchSize)
        private val droppedUpdater = droppedCounter.batchUpdater(MonitorFlow.MeterBatchSize)

        private val queue = new java.util.ArrayDeque[T](size)

        override def preStart(): Unit = {
          val frequency = FiniteDuration(MonitorFlow.MeterUpdateInterval, TimeUnit.NANOSECONDS)
          scheduleWithFixedDelay(NotUsed, frequency, frequency)
        }

        override def onTimer(timerKey: Any): Unit = {
          bufferedUpdater.flush()
          droppedUpdater.flush()
        }

        override def onPush(): Unit = {
          val elem = grab(in)
          if (queue.size() < size) {
            queue.offer(elem)
            bufferedUpdater.increment()
            if (isAvailable(out)) {
              push(out, queue.poll())
            }
          } else {
            droppedUpdater.increment()
          }
          pull(in)
        }

        override def onPull(): Unit = {
          if (!queue.isEmpty) {
            push(out, queue.poll())
          }
          if (!hasBeenPulled(in) && !isClosed(in)) {
            pull(in)
          }
        }

        override def onUpstreamFinish(): Unit = {
          if (queue.isEmpty) {
            completeStage()
          } else {
            emitMultiple(out, queue.iterator())
            completeStage()
          }
          bufferedUpdater.close()
          droppedUpdater.close()
        }

        setHandlers(in, out, this)
      }
    }
  }

  /**
    * Map operation that passes in the materializer for the graph stage.
    *
    * @param f
    *     Function that maps the input value to a new value.
    * @return
    *     Flow that applies the mapping function to each value.
    */
  def map[V1, V2](f: (V1, Materializer) => V2): Flow[V1, V2, NotUsed] = {
    Flow[V1].via(new MapFlow(f))
  }

  private final class MapFlow[V1, V2](f: (V1, Materializer) => V2)
      extends GraphStage[FlowShape[V1, V2]] {

    private val in = Inlet[V1]("MapFlow.in")
    private val out = Outlet[V2]("MapFlow.out")

    override val shape: FlowShape[V1, V2] = FlowShape(in, out)

    override def createLogic(inheritedAttributes: Attributes): GraphStageLogic = {

      new GraphStageLogic(shape) with InHandler with OutHandler {

        override def onPush(): Unit = {
          push(out, f(grab(in), materializer))
        }

        override def onPull(): Unit = {
          pull(in)
        }

        setHandlers(in, out, this)
      }
    }
  }

  /**
    * Flat map operation that passes in the materializer for the graph stage.
    *
    * @param f
    *     Function that maps the input value to a new value.
    * @return
    *     Flow that applies the mapping function to each value.
    */
  def flatMapConcat[V1, V2, M](
    f: (V1, Materializer) => Graph[SourceShape[V2], M]
  ): Flow[V1, V2, NotUsed] = {
    map(f).flatMapConcat(src => src)
  }

  /**
    * Filter out repeated values in a stream. Similar to the unix `uniq` command.
    *
    * @param timeout
    *     Repeated value will still be emitted if elapsed time since last emit exceeds
    *     timeout. Unit is milliseconds.
    */
  def unique[V](timeout: Long = Long.MaxValue, clock: Clock = Clock.SYSTEM): Flow[V, V, NotUsed] = {
    Flow[V].via(new UniqueFlow[V](timeout, clock))
  }

  private final class UniqueFlow[V](timeout: Long, clock: Clock)
      extends GraphStage[FlowShape[V, V]] {

    private val in = Inlet[V]("UniqueFlow.in")
    private val out = Outlet[V]("UniqueFlow.out")

    override val shape: FlowShape[V, V] = FlowShape(in, out)

    override def createLogic(inheritedAttributes: Attributes): GraphStageLogic = {

      new GraphStageLogic(shape) with InHandler with OutHandler {
        private var previous: V = _
        private var lastPushedAt: Long = 0

        private def isExpired: Boolean = {
          lastPushedAt == 0 || clock.wallTime() - lastPushedAt > timeout
        }

        override def onPush(): Unit = {
          val v = grab(in)
          if (v == previous && !isExpired) {
            pull(in)
          } else {
            previous = v
            lastPushedAt = clock.wallTime()
            push(out, v)
          }
        }

        override def onPull(): Unit = {
          pull(in)
        }

        setHandlers(in, out, this)
      }
    }
  }

  /**
    * Repeat the last element that has been received. If a new element arrives, then it will be
    * pushed immediately if the outlet is ready to receive it. Otherwise it will get pushed the
    * next time the timer fires.
    *
    * @param frequency
    *     How often to push the last value when there isn't an upstream update.
    */
  def repeatLastReceived[V](frequency: FiniteDuration): Flow[V, V, NotUsed] = {
    Flow[V].via(new RepeatLastReceivedFlow[V](frequency))
  }

  private final class RepeatLastReceivedFlow[V](frequency: FiniteDuration)
      extends GraphStage[FlowShape[V, V]] {

    private val in = Inlet[V]("RepeatLastReceivedFlow.in")
    private val out = Outlet[V]("RepeatLastReceivedFlow.out")

    override val shape: FlowShape[V, V] = FlowShape(in, out)

    override def createLogic(inheritedAttributes: Attributes): TimerGraphStageLogic = {

      new TimerGraphStageLogic(shape) with InHandler with OutHandler {
        private var lastElement: V = _

        override def preStart(): Unit = {
          scheduleWithFixedDelay(NotUsed, frequency, frequency)
        }

        override def onTimer(timerKey: Any): Unit = {
          if (isAvailable(out) && lastElement != null)
            push(out, lastElement)
        }

        override def onPush(): Unit = {
          val v = grab(in)
          lastElement = v
          if (isAvailable(out))
            push(out, lastElement)
        }

        override def onPull(): Unit = {
          if (!hasBeenPulled(in))
            pull(in)
        }

        setHandlers(in, out, this)
      }
    }
  }

  /** Default max size for ByteStrings with collectBytes. */
  private val MaxByteStringSize = {
    ConfigManager.dynamicConfig().getBytes("atlas.pekko.max-bytestring-size")
  }

  /**
    * Collects a stream of ByteStrings into a single ByteString with a size limit to prevent
    * memory issues from extremely large messages. This is a safer alternative to using
    * `fold(ByteString.empty)(_ ++ _)` which has no size limits.
    *
    * If the total size exceeds the limit, the stream will fail with an IllegalStateException.
    * The maximum size is read from the config setting `atlas.pekko.max-bytestring-size`.
    *
    * @return
    *     Flow that accumulates ByteStrings and emits a single combined ByteString when
    *     the upstream completes.
    */
  def collectBytes: Flow[ByteString, ByteString, NotUsed] = {
    collectBytes(MaxByteStringSize)
  }

  /**
    * Collects a stream of ByteStrings into a single ByteString with a specified size limit
    * to prevent memory issues from extremely large messages.
    *
    * If the total size exceeds the limit, the stream will fail with an IllegalStateException.
    *
    * @param maxSize
    *     Maximum total size in bytes. If the accumulated ByteStrings exceed this size,
    *     the stream will fail.
    * @return
    *     Flow that accumulates ByteStrings and emits a single combined ByteString when
    *     the upstream completes.
    */
  def collectBytes(maxSize: Long): Flow[ByteString, ByteString, NotUsed] = {
    require(maxSize > 0, "maxSize must be > 0")
    Flow[ByteString].via(new CollectBytesFlow(maxSize))
  }

  private final class CollectBytesFlow(maxSize: Long)
      extends GraphStage[FlowShape[ByteString, ByteString]] {

    private val in = Inlet[ByteString]("CollectBytesFlow.in")
    private val out = Outlet[ByteString]("CollectBytesFlow.out")

    override val shape: FlowShape[ByteString, ByteString] = FlowShape(in, out)

    override def createLogic(inheritedAttributes: Attributes): GraphStageLogic = {

      new GraphStageLogic(shape) with InHandler with OutHandler {
        private var accumulated = ByteString.empty
        private var totalSize = 0L

        override def onPush(): Unit = {
          val chunk = grab(in)
          val newSize = totalSize + chunk.size

          if (newSize > maxSize) {
            val msg = f"ByteString size limit exceeded: $newSize%,d bytes > $maxSize%,d bytes"
            logger.warn(msg)
            failStage(new IllegalStateException(msg))
          } else {
            accumulated = accumulated ++ chunk
            totalSize = newSize
            pull(in)
          }
        }

        override def onPull(): Unit = {
          pull(in)
        }

        override def onUpstreamFinish(): Unit = {
          emit(out, accumulated)
          completeStage()
        }

        setHandlers(in, out, this)
      }
    }
  }
}
