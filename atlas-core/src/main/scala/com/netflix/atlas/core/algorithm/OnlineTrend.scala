/*
 * Copyright 2014-2027 Netflix, Inc.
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
package com.netflix.atlas.core.algorithm

/**
  * Keeps track of the number of true values within a given window. A value is considered
  * as true if it is not near zero. This is frequently used to check for a number of
  * occurrences before triggering an alert.
  */
case class OnlineTrend(buf: RollingBuffer) extends OnlineAlgorithm {

  private[this] val n = buf.values.length

  private val buffer = new RollingSumBuffer(buf)
  private var currentSample = 0

  override def next(v: Double): Double = {
    currentSample += 1
    buffer.update(v)
    if (currentSample < n || buffer.count == 0) Double.NaN else buffer.sum / n
  }

  override def reset(): Unit = {
    buffer.reset()
    currentSample = 0
  }

  override def isEmpty: Boolean = buf.isEmpty

  override def state: AlgoState = {
    AlgoState(
      "trend",
      "buffer"        -> buf.state,
      "currentSample" -> currentSample
    )
  }
}

object OnlineTrend {

  def apply(n: Int): OnlineTrend = apply(RollingBuffer(n))

  def apply(state: AlgoState): OnlineTrend = {
    val trend = apply(RollingBuffer(state.getState("buffer")))
    trend.currentSample = state.getInt("currentSample")
    trend
  }
}
