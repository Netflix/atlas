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
package com.netflix.atlas.core.norm

import com.netflix.atlas.core.util.Math
import munit.FunSuite

class RollingValueFunctionSuite extends FunSuite {

  private def newFunction(step: Long) = {
    val listVF = new ListValueFunction
    val normalizeVF = new RollingValueFunction(step, (_, v) => v, listVF)
    listVF.f = normalizeVF
    listVF
  }

  test("values received in order") {
    val f = newFunction(1L)
    (0 until 20).foreach { i =>
      val vs = f.update(i, i)
      assert(vs == List(i -> i.toDouble))
    }
    f.close()
    assertEquals(f.result(), Nil)
  }

  test("values received out of order") {
    val f = newFunction(1L)
    assertEquals(f.update(1, 1.0), List(1L -> 1.0))
    assertEquals(f.update(2, 2.0), List(2L -> 2.0))
    assertEquals(f.update(1, 0.5), List(1L -> 0.5))
    assertEquals(f.update(3, 3.0), List(3L -> 3.0))
    assertEquals(f.update(1, 0.0), Nil) // too old
    f.close()
    assertEquals(f.result(), Nil)
  }

  test("values with gaps") {
    val f = newFunction(1L)
    assertEquals(f.update(1, 1.0), List(1L -> 1.0))
    assertEquals(f.update(5, 5.0), List(5L -> 5.0))
    assertEquals(f.update(6, 6.0), List(6L -> 6.0))
    assertEquals(f.update(9, 9.0), List(9L -> 9.0))
    f.close()
    assertEquals(f.result(), Nil)
  }

  test("late value for a skipped interval") {
    val listVF = new ListValueFunction
    val f = new RollingValueFunction(1L, Math.addNaN, listVF)
    listVF.f = f
    assertEquals(listVF.update(2, 100.0), List(2L -> 100.0))
    assertEquals(listVF.update(5, 1.0), List(5L -> 1.0))
    // Uses the same entry as 2, should not include the old value
    assertEquals(listVF.update(4, 1.0), List(4L -> 1.0))
    assertEquals(listVF.update(4, 2.0), List(4L -> 3.0))
  }
}
