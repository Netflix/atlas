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
package com.netflix.atlas.core.stacklang

import com.netflix.atlas.core.util.Features
import munit.FunSuite

class InterpreterSuite extends FunSuite {

  import com.netflix.atlas.core.stacklang.InterpreterSuite.*

  val interpreter = new Interpreter(
    List(
      PushFoo,
      Overloaded("overloaded", "one", true),
      Overloaded("overloaded", "two", true),
      Overloaded("overloaded", "three", true),
      Overloaded("overloaded2", "one", false),
      Overloaded("overloaded2", "two", true),
      Overloaded("overloaded2", "three", true),
      Overloaded("no-match", "one", false),
      Unstable
    )
  )

  def context(vs: List[Any]): Context = {
    Context(interpreter, vs, Map.empty)
  }

  test("empty") {
    assertEquals(interpreter.executeProgram(Nil), context(Nil))
  }

  test("push items") {
    assertEquals(interpreter.executeProgram(List("foo", "bar")), context(List("bar", "foo")))
  }

  test("execute word") {
    assertEquals(interpreter.executeProgram(List(":push-foo")), context(List("foo")))
  }

  test("overloaded word") {
    assertEquals(interpreter.executeProgram(List(":overloaded")), context(List("one")))
  }

  test("overloaded word and some don't match") {
    assertEquals(interpreter.executeProgram(List(":overloaded2")), context(List("two")))
  }

  test("word with no matches") {
    val e = intercept[IllegalStateException] {
      interpreter.executeProgram(List(":no-match"))
    }
    val expected = "no matches for word ':no-match' with stack [], candidates: [exception]"
    assertEquals(e.getMessage, expected)
  }

  test("using unstable word fails by default") {
    val e = intercept[IllegalStateException] {
      interpreter.executeProgram(List(":unstable"))
    }
    val expected = "to use :unstable enable unstable features"
    assertEquals(e.getMessage, expected)
  }

  test("unknown word") {
    val e = intercept[IllegalStateException] {
      interpreter.executeProgram(List("foo", ":unknown"))
    }
    assertEquals(e.getMessage, "unknown word ':unknown'")
  }

  test("unknown word exposes the word and the stack it was reached with") {
    val e = intercept[UnknownWordException] {
      interpreter.executeProgram(List("foo", ":unknown"))
    }
    assertEquals(e.word, "unknown")
    assertEquals(e.stack, List("foo"))
    assert(e.isInstanceOf[InterpreterException])
  }

  test("word with no matches exposes the signatures that were tried") {
    val e = intercept[StackMismatchException] {
      interpreter.executeProgram(List(":no-match"))
    }
    assertEquals(e.word, "no-match")
    assertEquals(e.stack, Nil)
    assertEquals(e.signatures, List("exception"))
    assert(e.isInstanceOf[InterpreterException])
  }

  test("unmatched closing paren") {
    val e = intercept[IllegalStateException] {
      interpreter.executeProgram(List(")"))
    }
    assertEquals(e.getMessage, "unmatched closing parenthesis")
  }

  test("unmatched closing paren 2") {
    val e = intercept[IllegalStateException] {
      interpreter.executeProgram(List("(", ")", ")"))
    }
    assertEquals(e.getMessage, "unmatched closing parenthesis")
  }

  test("unmatched opening paren") {
    val e = intercept[IllegalStateException] {
      interpreter.executeProgram(List("("))
    }
    assertEquals(e.getMessage, "unmatched opening parenthesis")
  }

  test("list") {
    val list = List("(", "1", ")")
    assertEquals(interpreter.executeProgram(list), context(List(List("1"))))
  }

  test("nested list") {
    val list = List("(", "1", "(", ")", ")")
    assertEquals(interpreter.executeProgram(list), context(List(List("1", "(", ")"))))
  }

  test("multiple lists") {
    val list = List("(", "1", ")", "(", "2", ")")
    assertEquals(interpreter.executeProgram(list), context(List(List("2"), List("1"))))
  }

  test("debug") {
    def createContext(stack: List[Any]): Context = {
      Context(interpreter, stack, Map.empty, features = Features.UNSTABLE)
    }
    val list = List("(", "1", ")", "(", "2", ")")
    val expected = List(
      Interpreter.Step(list, createContext(Nil)),
      Interpreter.Step(list.drop(3), createContext(List(List("1")))),
      Interpreter.Step(Nil, createContext(List(List("2"), List("1"))))
    )
    assertEquals(interpreter.debug(list), expected)
  }

  test("toString") {
    assertEquals(interpreter.toString, "Interpreter(9 words)")
  }

  test("typeSummary: String") {
    assertEquals(Interpreter.typeSummary(List("foo")), "[String]")
  }

  test("typeSummary: Primitive") {
    // scala 2.x: List(42, 4.0, 42L) will coerce all the values to Double. explicit Any
    // annotation needed to get expected values.
    //
    // scala 3.x: List(42, 4.0, 42L) works as expected with no type annotation
    assertEquals(Interpreter.typeSummary(List[Any](42, 42.0, 42L)), "[Long,Double,Integer]")
    assertEquals(Interpreter.typeSummary(42 :: 42.0 :: 42L :: Nil), "[Long,Double,Integer]")
  }

  test("typeSummary: List.empty") {
    assertEquals(Interpreter.typeSummary(List(List.empty)), "[List]")
  }

  test("typeSummary: List(a, b)") {
    assertEquals(Interpreter.typeSummary(List(List("a", "b"))), "[List]")
  }

  test("typeSummary: a :: b :: Nil") {
    assertEquals(Interpreter.typeSummary(List("a" :: "b" :: Nil)), "[List]")
  }

  //
  // splitAndTrim
  //

  test("splitAndTrim should split by comma") {
    val actual = Interpreter.splitAndTrim("a,b,c")
    assertEquals(actual, List("a", "b", "c"))
  }

  test("splitAndTrim should trim whitespace") {
    val actual = Interpreter.splitAndTrim("  a\n,\t\nb ,c")
    assertEquals(actual, List("a", "b", "c"))
  }

  test("splitAndTrim should ignore empty strings") {
    val actual = Interpreter.splitAndTrim(", ,\t,\n\n,")
    assertEquals(actual, Nil)
  }

  test("splitAndTrim with escaped whitespace") {
    val space = Interpreter.escape(" ")
    val nl = Interpreter.escape("\n")
    val tab = Interpreter.escape("\t")
    val escaped = s"$space${space}a$nl,$nl${tab}b$space,c"
    val actual = Interpreter.splitAndTrim(escaped)
    assertEquals(actual, List(s"$space${space}a$nl", s"$nl${tab}b$space", "c"))
    // escape/unescape are true inverses (issue #1926): the escaped separators keep each
    // multi-character value as a single token, and unescape recovers the intended value.
    assertEquals(actual.map(t => Interpreter.unescape(t)), List("  a\n", "\n\tb ", "c"))
  }

  test("splitAndTrim with escaped comma") {
    val comma = Interpreter.escape(",")
    val escaped = s"a${comma}b${comma}c,d"
    val actual = Interpreter.splitAndTrim(escaped)
    assertEquals(actual, List(s"a${comma}b${comma}c", "d"))
    // escape/unescape are true inverses (issue #1926): the escaped commas keep "a,b,c" as a
    // single token, and unescape recovers the intended value.
    assertEquals(actual.map(t => Interpreter.unescape(t)), List("a,b,c", "d"))
  }

  test("splitAndTrim with comments") {
    val actual = Interpreter.splitAndTrim("a,/* comment */b,:eq")
    assertEquals(actual, List("a", "b", ":eq"))
  }

  //
  // escape with smart space handling
  //

  test("escape: space in middle") {
    val input = "foo bar"
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "foo bar")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: leading space") {
    val input = " foo"
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "\\u0020foo")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: trailing space") {
    val input = "foo "
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "foo\\u0020")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: leading and trailing spaces") {
    val input = " foo bar "
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "\\u0020foo bar\\u0020")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: multiple leading and trailing spaces") {
    val input = "\n\t  foo  bar  "
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "\\u000a\\u0009\\u0020\\u0020foo  bar\\u0020\\u0020")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: only spaces") {
    val input = "   "
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "\\u0020\\u0020\\u0020")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: control chars at edges") {
    // Not whitespace for Java, but removed by String.trim
    val input = "\u0001foo\u0002"
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "\\u0001foo\\u0002")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: control chars in middle are kept") {
    val input = "foo\u0001bar"
    assertEquals(Interpreter.escape(input), input)
  }

  test("escape: unicode space at edges") {
    // Not removed by String.trim, but still escaped at the edges so it is easy to see
    val input = "\u3000foo\u3000"
    assertEquals(Interpreter.escape(input), "\\u3000foo\\u3000")
  }

  test("escape: round trip through execute") {
    val values = List(
      "\u0001a",
      "a\u0001",
      "\u0000",
      "\u001f a \u0002",
      "\u3000a\u3000",
      " a ",
      "\na\t",
      "a\u0001b"
    )
    values.foreach { v =>
      val expr = s"${Interpreter.escape(v)},b"
      assertEquals(interpreter.execute(expr).stack, List("b", v), expr)
    }
  }

  test("escape: tabs and newlines still escaped") {
    val input = "foo\tbar\nbaz"
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "foo\\u0009bar\\u000abaz")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: comment start in value") {
    val input = "http:/*"
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "http\\u003a\\u002f*")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: comment start in middle of value") {
    val input = "a/*b"
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "a\\u002f*b")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: comment end in value") {
    val input = "a*/b"
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "a*\\u002fb")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: comment start and end share slash") {
    val input = "a/*/b"
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "a\\u002f*\\u002fb")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: slash not adjacent to star is unchanged") {
    assertEquals(Interpreter.escape("/api/users"), "/api/users")
  }

  test("escape: toString with comment delimiters is parseable") {
    val values = List("*/", "/*", "a*/b", "/api.*/users", "*/*", "/*/", "**//**", "*", "/")
    values.foreach { v =>
      val str = Interpreter.toString(v, "b")
      val tokens = Interpreter.tokenize(str)
      assertEquals(tokens.size, 2, s"[$v] => [$str]")
      assertEquals(Interpreter(Nil).execute(str).stack, List("b", v), s"[$v] => [$str]")
    }
  }

  test("escape: value containing a literal unicode escape round-trips (#1926)") {
    // The value literally contains backslash-u-0041 (six chars), NOT the character 'A'.
    // (Built via concatenation so the Scala source itself does not contain a \\uXXXX sequence.)
    // escape must escape the backslash that begins the \\uXXXX run so unescape does not decode
    // it back to 'A'; escape and unescape are true inverses.
    val input = "\\" + "u0041"
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, "\\" + "u005cu0041")
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: backslash not beginning a unicode escape stays readable (#1926)") {
    // A regex-style backslash (\\d) must not be escaped: only a backslash that begins a
    // \\uXXXX run needs escaping for the round-trip, so common expressions stay readable.
    val input = "\\" + "d+"
    val escaped = Interpreter.escape(input)
    assertEquals(escaped, input)
    assertEquals(Interpreter.unescape(escaped), input)
  }

  test("escape: incomplete or non-hex unicode escape stays literal (#1926)") {
    // A backslash followed by `u` but not a full four-hex run is not something unescape would
    // decode, so escape must leave it untouched and the value round-trips unchanged. This locks
    // the beginsUnicodeEscape guard, including the sign-prefixed forms that Integer.parseInt
    // would otherwise accept (`\\u-fff` used to throw on unescape), keeping the two exact
    // inverses.
    val cases = List("\\" + "u041", "\\" + "u041x", "\\" + "u+fff", "\\" + "u-fff")
    cases.foreach { input =>
      val escaped = Interpreter.escape(input)
      assertEquals(escaped, input)
      assertEquals(Interpreter.unescape(escaped), input)
    }
  }

  //
  // stripComments
  //

  test("stripComments: no comment") {
    assertEquals(Interpreter.stripComments("a,b,:eq"), "a,b,:eq")
  }

  test("stripComments: empty string") {
    assertEquals(Interpreter.stripComments(""), "")
  }

  test("stripComments: comment at start") {
    assertEquals(Interpreter.stripComments("/* comment */a,b,:eq"), "a,b,:eq")
  }

  test("stripComments: comment at end") {
    assertEquals(Interpreter.stripComments("a,b,:eq/* comment */"), "a,b,:eq")
  }

  test("stripComments: comment in middle") {
    assertEquals(Interpreter.stripComments("a,b/* comment */,:eq"), "a,b,:eq")
  }

  test("stripComments: entire string is comment") {
    assertEquals(Interpreter.stripComments("/* everything */"), "")
  }

  test("stripComments: multiple comments") {
    assertEquals(Interpreter.stripComments("a/* c1 */,b/* c2 */,:eq"), "a,b,:eq")
  }

  test("stripComments: nested comments") {
    assertEquals(Interpreter.stripComments("a/* outer /* inner */ still */,b"), "a,b")
  }

  test("stripComments: deeply nested comments") {
    assertEquals(Interpreter.stripComments("a/* l1 /* l2 /* l3 */ l2 */ l1 */b"), "ab")
  }

  test("stripComments: unclosed comment throws") {
    val e = intercept[IllegalStateException] {
      Interpreter.stripComments("a,b/* unclosed")
    }
    assertEquals(e.getMessage, "unclosed comment")
  }

  test("stripComments: unmatched comment close throws") {
    val e = intercept[IllegalStateException] {
      Interpreter.stripComments("a,b*/ unclosed")
    }
    assertEquals(e.getMessage, "unmatched comment close")
  }

  test("stripComments: nested comments with unmatched close") {
    val e = intercept[IllegalStateException] {
      Interpreter.stripComments("a/* outer /* inner */ */ still */,b")
    }
    assertEquals(e.getMessage, "unmatched comment close")
  }

  test("stripComments: comment symbol in regex") {
    intercept[IllegalStateException] {
      Interpreter.stripComments("url,http:/*,:re")
    }
    assertEquals(Interpreter.stripComments("url,http:\\u002f*,:re"), "url,http:\\u002f*,:re")
  }

  test("stripComments: comment with asterisks") {
    assertEquals(Interpreter.stripComments("a/** stars **/b"), "ab")
  }

  test("stripComments: comment with slashes inside") {
    assertEquals(Interpreter.stripComments("a/* a/b/c */b"), "ab")
  }

  test("stripComments: adjacent comments") {
    assertEquals(Interpreter.stripComments("a/* c1 *//* c2 */b"), "ab")
  }

  test("stripComments: only opening delimiter throws") {
    val e = intercept[IllegalStateException] {
      Interpreter.stripComments("abc/*")
    }
    assertEquals(e.getMessage, "unclosed comment")
  }

  test("stripComments: closing delimiter without opening throws") {
    val e = intercept[IllegalStateException] {
      Interpreter.stripComments("a*/b")
    }
    assertEquals(e.getMessage, "unmatched comment close")
  }

  test("stripComments: closing delimiter before a comment throws") {
    // The text before the first comment is checked too
    val e = intercept[IllegalStateException] {
      Interpreter.stripComments("a*/b,/*c*/")
    }
    assertEquals(e.getMessage, "unmatched comment close")
  }

  test("stripComments: closing delimiter after a comment throws") {
    val e = intercept[IllegalStateException] {
      Interpreter.stripComments("/*c*/,a*/b")
    }
    assertEquals(e.getMessage, "unmatched comment close")
  }

  test("stripComments: same errors as tokenize") {
    val exprs = List(
      "a,b",
      "a/*c*/b",
      "a*/b",
      "a*/b,/*c*/",
      "/*c*/,a*/b",
      "*/*",
      "/*/",
      "a/*b",
      "/* /* */",
      "/**/*/"
    )
    exprs.foreach { expr =>
      val strip = scala.util.Try(Interpreter.stripComments(expr)).failed.toOption.map(_.getMessage)
      val tokens = scala.util.Try(Interpreter.tokenize(expr)).failed.toOption.map(_.getMessage)
      assertEquals(strip, tokens, expr)
    }
  }
}

object InterpreterSuite {

  case object PushFoo extends Word {

    override def name: String = "push-foo"

    override def matches(stack: List[Any]): Boolean = true

    override def execute(context: Context): Context = context.copy(stack = "foo" :: context.stack)

    override def summary: String = ""

    override def signature: String = "* -- * foo"

    override def examples: List[String] = Nil
  }

  case class Overloaded(name: String, value: String, matches: Boolean) extends Word {

    override def matches(stack: List[Any]): Boolean = matches

    override def execute(context: Context): Context = context.copy(stack = value :: context.stack)

    override def summary: String = ""

    override def signature: String = if (matches) "* -- * v" else "exception"

    override def examples: List[String] = Nil
  }

  case object Unstable extends Word {

    override def name: String = "unstable"

    override def matches(stack: List[Any]): Boolean = true

    override def execute(context: Context): Context = {
      context.copy(stack = "unstable" :: context.stack)
    }

    override def summary: String = ""

    override def signature: String = "* -- * unstable"

    override def examples: List[String] = Nil

    override def isStable: Boolean = false
  }
}
