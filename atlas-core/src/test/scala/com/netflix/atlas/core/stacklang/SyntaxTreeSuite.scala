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

import com.netflix.atlas.core.model.StyleVocabulary
import com.netflix.atlas.core.stacklang.ast.*
import munit.FunSuite

class SyntaxTreeSuite extends FunSuite {

  private val interpreter = Interpreter(StandardVocabulary.allWords)
  private val styleInterpreter = Interpreter(StyleVocabulary.allWords)

  private def valueTokens(str: String): List[ValueToken] = {
    Interpreter.tokenize(str).collect { case vt: ValueToken => vt }
  }

  private def commentTokens(str: String): List[CommentToken] = {
    Interpreter.tokenize(str).collect { case ct: CommentToken => ct }
  }

  //
  // tokenize: basic value tokens
  //

  test("tokenize: simple tokens") {
    val tokens = valueTokens("a,b,c")
    assertEquals(tokens.map(_.value), List("a", "b", "c"))
    assertEquals(tokens.map(_.span), List(Span(0, 1), Span(2, 3), Span(4, 5)))
  }

  test("tokenize: whitespace trimming preserves position") {
    val tokens = valueTokens("  a , b , c  ")
    assertEquals(tokens.map(_.value), List("a", "b", "c"))
    assertEquals(tokens(0).span, Span(2, 3))
    assertEquals(tokens(1).span, Span(6, 7))
    assertEquals(tokens(2).span, Span(10, 11))
  }

  test("tokenize: empty segments skipped") {
    val tokens = valueTokens("a,,b,  ,c")
    assertEquals(tokens.map(_.value), List("a", "b", "c"))
  }

  test("tokenize: leading and trailing commas") {
    val tokens = valueTokens(",a,b,")
    assertEquals(tokens.map(_.value), List("a", "b"))
  }

  test("tokenize: many tokens") {
    // The time to tokenize should be proportional to the length. With a time per token that grows
    // with the number of tokens this does not finish before the timeout of the test.
    val n = 150_000
    val str = (0 until n).map(i => s"v$i").mkString(",")
    val tokens = Interpreter.tokenize(str)
    assertEquals(tokens.size, n)
    val last = tokens.last.asInstanceOf[ValueToken]
    assertEquals(last.value, s"v${n - 1}")
    assertEquals(last.span, Span(str.length - last.value.length, str.length))
    assertEquals(tokens(123456).asInstanceOf[ValueToken].value, "v123456")
  }

  test("tokenize: empty string") {
    assertEquals(Interpreter.tokenize(""), Nil)
  }

  test("tokenize: word tokens") {
    val tokens = valueTokens("a,:dup,:swap")
    assertEquals(tokens.map(_.value), List("a", ":dup", ":swap"))
    assertEquals(tokens(1).span, Span(2, 6))
    assertEquals(tokens(2).span, Span(7, 12))
  }

  test("tokenize: consistent with splitAndTrim values") {
    val exprs = List(
      "a,b,c",
      "  a , b ",
      ":dup,:swap",
      "(,a,b,)",
      ",,a,,b,,",
      // Unicode spaces are not trimmed by String.trim
      "\u3000a,b\u2003",
      "\u1680a,\u2028,b\u205f",
      // Control chars are trimmed by String.trim, but are not whitespace for Java
      "\u0001a\u0001,\u0000,b\u0002",
      // Whitespace next to an embedded comment is kept
      "a /*c*/ b",
      "a /*c*/ /*d*/ b",
      "  /*c*/ a /*d*/  ",
      " /*c*/ , a",
      "a/*c*/ ,b"
    )
    exprs.foreach { expr =>
      val tokenValues = valueTokens(expr).map(_.value)
      val splitValues = Interpreter.splitAndTrim(expr)
      assertEquals(tokenValues, splitValues, s"mismatch for: $expr")
    }
  }

  //
  // tokenize: comments
  //

  test("tokenize: standalone comment") {
    val tokens = Interpreter.tokenize("a,/* comment */,b")
    val values = tokens.collect { case vt: ValueToken => vt.value }
    val comments = tokens.collect { case ct: CommentToken => ct.text }
    assertEquals(values, List("a", "b"))
    assertEquals(comments, List("/* comment */"))
  }

  test("tokenize: comment in its own segment") {
    val tokens = Interpreter.tokenize("a,/* comment */b,:eq")
    val values = tokens.collect { case vt: ValueToken => vt.value }
    val comments = tokens.collect { case ct: CommentToken => ct.text }
    assertEquals(values, List("a", "b", ":eq"))
    assertEquals(comments, List("/* comment */"))
  }

  test("tokenize: comment embedded in value") {
    val tokens = Interpreter.tokenize("a,:d/*comment*/up")
    val values = tokens.collect { case vt: ValueToken => vt }
    assertEquals(values.size, 2)
    assertEquals(values(0).value, "a")
    assertEquals(values(1).value, ":dup")
    assertEquals(values(1).spans.size, 2) // :d and up are separate fragments
  }

  test("tokenize: whitespace next to embedded comment") {
    val values = valueTokens("x, a /*c*/ b ,y")
    assertEquals(values.map(_.value), List("x", "a  b", "y"))
    // Spans for highlighting don't include the whitespace next to the comment
    assertEquals(values(1).spans, List(Span(3, 4), Span(11, 12)))
  }

  test("tokenize: whitespace only fragments around comment are dropped") {
    val values = valueTokens("  /*c*/ a /*d*/  ")
    assertEquals(values.map(_.value), List("a"))
    assertEquals(values.head.spans, List(Span(8, 9)))
  }

  test("tokenize: whitespace between comments is kept") {
    val values = valueTokens("a /*c*/ /*d*/ b")
    assertEquals(values.map(_.value), List("a   b"))
    assertEquals(values.head.spans, List(Span(0, 1), Span(14, 15)))
  }

  test("tokenize: line break next to embedded comment") {
    val values = valueTokens(":d/*c*/\nup")
    assertEquals(values.map(_.value), List(":d\nup"))
    assertEquals(values.head.spans, List(Span(0, 2), Span(8, 10)))
  }

  test("tokenize: unicode space is not trimmed") {
    val values = valueTokens("\u3000a,b")
    assertEquals(values.map(_.value), List("\u3000a", "b"))
    assertEquals(values.head.spans, List(Span(0, 2)))
  }

  test("tokenize: control char is trimmed") {
    val values = valueTokens("\u0001a,b")
    assertEquals(values.map(_.value), List("a", "b"))
    assertEquals(values.head.spans, List(Span(1, 2)))
  }

  test("syntaxTree: trimming matches execute") {
    List("\u3000a,b", "\u0001a,b", "a /*c*/ b", "(,a /*c*/ b,)").foreach { expr =>
      assertEquals(interpreter.syntaxTree(expr).stack, interpreter.execute(expr).stack, expr)
    }
  }

  test("tokenize: comment spanning commas") {
    // a,b,:d/*,d,e,c,*/up is equivalent to a,b,:dup
    val tokens = Interpreter.tokenize("a,b,:d/*,d,e,c,*/up")
    val values = tokens.collect { case vt: ValueToken => vt.value }
    val comments = tokens.collect { case ct: CommentToken => ct.text }
    assertEquals(values, List("a", "b", ":dup"))
    assertEquals(comments, List("/*,d,e,c,*/"))
  }

  test("tokenize: comment at start of expression") {
    val tokens = Interpreter.tokenize("/* start */a,b")
    val values = tokens.collect { case vt: ValueToken => vt.value }
    assertEquals(values, List("a", "b"))
    assertEquals(commentTokens("/* start */a,b").size, 1)
  }

  test("tokenize: comment at end of expression") {
    val tokens = Interpreter.tokenize("a,b/* end */")
    val values = tokens.collect { case vt: ValueToken => vt.value }
    assertEquals(values, List("a", "b"))
  }

  test("tokenize: multiple comments in one segment") {
    val tokens = Interpreter.tokenize("/*c1*/:d/*c2*/up")
    val values = tokens.collect { case vt: ValueToken => vt }
    val comments = tokens.collect { case ct: CommentToken => ct }
    assertEquals(values.size, 1)
    assertEquals(values.head.value, ":dup")
    assertEquals(values.head.spans.size, 2)
    assertEquals(comments.size, 2)
  }

  test("tokenize: nested comments") {
    val tokens = Interpreter.tokenize("a,/* outer /* inner */ end */,b")
    val values = tokens.collect { case vt: ValueToken => vt.value }
    assertEquals(values, List("a", "b"))
  }

  test("tokenize: unclosed comment throws") {
    intercept[IllegalStateException] {
      Interpreter.tokenize("a,/* unclosed")
    }
  }

  test("tokenize: unmatched close throws") {
    intercept[IllegalStateException] {
      Interpreter.tokenize("a,*/b")
    }
  }

  private def assertCommentError(expr: String, span: Span, msg: String): SyntaxTree = {
    intercept[IllegalStateException](interpreter.execute(expr))
    val tree = interpreter.syntaxTree(expr)
    assertEquals(tree.diagnostics.map(d => d.span -> d.message), List(span -> msg))
    tree
  }

  private def assertUnclosedComment(expr: String, span: Span): SyntaxTree = {
    assertCommentError(expr, span, "unclosed comment")
  }

  private def assertUnmatchedClose(expr: String, span: Span): SyntaxTree = {
    assertCommentError(expr, span, "unmatched comment close")
  }

  test("syntaxTree: unclosed comment") {
    val tree = assertUnclosedComment("a,:dup,/*", Span(7, 9))
    assertEquals(tree.stack, List("a", "a"))
    assertEquals(tree.nodes.last, CommentNode(CommentToken("/*", Span(7, 9))))
  }

  test("syntaxTree: unclosed comment runs to end") {
    val tree = assertUnclosedComment("a,/* b,:dup", Span(2, 4))
    assertEquals(tree.stack, List("a"))
    assertEquals(tree.nodes.last, CommentNode(CommentToken("/* b,:dup", Span(2, 11))))
  }

  test("syntaxTree: unclosed nested comment") {
    val tree = assertUnclosedComment("a,/* /* b */,c", Span(2, 4))
    assertEquals(tree.stack, List("a"))
  }

  test("syntaxTree: unmatched comment close") {
    val tree = assertUnmatchedClose("a,*/,b", Span(2, 4))
    assertEquals(tree.stack, List("b", "*/", "a"))
  }

  test("syntaxTree: unmatched comment close followed by star") {
    val tree = assertUnmatchedClose("*/*,a", Span(0, 2))
    assertEquals(tree.stack, List("a", "*/*"))
  }

  test("syntaxTree: unmatched comment close in value") {
    val tree = assertUnmatchedClose("a*/b,:dup", Span(1, 3))
    assertEquals(tree.stack, List("a*/b", "a*/b"))
  }

  test("tokenize: source order preserved") {
    val tokens = Interpreter.tokenize("/*c1*/a,/*c2*/b")
    val starts = tokens.map(_.span.start)
    assertEquals(starts, starts.sorted)
  }

  //
  // syntaxTree: literals
  //

  test("syntaxTree: single literal") {
    val tree = interpreter.syntaxTree("a")
    assertEquals(tree.nodes.size, 1)
    assert(tree.nodes.head.isInstanceOf[LiteralNode])
    assertEquals(tree.diagnostics, Nil)
    assertEquals(tree.stack, List("a"))
  }

  test("syntaxTree: multiple literals") {
    val tree = interpreter.syntaxTree("a,b,c")
    assertEquals(tree.nodes.size, 3)
    assert(tree.nodes.forall(_.isInstanceOf[LiteralNode]))
    assertEquals(tree.stack, List("c", "b", "a"))
  }

  //
  // syntaxTree: words
  //

  test("syntaxTree: known word") {
    val tree = interpreter.syntaxTree("a,b,:swap")
    assertEquals(tree.nodes.size, 3)
    val wordNode = tree.nodes(2).asInstanceOf[WordNode]
    assert(wordNode.word.isDefined)
    assertEquals(wordNode.word.get.name, "swap")
    assertEquals(wordNode.stack, List("b", "a")) // stack before execution
    assertEquals(wordNode.diagnostic, None)
    assertEquals(tree.stack, List("a", "b")) // stack after swap
  }

  test("syntaxTree: word node has correct span") {
    val tree = interpreter.syntaxTree("a,b,:swap")
    val wordNode = tree.nodes(2).asInstanceOf[WordNode]
    assertEquals(wordNode.span, Span(4, 9))
  }

  //
  // syntaxTree: error recovery
  //

  test("syntaxTree: unknown word produces diagnostic and continues") {
    val tree = interpreter.syntaxTree("a,:unknown,b")
    assertEquals(tree.nodes.size, 3)
    val wordNode = tree.nodes(1).asInstanceOf[WordNode]
    assertEquals(wordNode.word, None)
    assert(wordNode.diagnostic.isDefined)
    assert(wordNode.diagnostic.get.message.contains("unknown word"))
    assertEquals(wordNode.diagnostic.get.severity, Severity.Error)
    // Processing continued: "b" was still pushed
    assertEquals(tree.stack, List("b", "a"))
    assertEquals(tree.diagnostics.size, 1)
  }

  test("syntaxTree: stack mismatch produces diagnostic and continues") {
    // :swap requires 2 items, only 1 on stack
    val tree = interpreter.syntaxTree("a,:swap,b")
    assertEquals(tree.nodes.size, 3)
    val wordNode = tree.nodes(1).asInstanceOf[WordNode]
    assert(wordNode.diagnostic.isDefined)
    assertEquals(wordNode.diagnostic.get.severity, Severity.Error)
    // Processing continued
    assertEquals(tree.stack, List("b", "a"))
    assertEquals(tree.diagnostics.size, 1)
  }

  //
  // syntaxTree: lists
  //

  test("syntaxTree: simple list") {
    val tree = interpreter.syntaxTree("(,a,b,)")
    assertEquals(tree.nodes.size, 1)
    val listNode = tree.nodes.head.asInstanceOf[ListNode]
    assert(listNode.close.isDefined)
    assertEquals(listNode.children.size, 2)
    assertEquals(listNode.diagnostic, None)
    // List should be on the stack
    assertEquals(tree.stack, List(List("a", "b")))
  }

  test("syntaxTree: unmatched opening paren") {
    val tree = interpreter.syntaxTree("(,a,b")
    assertEquals(tree.diagnostics.size, 1)
    assert(tree.diagnostics.head.message.contains("unmatched opening parenthesis"))
  }

  test("syntaxTree: unmatched closing paren") {
    val tree = interpreter.syntaxTree("a,)")
    assertEquals(tree.diagnostics.size, 1)
    assert(tree.diagnostics.head.message.contains("unmatched closing parenthesis"))
  }

  //
  // syntaxTree: round-trip consistency with execute
  //

  test("syntaxTree: final stack matches execute for valid expressions") {
    val exprs = List(
      "a,b,c",
      "a,b,:swap",
      "a,:dup",
      "a,b,:swap,:dup",
      "(,a,b,)"
    )
    exprs.foreach { expr =>
      val tree = interpreter.syntaxTree(expr)
      val ctx = interpreter.execute(expr)
      assertEquals(tree.stack, ctx.stack, s"stack mismatch for: $expr")
    }
  }

  //
  // syntaxTree: unstable words
  //

  test("syntaxTree: unstable word produces warning diagnostic") {
    val unstableWord = new Word {
      def name: String = "experimental"
      def matches(stack: List[Any]): Boolean = true
      def execute(context: Context): Context =
        context.copy(stack = "exp" :: context.stack)
      def summary: String = ""
      def signature: String = "-- exp"
      def examples: List[String] = Nil
      override def isStable: Boolean = false
    }
    val interp = Interpreter(StandardVocabulary.allWords :+ unstableWord)
    val tree = interp.syntaxTree(":experimental")
    assertEquals(tree.nodes.size, 1)
    val wordNode = tree.nodes.head.asInstanceOf[WordNode]
    assert(wordNode.word.isDefined)
    assert(wordNode.diagnostic.isDefined)
    assertEquals(wordNode.diagnostic.get.severity, Severity.Warning)
    assert(wordNode.diagnostic.get.message.contains("unstable"))
    // Word still executed successfully
    assertEquals(tree.stack, List("exp"))
    // Warning appears in tree diagnostics
    assertEquals(tree.diagnostics.size, 1)
    assertEquals(tree.diagnostics.head.severity, Severity.Warning)
  }

  //
  // syntaxTree: span accuracy
  //

  test("syntaxTree: spans point to correct substrings") {
    val expr = "abc, :dup , xyz"
    val tree = interpreter.syntaxTree(expr)
    tree.nodes.foreach { node =>
      val span = node.span
      val substr = expr.substring(span.start, span.end)
      node match {
        case LiteralNode(token)       => assertEquals(substr, token.value)
        case WordNode(token, _, _, _) => assertEquals(substr, token.value)
        case _                        =>
      }
    }
  }

  //
  // syntaxTree: comments
  //

  test("syntaxTree: comment produces CommentNode") {
    val tree = interpreter.syntaxTree("a,/* comment */,b")
    val comments = tree.nodes.collect { case c: CommentNode => c }
    assertEquals(comments.size, 1)
    assertEquals(comments.head.token.text, "/* comment */")
  }

  test("syntaxTree: comment embedded in word") {
    val tree = interpreter.syntaxTree("a,:d/*comment*/up")
    val words = tree.nodes.collect { case w: WordNode => w }
    assertEquals(words.size, 1)
    assertEquals(words.head.token.value, ":dup")
    assert(words.head.word.isDefined)
    assertEquals(words.head.word.get.name, "dup")
    assertEquals(tree.stack, List("a", "a")) // a,:dup -> a,a
  }

  test("syntaxTree: comment spanning commas") {
    val tree = interpreter.syntaxTree("a,b,:d/*,d,e,c,*/up")
    val words = tree.nodes.collect { case w: WordNode => w }
    assertEquals(words.size, 1)
    assertEquals(words.head.token.value, ":dup")
    assert(words.head.word.isDefined)
    assertEquals(tree.stack, List("b", "b", "a")) // a,b,:dup -> b,b,a
  }

  test("syntaxTree: expression with comments matches execute result") {
    val exprs = List(
      "a,/* comment */b,:swap",
      "a,b,:d/* c */up",
      "/* start */a,b,:swap/* end */"
    )
    exprs.foreach { expr =>
      val tree = interpreter.syntaxTree(expr)
      val ctx = interpreter.execute(expr)
      assertEquals(tree.stack, ctx.stack, s"stack mismatch for: $expr")
    }
  }

  //
  // syntaxTree: semicolon typo detection
  //

  test("syntaxTree: semicolon typo for known word produces warning") {
    val tree = interpreter.syntaxTree("a,b,;swap")
    val warnings = tree.diagnostics.filter(_.severity == Severity.Warning)
    assertEquals(warnings.size, 1)
    assert(warnings.head.message.contains(":swap"))
    // Still pushed as literal
    assertEquals(tree.stack, List(";swap", "b", "a"))
  }

  test("syntaxTree: semicolon with unknown name produces no warning") {
    val tree = interpreter.syntaxTree(";unknown")
    val warnings = tree.diagnostics.filter(_.severity == Severity.Warning)
    assertEquals(warnings, Nil)
    assertEquals(tree.stack, List(";unknown"))
  }

  test("syntaxTree: deprecated word produces warning") {
    val tree = styleInterpreter.syntaxTree("name,sps,:eq,:sum,(,0h,1d,1w,),:offset")
    val warnings = tree.diagnostics.filter(_.severity == Severity.Warning)
    assert(warnings.exists(_.message.contains("deprecated")))
    // Word still executes and stack is correct
    assert(tree.stack.nonEmpty)
  }

  test("syntaxTree: empty expression") {
    val tree = interpreter.syntaxTree("")
    assertEquals(tree.nodes, Nil)
    assertEquals(tree.diagnostics, Nil)
    assertEquals(tree.stack, Nil)
  }

  test("syntaxTree: nested list") {
    val tree = interpreter.syntaxTree("(,(,a,b,),c,)")
    assertEquals(tree.diagnostics, Nil)
    val listNode = tree.nodes.head.asInstanceOf[ListNode]
    // Outer list has a nested ListNode and a LiteralNode
    val innerList = listNode.children.collectFirst { case l: ListNode => l }
    assert(innerList.isDefined, "expected nested ListNode")
    assertEquals(tree.stack, List(List("(", "a", "b", ")", "c")))
  }

  private def assertSameStack(expr: String): Unit = {
    val tree = interpreter.syntaxTree(expr)
    assertEquals(tree.diagnostics, Nil)
    assertEquals(tree.stack, interpreter.execute(expr).stack)
  }

  test("syntaxTree: nested list matches execute") {
    assertSameStack("(,(,a,b,),c,)")
    assertSameStack("(,(,(,a,),),)")
    assertSameStack("(,/*c*/,(,a,),)")
  }

  test("syntaxTree: nested list passed to call") {
    assertSameStack("(,a,(,b,),),:call")
  }

  test("syntaxTree: nested list in each body") {
    assertSameStack("(,a,b,),(,(,x,),:swap,),:each")
  }

  private val small = Interpreter(StandardVocabulary.allWords, maxStackSize = 3)

  private def errors(expr: String): List[(Span, String)] = {
    small.syntaxTree(expr).diagnostics.map(d => d.span -> d.message)
  }

  test("syntaxTree: list literal at max stack size") {
    assertEquals(errors("(,a,b,c,)"), Nil)
    small.execute("(,a,b,c,)")
  }

  test("syntaxTree: list literal exceeds max stack size") {
    val msg = "stack overflow: list size exceeds limit of 3"
    assertEquals(errors("(,a,b,c,d,)"), List(Span(0, 1) -> msg))
    intercept[IllegalStateException](small.execute("(,a,b,c,d,)"))
  }

  test("syntaxTree: nested list literal exceeds max stack size") {
    // Nested parentheses count toward the size, as in execute
    val tree = small.syntaxTree("x,(,a,(,b,),)")
    val msg = "stack overflow: list size exceeds limit of 3"
    assertEquals(tree.diagnostics.map(d => d.span -> d.message), List(Span(2, 3) -> msg))
    assertEquals(tree.nodes(1).asInstanceOf[ListNode].diagnostic.map(_.message), Some(msg))
    intercept[IllegalStateException](small.execute("x,(,a,(,b,),)"))
  }

  test("syntaxTree: stack at max stack size") {
    assertEquals(errors("a,b,c"), Nil)
    small.execute("a,b,c")
  }

  test("syntaxTree: stack exceeds max stack size") {
    val msg = "stack overflow: stack size exceeds limit of 3"
    // Reported once, at the token that crossed the limit
    assertEquals(errors("a,b,c,d,e"), List(Span(6, 7) -> msg))
    intercept[IllegalStateException](small.execute("a,b,c,d,e"))
  }

  test("syntaxTree: stack exceeds max stack size from a word") {
    val msg = "stack overflow: stack size exceeds limit of 3"
    assertEquals(errors("a,b,c,:dup"), List(Span(6, 10) -> msg))
    intercept[IllegalStateException](small.execute("a,b,c,:dup"))
  }

  test("syntaxTree: stack back under max stack size") {
    // execute checks before every step, so going over the limit fails even if a later
    // word would bring the stack back under it
    val msg = "stack overflow: stack size exceeds limit of 3"
    assertEquals(errors("a,b,c,d,:drop"), List(Span(6, 7) -> msg))
    intercept[IllegalStateException](small.execute("a,b,c,d,:drop"))
  }

  private def assertWordError(expr: String, span: Span): Unit = {
    val e = intercept[Exception](interpreter.execute(expr))
    val tree = interpreter.syntaxTree(expr)
    assertEquals(tree.diagnostics.map(d => d.span -> d.message), List(span -> e.getMessage))
    val node = tree.nodes.collectFirst { case n: WordNode if n.token.span == span => n }
    assertEquals(node.flatMap(_.diagnostic).map(_.message), Some(e.getMessage))
  }

  test("syntaxTree: word error, missing variable") {
    assertWordError("k,:get", Span(2, 6))
  }

  test("syntaxTree: word error, bad index") {
    assertWordError("a,1,:pick", Span(4, 9))
  }

  test("syntaxTree: word error, bad format argument") {
    assertWordError("%d,(,x,),:format", Span(9, 16))
  }

  test("syntaxTree: word error, unknown word in call") {
    assertWordError("(,:foo,),:call", Span(9, 14))
  }

  test("syntaxTree: word error, unknown word in each") {
    assertWordError("(,a,),(,:foo,),:each", Span(15, 20))
  }

  test("syntaxTree: word error, stack keeps placeholder") {
    val tree = interpreter.syntaxTree("k,:get,b")
    assertEquals(tree.diagnostics.size, 1)
    assertEquals(tree.stack, List("b", "<get:Any>"))
  }

  test("syntaxTree: word error, not repeated for placeholder") {
    // The second :get fails on the placeholder from the first, which is not reported
    val tree = interpreter.syntaxTree("k,:get,:get")
    assertEquals(tree.diagnostics.map(_.span), List(Span(2, 6)))
  }

  test("syntaxTree: word error, literal that looks like a placeholder") {
    val tree = interpreter.syntaxTree("<get:Any>,:get")
    assertEquals(tree.diagnostics.map(_.span), List(Span(10, 14)))
  }

  test("syntaxTree: word error, not repeated for placeholder used in call") {
    // The program for :call uses the placeholder below the list
    val tree = interpreter.syntaxTree("k,:get,(,:get,),:call")
    assertEquals(tree.diagnostics.map(_.span), List(Span(2, 6)))
  }

  test("syntaxTree: word error, exception without a message") {
    val failWord = new Word {
      def name: String = "fail"
      def matches(stack: List[Any]): Boolean = true
      def execute(context: Context): Context = throw new IllegalStateException()
      def summary: String = ""
      def signature: String = "--"
      def examples: List[String] = Nil
    }
    val interp = Interpreter(StandardVocabulary.allWords :+ failWord)
    val tree = interp.syntaxTree(":fail")
    assertEquals(tree.diagnostics.map(_.message), List("java.lang.IllegalStateException"))
  }

  test("syntaxTree: word error, later errors still reported") {
    // The placeholder is on the stack, but not an input to the failing :format
    val tree = interpreter.syntaxTree("k,:get,%d,(,x,),:format")
    assertEquals(tree.diagnostics.map(_.span), List(Span(2, 6), Span(16, 23)))
  }

  test("syntaxTree: list followed by word") {
    val tree = interpreter.syntaxTree("(,a,b,),:dup")
    assertEquals(tree.diagnostics, Nil)
    assertEquals(tree.stack.size, 2) // two copies of the list
    assertEquals(tree.stack.head, tree.stack(1))
  }

  test("syntaxTree: multiple errors collected") {
    val tree = interpreter.syntaxTree(":unknown1,:unknown2")
    assertEquals(tree.diagnostics.size, 2)
    assert(tree.diagnostics.forall(_.severity == Severity.Error))
  }

  test("syntaxTree: execution error recovery does not crash") {
    // :each matches but the body (:unknown) fails at runtime. The error
    // recovery path should catch the exception and continue processing.
    val tree = interpreter.syntaxTree("(,a,b,),(,:unknown,),:each")
    // The :each word should be recorded as matched despite the failure
    val eachNode = tree.nodes.collectFirst {
      case w: WordNode if w.token.value == ":each" => w
    }
    assert(eachNode.isDefined)
    assert(eachNode.get.word.isDefined)
  }

  test("syntaxTree: set and fcall propagates variables") {
    val tree = interpreter.syntaxTree("duplicate,(,:dup,),:set,4,duplicate,:fcall")
    assertEquals(tree.diagnostics, Nil)
    assertEquals(tree.stack, List("4", "4"))
  }

  //
  // syntaxTree: freeze
  //

  private def assertSameAsExecute(expr: String): Unit = {
    val tree = interpreter.syntaxTree(expr)
    assertEquals(tree.diagnostics, Nil)
    assertEquals(tree.stack, interpreter.execute(expr).stack)
  }

  test("syntaxTree: freeze keeps frozen items in final stack") {
    assertSameAsExecute("a,b,:freeze")
    assertSameAsExecute("a,b,:freeze,c")
    assertSameAsExecute("a,:freeze,b,:freeze,c")
  }

  test("syntaxTree: words after freeze only see the unfrozen stack") {
    assertSameAsExecute("a,:freeze,b,c,:swap")
    val tree = interpreter.syntaxTree("a,:freeze,:dup")
    assertEquals(tree.diagnostics.size, 1)
    val node = tree.nodes.collectFirst { case n: WordNode if n.token.value == ":dup" => n }
    assertEquals(node.map(_.stack), Some(Nil))
  }

  test("syntaxTree: freeze resets variables") {
    // Variables set before the freeze are not visible after it
    val expr = "k,v,:set,:freeze,k,:get"
    intercept[NoSuchElementException](interpreter.execute(expr))
    val tree = interpreter.syntaxTree(expr)
    assertNotEquals(tree.stack, List("v"))
  }

  test("syntaxTree: freeze keeps initial variables") {
    val vars = Map[String, Any]("k" -> "v")
    val expr = "k,x,:set,:freeze,k,:get"
    assertEquals(interpreter.execute(expr, vars).stack, List("v"))
    val tree = interpreter.syntaxTree(expr, vars)
    assertEquals(tree.diagnostics, Nil)
    assertEquals(tree.stack, List("v"))
  }
}
