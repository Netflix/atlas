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

import com.netflix.atlas.core.stacklang.ast.*
import com.netflix.atlas.core.util.Features
import com.netflix.atlas.core.util.Strings

/**
  * Interpreter for stack expressions.
  *
  * @param vocabulary
  *     Set of supported words. If multiple words have the same name, then the first one that matches
  *     with the current stack will get used.
  * @param maxStackSize
  *     Maximum number of items allowed on the stack. This is used to prevent expressions that
  *     can cause exponential stack growth using operations like `:each` and `:fcall`. The
  *     default of 1024 should be more than enough for legitimate use-cases.
  * @param maxOperations
  *     Maximum number of words and literals that may be executed for a single program. This
  *     bounds the total work rather than the recursion depth, which is what prevents nested
  *     looping operators from pegging a CPU. See [[EvalBudget]]. The token count for a program
  *     is bounded by the expression length, so only the looping operators can push it up. The
  *     default of 10000 was chosen by replaying a corpus of 1.1M production expressions: the
  *     most expensive of them needed between 200 and 500 operations, so this leaves more than
  *     an order of magnitude of headroom while keeping the worst case a couple of ms.
  */
case class Interpreter(
  vocabulary: List[Word],
  maxStackSize: Int = Interpreter.defaultMaxStackSize,
  maxOperations: Long = Interpreter.defaultMaxOperations
) {

  import com.netflix.atlas.core.stacklang.Interpreter.*

  // Map of name to word
  private val words = vocabulary.groupBy(_.name)

  @scala.annotation.tailrec
  private def executeFirstMatchingWordImpl(ws: List[Word], context: Context): Option[Context] = {
    ws match {
      case v :: vs =>
        if (v.matches(context.stack)) {
          if (!v.isStable && context.features != Features.UNSTABLE) {
            throw new IllegalStateException(s"to use :${v.name} enable unstable features")
          }
          Some(v.execute(context))
        } else {
          executeFirstMatchingWordImpl(vs, context)
        }
      case Nil =>
        None
    }
  }

  private def executeFirstMatchingWord(name: String, ws: List[Word], context: Context): Context = {
    executeFirstMatchingWordImpl(ws, context).getOrElse {
      throw new StackMismatchException(name, context.stack, ws.map(_.signature))
    }
  }

  private def executeWord(name: String, context: Context): Context = {
    words.get(name) match {
      case Some(ws) => executeFirstMatchingWord(name, ws, context)
      case None     => throw new UnknownWordException(name, context.stack)
    }
  }

  /**
    * Called with the remaining items from the program after an opening parenthesis is found. It
    * will push a list containing all items until the matching closing parenthesis. Commands inside
    * the list will not get executed.
    */
  @scala.annotation.tailrec
  private def popAndPushList(
    depth: Int,
    acc: List[Any],
    accSize: Int,
    step: Step
  ): Step = {
    if (accSize > maxStackSize) {
      throw new IllegalStateException(
        s"stack overflow: list size exceeds limit of $maxStackSize"
      )
    }
    // Charge for each token pulled into the list. `execute` only sees the opening parenthesis,
    // so without this a loop body that rebuilds a large list literal on every iteration would
    // cost a single operation while doing work proportional to the size of the list.
    step.context.budget.consume()
    step.program match {
      case "(" :: tokens =>
        popAndPushList(depth + 1, "(" :: acc, accSize + 1, step.copy(program = tokens))
      case ")" :: tokens if depth == 0 =>
        val context = step.context
        Step(tokens, context.copy(stack = acc.reverse :: context.stack))
      case ")" :: tokens if depth > 0 =>
        popAndPushList(depth - 1, ")" :: acc, accSize + 1, step.copy(program = tokens))
      case t :: tokens =>
        popAndPushList(depth, t :: acc, accSize + 1, step.copy(program = tokens))
      case Nil =>
        throw new IllegalStateException("unmatched opening parenthesis")
    }
  }

  private def nextStep(s: Step): Step = {
    val context = s.context
    s.program match {
      case token :: tokens =>
        token match {
          case "("       => popAndPushList(0, Nil, 0, Step(tokens, context))
          case ")"       => throw new IllegalStateException("unmatched closing parenthesis")
          case IsWord(t) => Step(tokens, executeWord(t, context))
          case t         => Step(tokens, context.copy(stack = unescape(t) :: context.stack))
        }
      case Nil => s
    }
  }

  @scala.annotation.tailrec
  private def execute(s: Step): Context = {
    if (s.context.callDepth > 10) {
      // Prevent infinite loops. Operations like `:each` and `:map` to traverse a list are
      // finite and will increase the depth by 1. The max call depth of 10 is arbitrary, but
      // should be more than enough for legitimate use-cases. Testing 1M actual expressions, 3
      // was the highest depth seen.
      throw new IllegalStateException(s"looping detected")
    }
    if (s.context.stackSize > maxStackSize) {
      throw new IllegalStateException(
        s"stack overflow: stack size exceeds limit of $maxStackSize"
      )
    }
    if (s.program.isEmpty) s.context
    else {
      // Bound the total work for the execution, not just the depth and stack size. Nested
      // looping operators multiply the iteration count without increasing either of those.
      s.context.budget.consume()
      execute(nextStep(s))
    }
  }

  final def executeProgram(
    program: List[Any],
    context: Context,
    unfreeze: Boolean = true
  ): Context = {
    // A call depth of zero means this is the start of a top level execution rather than a
    // nested call from a looping operator, so the budget applies to the whole execution even
    // if the caller reuses a context.
    if (context.callDepth == 0) context.budget.reset(maxOperations)
    val result = execute(Step(program, context.incrementCallDepth)).decrementCallDepth
    if (unfreeze) result.unfreeze else result
  }

  final def executeProgram(program: List[Any]): Context = {
    executeProgram(program, Context(this, Nil, Map.empty))
  }

  final def execute(
    program: String,
    vars: Map[String, Any] = Map.empty,
    features: Features = Features.STABLE
  ): Context = {
    executeProgram(splitAndTrim(program), Context(this, Nil, vars, vars, features = features))
  }

  @scala.annotation.tailrec
  private def debugImpl(steps: List[Step], s: Step): List[Step] = {
    val trace = s :: steps
    if (s.program.isEmpty) trace else debugImpl(trace, nextStep(s))
  }

  final def debug(program: List[Any], context: Context): List[Step] = {
    // This is a top level execution, so it owns the budget. The call depth is incremented for
    // the duration so that the nested `executeProgram` calls made by looping operators are not
    // treated as top level and do not reset the budget on every iteration.
    context.budget.reset(maxOperations)
    val result = debugImpl(Nil, Step(program, context.incrementCallDepth)) match {
      case s :: steps => s.copy(context = s.context.unfreeze) :: steps
      case Nil        => Nil
    }
    // The extra call depth is an implementation detail of the budget, so it is removed from
    // the steps that are handed back and rendered by the debug endpoint. A word is free to
    // return a context it built itself, which would have a depth of zero, and `Context`
    // requires a non-negative depth, so only a depth that was actually incremented is undone.
    result.reverse.map { s =>
      if (s.context.callDepth > 0) s.copy(context = s.context.decrementCallDepth) else s
    }
  }

  final def debug(program: List[Any]): List[Step] = {
    debug(program, Context(this, Nil, Map.empty, features = Features.UNSTABLE))
  }

  final def debug(program: String): List[Step] = {
    debug(splitAndTrim(program))
  }

  /**
    * Build a syntax tree for the given expression string. Unlike `execute`, this method
    * recovers from errors and continues processing, collecting diagnostics for each
    * problem encountered. The resulting tree contains position information for all tokens,
    * resolved word references, and the stack state at each point.
    */
  final def syntaxTree(
    str: String,
    vars: Map[String, Any] = Map.empty
  ): SyntaxTree = {
    val diagnostics = List.newBuilder[Diagnostic]
    // A comment that is not closed is reported rather than thrown, so the rest of the tree
    // is still available while the comment is being typed.
    val tokens = Interpreter.tokenize(
      str,
      (span, msg) => diagnostics += Diagnostic(span, msg, Severity.Error)
    )
    var stack: List[Any] = Nil
    var currentVars: Map[String, Any] = vars
    // Items moved off the stack by `:freeze`. Words don't see them, but they are put back
    // under the stack at the end, the same as `executeProgram`.
    var frozenStack: List[Any] = Nil

    // One budget for the whole analysis. The contexts below are created with a call depth of
    // one so that the nested `executeProgram` calls made by looping operators are not treated
    // as top level executions, which would restore the budget on every iteration and leave
    // this path, the one used by the language server, unbounded.
    val budget = new EvalBudget(maxOperations)

    // Placeholder values pushed in place of the outputs of a word that failed. They are tracked
    // by identity so a literal with the same text is not mistaken for one.
    val placeholders = java.util.Collections.newSetFromMap(
      new java.util.IdentityHashMap[Any, java.lang.Boolean]()
    )

    def buildNodes(ts: List[Token]): (List[SyntaxNode], List[Token]) = {
      val nodes = List.newBuilder[SyntaxNode]
      var remaining = ts
      var currentStack = stack
      var stackOverflowReported = false

      while (remaining.nonEmpty) {
        remaining.head match {
          case ct: CommentToken =>
            remaining = remaining.tail
            nodes += CommentNode(ct)
          case token: ValueToken =>
            remaining = remaining.tail
            token.value match {
              case "(" =>
                val (children, rest) = buildListChildren(remaining)
                val closeToken = rest.headOption.collect {
                  case vt: ValueToken if vt.value == ")" => vt
                }
                val value = listValue(children)
                val diag = if (closeToken.isEmpty) {
                  val d = Diagnostic(token.span, "unmatched opening parenthesis", Severity.Error)
                  diagnostics += d
                  Some(d)
                } else if (value.lengthCompare(maxStackSize) > 0) {
                  // Same limit as `popAndPushList`, which counts the flattened tokens.
                  val msg = s"stack overflow: list size exceeds limit of $maxStackSize"
                  val d = Diagnostic(token.span, msg, Severity.Error)
                  diagnostics += d
                  Some(d)
                } else None
                currentStack = value :: currentStack
                stack = currentStack
                val node = ListNode(token, children, closeToken, diag)
                nodes += node
                remaining = if (closeToken.isDefined) rest.tail else rest
              case ")" =>
                val d = Diagnostic(token.span, "unmatched closing parenthesis", Severity.Error)
                diagnostics += d
                nodes += LiteralNode(token)
              // Don't update the stack for unmatched close paren
              case v if v.startsWith(":") =>
                val name = v.substring(1)
                val stackBefore = currentStack
                words.get(name) match {
                  case None =>
                    val msg = UnknownWordException.message(name)
                    val d = Diagnostic(token.span, msg, Severity.Error)
                    diagnostics += d
                    nodes += WordNode(token, None, stackBefore, Some(d))
                  case Some(ws) =>
                    val matched = ws.find(_.matches(currentStack))
                    val ctx = Context(
                      this,
                      currentStack,
                      currentVars,
                      vars,
                      frozenStack = frozenStack,
                      features = Features.UNSTABLE,
                      callDepth = 1,
                      budget = budget
                    )
                    try {
                      val result = executeFirstMatchingWord(name, ws, ctx)
                      currentStack = result.stack
                      stack = currentStack
                      currentVars = result.variables
                      frozenStack = result.frozenStack
                      val diag = matched
                        .flatMap { w =>
                          if (!w.isStable) {
                            Some(
                              Diagnostic(token.span, s":${w.name} is unstable", Severity.Warning)
                            )
                          } else
                            w.deprecated.map { msg =>
                              Diagnostic(
                                token.span,
                                s":${w.name} is deprecated: $msg",
                                Severity.Warning
                              )
                            }
                        }
                        .map { d =>
                          diagnostics += d
                          d
                        }
                      nodes += WordNode(token, matched, stackBefore, diag)
                    } catch {
                      case e: Exception =>
                        // The word matched the stack but execution failed (e.g.
                        // :each body error). Report the error, then approximate the stack
                        // effect so later words can still be checked. A failure with an input
                        // that is a placeholder from an earlier failure is likely caused by the
                        // placeholder, so it is not reported again. For a typed word the inputs
                        // are its parameters, otherwise any item on the stack could be one.
                        // `:call` is typed, but the program it runs can use the whole stack.
                        val inputs = matched match {
                          case Some(StandardVocabulary.Call) => stackBefore
                          case Some(tw: TypedWord) => stackBefore.take(tw.parameters.length)
                          case _                   => stackBefore
                        }
                        val diag =
                          if (matched.isDefined && inputs.exists(placeholders.contains)) None
                          else {
                            val msg = Option(e.getMessage).getOrElse(e.getClass.getName)
                            val d = Diagnostic(token.span, msg, Severity.Error)
                            diagnostics += d
                            Some(d)
                          }
                        matched match {
                          case Some(tw: TypedWord) =>
                            val n = tw.parameters.length
                            currentStack = currentStack.drop(n)
                            tw.outputs.foreach { dt =>
                              val placeholder = s"<${tw.name}:${dt.name}>"
                              placeholders.add(placeholder)
                              currentStack = placeholder :: currentStack
                            }
                            stack = currentStack
                            nodes += WordNode(token, Some(tw), stackBefore, diag)
                          case Some(w) =>
                            // Non-TypedWord that matches — record as matched,
                            // leave the stack unchanged (conservative).
                            nodes += WordNode(token, Some(w), stackBefore, diag)
                          case None =>
                            nodes += WordNode(token, None, stackBefore, diag)
                        }
                    }
                }
              case v =>
                if (v.startsWith(";")) {
                  val name = v.substring(1)
                  if (words.contains(name)) {
                    val d = Diagnostic(
                      token.span,
                      s"did you mean ':$name'? (semicolon instead of colon)",
                      Severity.Warning
                    )
                    diagnostics += d
                  }
                }
                currentStack = Interpreter.unescape(v) :: currentStack
                stack = currentStack
                nodes += LiteralNode(token)
            }
            // Same limit as `execute`, reported at the token that pushed the stack over it.
            // Only the first one is reported, rather than one for every token after it. The
            // `lengthCompare` keeps the check bounded by the limit, not the stack size.
            if (!stackOverflowReported && currentStack.lengthCompare(maxStackSize) > 0) {
              stackOverflowReported = true
              val msg = s"stack overflow: stack size exceeds limit of $maxStackSize"
              diagnostics += Diagnostic(token.span, msg, Severity.Error)
            }
        }
      }
      (nodes.result(), remaining)
    }

    def buildListChildren(ts: List[Token]): (List[SyntaxNode], List[Token]) = {
      val nodes = List.newBuilder[SyntaxNode]
      var remaining = ts

      while (remaining.nonEmpty) {
        remaining.head match {
          case ct: CommentToken =>
            remaining = remaining.tail
            nodes += CommentNode(ct)
          case token: ValueToken =>
            token.value match {
              case ")" =>
                return (nodes.result(), remaining)
              case "(" =>
                remaining = remaining.tail
                val (children, rest) = buildListChildren(remaining)
                val closeToken = rest.headOption.collect {
                  case vt: ValueToken if vt.value == ")" => vt
                }
                val node = ListNode(token, children, closeToken, None)
                nodes += node
                remaining = if (closeToken.isDefined) rest.tail else rest
              case _ =>
                remaining = remaining.tail
                nodes += LiteralNode(token)
            }
        }
      }
      (nodes.result(), remaining)
    }

    // Build the value pushed for a list literal. The items are not executed, and nested lists
    // are kept as flat tokens including the parentheses, the same as `popAndPushList`.
    def listValue(children: List[SyntaxNode]): List[Any] = {
      val builder = List.newBuilder[Any]
      def add(ns: List[SyntaxNode]): Unit = ns.foreach {
        case LiteralNode(t)        => builder += t.value
        case WordNode(t, _, _, _)  => builder += t.value
        case ListNode(o, cs, c, _) =>
          builder += o.value
          add(cs)
          c.foreach(t => builder += t.value)
        case _: CommentNode => // comments are not part of the value
      }
      add(children)
      builder.result()
    }

    val (nodes, _) = buildNodes(tokens)
    SyntaxTree(str, nodes, diagnostics.result(), stack ::: frozenStack)
  }

  /**
    * Return a list of all words in the vocabulary for this interpreter that match the provided
    * stack.
    */
  final def candidates(stack: List[Any]): List[Word] = {
    vocabulary.filter(_.matches(stack))
  }

  /**
    * Return a list of overloaded variants that match. The first word in the list is what would
    * get used when executing.
    */
  final def candidates(name: String, stack: List[Any]): List[Word] = {
    words(name).filter(_.matches(stack))
  }

  /**
    * Return all words in the vocabulary with the given name, or an empty list if there is no
    * such word.
    */
  final def lookup(name: String): List[Word] = {
    words.getOrElse(name, Nil)
  }

  override def toString: String = s"Interpreter(${vocabulary.size} words)"
}

object Interpreter {

  /** Default value for `maxStackSize`, see [[Interpreter]]. */
  val defaultMaxStackSize: Int = 1024

  /** Default value for `maxOperations`, see [[Interpreter]]. */
  val defaultMaxOperations: Long = 10000L

  case class Step(program: List[Any], context: Context)

  case class WordToken(name: String)

  case object IsWord {

    def unapply(v: String): Option[String] = if (v.startsWith(":")) Some(v.substring(1)) else None
  }

  /**
    * List classes show simple names like "Nil$" and "colon$colon$" that are confusing to most
    * looking at the output. This tries to detect the list and use the simple name "List".
    */
  private def getTypeName(v: Any): String = v match {
    case _: List[?] => "List"
    case _          => v.getClass.getSimpleName
  }

  def typeSummary(stack: List[Any]): String = {
    stack.reverse.map(getTypeName).mkString("[", ",", "]")
  }

  def toString(items: Any*): String = toStringImpl(items)

  def toString(stack: List[Any]): String = toStringImpl(stack.reverse)

  private def toStringImpl(items: Seq[Any]): String = {
    val builder = new java.lang.StringBuilder()
    appendValues(builder, items)
    builder.toString
  }

  def append(builder: java.lang.StringBuilder, items: Any*): Unit = {
    appendValues(builder, items)
  }

  private def appendValues(builder: java.lang.StringBuilder, vs: Seq[Any]): Unit = {
    val it = vs.iterator
    if (it.hasNext) {
      appendValue(builder, it.next())
      while (it.hasNext) {
        builder.append(',')
        appendValue(builder, it.next())
      }
    }
  }

  private def appendValue(builder: java.lang.StringBuilder, value: Any): Unit = {
    value match {
      case vs: Seq[?]   => appendSeq(builder, vs)
      case v: String    => escape(builder, v)
      case v: WordToken => builder.append(v.name)
      case v: StackItem => v.append(builder)
      case v            => builder.append(v)
    }
  }

  private def appendSeq(builder: java.lang.StringBuilder, vs: Seq[Any]): Unit = {
    builder.append('(')
    vs.foreach { v =>
      builder.append(',')
      appendValue(builder, v)
    }
    builder.append(",)")
  }

  /**
    * Helper for efficiently splitting the input string. See StringSplit benchmark for
    * comparison with more naive approach. The string split method optimizes simple cases
    * with a single character so that it does not require compiling the regex. This method
    * uses a single character and does a simple `trim` operation to cleanup the whitespace.
    */
  def splitAndTrim(str: String): List[String] = {
    val parts = stripComments(str).split(",")
    val builder = List.newBuilder[String]
    var i = 0
    while (i < parts.length) {
      val tmp = parts(i).trim
      if (tmp.nonEmpty)
        builder += tmp
      i += 1
    }
    builder.result()
  }

  /**
    * Check if a character is special in the string.
    */
  private def isSpecial(c: Int): Boolean = {
    c == ',' || c == ':' || isEdgeWhitespace(c)
  }

  /**
    * Check if a character at the edge of a value needs to be escaped so it is not removed.
    * `splitAndTrim` uses `String.trim`, which removes all chars `<= ' '`, including control
    * chars that are not whitespace for Java. Other Java whitespace, such as Unicode spaces,
    * is not trimmed, but is escaped at the edges as well so it is easy to see.
    */
  private def isEdgeWhitespace(c: Int): Boolean = {
    c <= ' ' || Character.isWhitespace(c)
  }

  /**
    * Check if a character is special in the middle of a string, with special handling
    * for spaces. For spaces, only escape if they are at the leading or trailing edge
    * where they would be removed by trim. This makes expressions with spaces in the
    * middle more user-friendly.
    */
  private def isSpecialForMiddle(c: Int): Boolean = {
    // In the middle of the string, spaces are not special, but other characters are
    c == ',' || c == ':' || (Character.isWhitespace(c) && c != ' ')
  }

  private def indexOfNonWhitespace(str: String): Int = {
    var i = 0
    while (i < str.length) {
      if (!isEdgeWhitespace(str.charAt(i)))
        return i
      i += 1
    }
    -1
  }

  private def lastIndexOfNonWhitespace(str: String): Int = {
    var i = str.length - 1
    while (i >= 0) {
      if (!isEdgeWhitespace(str.charAt(i)))
        return i
      i -= 1
    }
    -1
  }

  /** Escape special characters in the expression. */
  def escape(str: String): String = {
    // Parenthesis only matter if they are the only part of the token for constructing
    // lists. Only escape if using as a literal in that context. For things like regex
    // escaping makes the expression much harder to read.
    val escaped = str match {
      case "(" => "\\u0028"
      case ")" => "\\u0029"
      case s   =>
        val f = indexOfNonWhitespace(s)
        val l = lastIndexOfNonWhitespace(s)
        if (f >= 0 && l >= 0) {
          val prefix = Strings.escape(s.substring(0, f), isSpecial)
          val middle = Strings.escape(s.substring(f, l + 1), isSpecialForMiddle)
          val suffix = Strings.escape(s.substring(l + 1), isSpecial)
          s"$prefix$middle$suffix"
        } else {
          Strings.escape(s, isSpecial)
        }
    }
    escapeCommentStart(escaped)
  }

  /** Escape special characters in the expression. */
  def escape(builder: java.lang.StringBuilder, str: String): Unit = {
    // Parenthesis only matter if they are the only part of the token for constructing
    // lists. Only escape if using as a literal in that context. For things like regex
    // escaping makes the expression much harder to read.
    val start = builder.length
    str match {
      case "(" => builder.append("\\u0028")
      case ")" => builder.append("\\u0029")
      case s   =>
        val f = indexOfNonWhitespace(s)
        val l = lastIndexOfNonWhitespace(s)
        if (f >= 0 && l >= 0) {
          Strings.escape(builder, s.substring(0, f), isSpecial)
          Strings.escape(builder, s.substring(f, l + 1), isSpecialForMiddle)
          Strings.escape(builder, s.substring(l + 1), isSpecial)
        } else {
          Strings.escape(builder, s, isSpecial)
        }
    }
    escapeCommentStart(builder, start)
  }

  /**
    * Escape comment start and end sequences so they are not interpreted as comment
    * delimiters. Any '/' that is adjacent to a '*' will be escaped.
    */
  private def escapeCommentStart(str: String): String = {
    if (str.indexOf('/') < 0) str
    else {
      val builder = new java.lang.StringBuilder(str)
      escapeCommentStart(builder, 0)
      builder.toString
    }
  }

  /**
    * Escape comment start and end sequences so they are not interpreted as comment
    * delimiters. Any '/' that is adjacent to a '*' will be escaped. Only the portion of
    * the builder after `start` will be modified.
    */
  private def escapeCommentStart(builder: java.lang.StringBuilder, start: Int): Unit = {
    var i = start
    while (i < builder.length) {
      if (builder.charAt(i) == '/' && isCommentDelimiter(builder, start, i)) {
        builder.replace(i, i + 1, "\\u002f")
        i += 6 // skip past the escape sequence
      } else {
        i += 1
      }
    }
  }

  /** Check if the '/' at position `i` is part of a comment start or end sequence. */
  private def isCommentDelimiter(builder: java.lang.StringBuilder, start: Int, i: Int): Boolean = {
    (i + 1 < builder.length && builder.charAt(i + 1) == '*') ||
    (i > start && builder.charAt(i - 1) == '*')
  }

  /** Unescape unicode characters in the expression. */
  def unescape(str: String): String = {
    Strings.unescape(str)
  }

  /** Unescape unicode characters in the expression. */
  def unescape(value: Any): Any = value match {
    case s: String => Strings.unescape(s)
    case v         => v
  }

  /**
    * Split the input string on commas and trim whitespace, returning tokens with their
    * character positions in the original string. Comments are returned as `CommentToken`
    * and regular values as `ValueToken`. When a comment is embedded inside a value
    * (e.g., `:d&#47;*c*&#47;up`), the value fragments are tracked in the `spans` list
    * so that each fragment can be highlighted independently.
    */
  def tokenize(str: String): List[Token] = {
    tokenize(str, (_, msg) => throw new IllegalStateException(msg))
  }

  /**
    * Same as `tokenize(String)`, but problems with comments are passed to `onError` with the
    * span of the delimiter. If it returns, then a comment that is not closed runs to the end of
    * the string and a closing delimiter without an opening one is treated as part of a value.
    */
  private[stacklang] def tokenize(str: String, onError: (Span, String) => Unit): List[Token] = {
    val n = str.length
    val result = List.newBuilder[Token]

    // First pass: find comma positions that are outside comments
    val commaPositions = List.newBuilder[Int]
    var depth = 0
    var commentStart = -1
    var i = 0
    while (i < n) {
      val c = str.charAt(i)
      if (c == '/' && i + 1 < n && str.charAt(i + 1) == '*') {
        if (depth == 0) commentStart = i
        depth += 1
        i += 2
      } else if (c == '*' && i + 1 < n && str.charAt(i + 1) == '/') {
        if (depth == 0)
          onError(Span(i, i + 2), "unmatched comment close")
        else
          depth -= 1
        i += 2
      } else {
        if (c == ',' && depth == 0)
          commaPositions += i
        i += 1
      }
    }
    if (depth > 0)
      onError(Span(commentStart, commentStart + 2), "unclosed comment")

    // Second pass: process each comma-delimited segment. This walks the list of positions
    // rather than indexing it, which would take time proportional to the number of segments
    // for each one.
    var segStart = 0
    commaPositions.result().foreach { comma =>
      emitSegmentTokens(str, segStart, comma, result)
      segStart = comma + 1
    }
    emitSegmentTokens(str, segStart, n, result)

    result.result()
  }

  /**
    * Process a single comma-delimited segment, emitting `CommentToken`s and at most one
    * `ValueToken`. The value token's text is the concatenation of all non-comment fragments,
    * trimmed at the ends the same way as `splitAndTrim`. Its `spans` list tracks the position
    * of each fragment for highlighting, without whitespace at the edges of the fragment, so a
    * span never includes a line break next to a comment.
    */
  private def emitSegmentTokens(
    str: String,
    segStart: Int,
    segEnd: Int,
    result: collection.mutable.Builder[Token, List[Token]]
  ): Unit = {
    val fragments = List.newBuilder[Span]
    val comments = List.newBuilder[CommentToken]
    var i = segStart

    while (i < segEnd) {
      val c = str.charAt(i)
      if (c == '/' && i + 1 < segEnd && str.charAt(i + 1) == '*') {
        // Parse comment
        val commentStart = i
        var depth = 1
        i += 2
        while (i < str.length && depth > 0) {
          if (str.charAt(i) == '/' && i + 1 < str.length && str.charAt(i + 1) == '*') {
            depth += 1
            i += 2
          } else if (str.charAt(i) == '*' && i + 1 < str.length && str.charAt(i + 1) == '/') {
            depth -= 1
            i += 2
          } else {
            i += 1
          }
        }
        comments += CommentToken(str.substring(commentStart, i), Span(commentStart, i))
      } else {
        // Non-comment text: collect until next comment start or segment end
        val fragStart = i
        while (
          i < segEnd && !(str.charAt(i) == '/' && i + 1 < segEnd && str.charAt(i + 1) == '*')
        ) {
          // A closing delimiter outside a comment has already been reported. Skip both chars
          // so the '/' is not seen as the start of a comment, the same as the first pass.
          if (str.charAt(i) == '*' && i + 1 < segEnd && str.charAt(i + 1) == '/') i += 2
          else i += 1
        }
        fragments += Span(fragStart, i)
      }
    }

    // Emit tokens in source order
    val trimmed = trimFragments(str, fragments.result())
    val commentList = comments.result()

    // Collect all tokens with their start positions for ordering
    val items = List.newBuilder[(Int, Token)]
    if (trimmed.nonEmpty) {
      val valueText = new java.lang.StringBuilder()
      trimmed.foreach(f => valueText.append(str, f.start, f.end))
      val spans = trimmed.flatMap(f => trimFragments(str, List(f)))
      items += (spans.head.start -> ValueToken(valueText.toString, spans))
    }
    commentList.foreach { c =>
      items += (c.span.start -> c)
    }
    items.result().sortBy(_._1).foreach { case (_, token) => result += token }
  }

  /**
    * Trim the value made up of the fragments at its ends, keeping the whitespace between
    * fragments. A character is trimmed if it is `<= ' '`, the same as `String.trim`, which is
    * used by `splitAndTrim`. Fragments that are empty after trimming are dropped.
    */
  private def trimFragments(str: String, fragments: List[Span]): List[Span] = {
    def trimStart(fs: List[Span]): List[Span] = fs match {
      case f :: rest =>
        var s = f.start
        while (s < f.end && str.charAt(s) <= ' ') s += 1
        if (s == f.end) trimStart(rest) else Span(s, f.end) :: rest
      case Nil => Nil
    }
    def trimEnd(fs: List[Span]): List[Span] = fs match {
      case f :: rest =>
        var e = f.end
        while (e > f.start && str.charAt(e - 1) <= ' ') e -= 1
        if (e == f.start) trimEnd(rest) else Span(f.start, e) :: rest
      case Nil => Nil
    }
    trimEnd(trimStart(fragments).reverse).reverse
  }

  /**
    * Remove comment strings from the expression. Comments have the form `/* ... */`
    * and can be nested for example `/* outer /* /*nested*/ text */ text */`. A comment that
    * is not closed, or a closing delimiter without an opening one, is an error. The string is
    * scanned the same way as `tokenize`, so both find the same errors.
    */
  def stripComments(str: String): String = {
    if (str.indexOf("/*") < 0 && str.indexOf("*/") < 0) str else stripCommentsImpl(str)
  }

  private def stripCommentsImpl(str: String): String = {
    val n = str.length
    val builder = new java.lang.StringBuilder(n)
    var depth = 0
    var i = 0
    while (i < n) {
      val c = str.charAt(i)
      if (c == '/' && i + 1 < n && str.charAt(i + 1) == '*') {
        depth += 1
        i += 2
      } else if (c == '*' && i + 1 < n && str.charAt(i + 1) == '/') {
        if (depth == 0) {
          throw new IllegalStateException("unmatched comment close")
        }
        depth -= 1
        i += 2
      } else {
        if (depth == 0) {
          builder.append(c)
        }
        i += 1
      }
    }
    if (depth > 0) {
      throw new IllegalStateException("unclosed comment")
    }
    builder.toString
  }
}
