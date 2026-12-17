package latis.util.dap2.parser

import cats.parse.Parser
import munit.FunSuite

class ParsersSuite extends FunSuite {

  test("parse expressions to operations") {
    val testOperation = testParser(parsers.operation)(_, _)

    testOperation(
      "rename(Constantinople, Istanbul)",
      ast.Operation("rename", List("Constantinople", "Istanbul"))
    )

    testOperation(
      "curry(1)",
      ast.Operation("curry", List("1"))
    )

    testOperation(
      "pivot((1, 2), (Fe, Mg))",
      ast.Operation("pivot", List("(1,2)", "(Fe,Mg)"))
    )

    testOperation(
      "foo((1, 2), ((a, b), (c)))",
      ast.Operation("foo", List("(1,2)", "((a,b),(c))"))
    )

    testOperation(
      "formatTime(1999-01-01)",
      ast.Operation("formatTime", List("1999-01-01"))
    )

    testOperation(
      """formatTime("1999-01-01")""",
      ast.Operation("formatTime", List("\"1999-01-01\""))
    )
  }

  /**
   * Partially apply with a parser to get a function that takes the string you
   * want to parse and the thing you expect to get back
   */
  private def testParser[A](p: Parser[A])(s: String, d: A): Any = 
    val test = p.parse(s)
    test match {
      case Right((_, result)) => assertEquals(result, d)
      case Left(err) => fail(s"$err in $s")
    }
}
