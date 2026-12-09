package latis.util.dap2.parser

import cats.parse.Parser
import cats.syntax.all.*

import ast.*
import parsers.*

/**
 * Module for parsing DAP 2 constraint expressions.
 *
 * This replicates what was done in LaTiS 2 rather than strictly
 * follow the DAP 2 specification.
 */
object ConstraintParser {

  /**
   * Parse a DAP 2 constraint expression into a sequence of LaTiS
   * operations.
   *
   * @param expr non-URL-encoded DAP 2 constraint expression
   */
  def parse(expr: String): Either[String, ConstraintExpression] = {
    val firstSexprP: Parser[CExpr] = subexpression.backtrack | projection
    val restSexprP: Parser[CExpr] = subexpression

    expr.dropWhile(_ === '&').split("&").toList.filter(_.nonEmpty) match {
      case Nil       => 
        Right(ConstraintExpression(Nil))
      case x :: Nil  =>
        firstSexprP
          .parse(x)
          .map((_, c) => ConstraintExpression(List(c)))
          .leftMap(_ => x)
      case x :: rest => 
        val expr = for {
          first <- firstSexprP.parse(x).map((_, c) => c)
          other <- rest.traverse(restSexprP.parse(_).map((_, c) => c))
        } yield ConstraintExpression(first :: other)
        expr.leftMap(_ => x)
    }
  }
}
