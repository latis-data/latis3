package latis.util.dap2.parser

import cats.data.NonEmptyList
import cats.parse.Parser
import cats.parse.Parser0
import cats.parse.Parser.*
import cats.parse.Rfc5234.alpha
import cats.parse.Rfc5234.digit
import cats.parse.Rfc5234.wsp
import cats.parse.strings.Json

import latis.util.Identifier

import ast.*

object parsers {

  /*
   * A note about "|" and "oneOf":
   *
   * The order of parsers combined by "|" or "oneOf" is important.
   * The resulting parser will stop parsing after the first success.
   *
   * For instance, imagine we want to parse one of ">" or ">=". If ">"
   * appears first, the parser will never reach ">=" because ">" will
   * succeed.
   */

  def subexpression: Parser[CExpr] = selection.backtrack | operation

  def projection: Parser[CExpr] =
    (identifier <* wsp.rep0).repSep(char(',') <* wsp.rep0).map(xs => Projection(xs.toList))

  def selectionOp: Parser[SelectionOp] = oneOf(
    List(
      Parser.string("~").as(Tilde),
      Parser.string(">=").as(GtEq),
      Parser.string("<=").as(LtEq),
      Parser.string("==").as(EqEq),
      Parser.string("=~").as(EqTilde),
      Parser.string("!=~").as(NeEqTilde),
      Parser.string("!=").as(NeEq),
      Parser.string(">").as(Gt),
      Parser.string("<").as(Lt),
      Parser.string("=").as(Eq)
    )
  )

  def selection: Parser[CExpr] = for {
    name  <- identifier <* wsp.rep0
    op    <- selectionOp <* wsp.rep0
    value <- anyChar.rep.string
  } yield Selection(name, op, value)

  def operation: Parser[CExpr] = for {
    name  <- identifier
    argsP <- args.between(char('('), char(')'))
  } yield Operation(name.asString, argsP)

  def args: Parser0[List[String]] = 
    (arg.between(wsp.rep0, wsp.rep0)).repSep0(char(',').between(wsp.rep0, wsp.rep0))

  def arg: Parser[String] = Parser.recursive[String] { recurse =>
    val listArg: Parser[String] = for {
      l <- char('(') *> ((recurse <* wsp.rep0).repSep0(char(',') <* wsp.rep0)) <* char(')')
    } yield "(" + l.mkString(",") + ")"

    scalarArg | listArg
  }

  def scalarArg: Parser[String] =
    time.backtrack | number.backtrack | stringLit | variable
  
  def variable: Parser[String] = identifier.repSep(char('.')).string

  def identifier: Parser[Identifier] = for {
    init <- alpha | charIn('_')
    rest <- (alpha | digit | charIn('_', '.')).rep0.map(_.toList) // TODO: remove '.' after Identifier refactor
    name  = (init :: rest).mkString
    id   <- Identifier.fromString(name)
      .fold(failWith[Identifier](s"Invalid identifier: $name"))(pure(_))
  } yield id

  def stringLit: Parser[String] = for {
    lit <- Json.delimited.parser
  } yield "\"" + lit + "\""

  def sign: Parser[String] = charIn('+', '-').string

  def integer: Parser[String] = for {
    s <- sign.?.with1
    n <- digit.rep.string
  } yield s.getOrElse("") + n

  def decimal: Parser[String] = {
    // A decimal variant for which the fractional part is optional.
    val n1: Parser[String] = for {
      int  <- digit.rep.string
      dec  <- charIn('.')
      frac <- digit.rep0.string
    } yield int + dec + frac

    // A decimal variant for which the integral part is optional.
    val n2: Parser[String] = for {
      int  <- digit.rep0.string.with1
      dec  <- charIn('.')
      frac <- digit.rep.string
    } yield int + dec + frac

    for {
      s <- sign.?.with1
      n <- n1.backtrack | n2
    } yield s.getOrElse("") + n
  }

  def scientific: Parser[String] = for {
    significand <- decimal.backtrack | integer
    e           <- charIn('e', 'E')
    exponent    <- integer
  } yield significand + e + exponent

  def number: Parser[String] = scientific.backtrack | decimal.backtrack | integer

  def time: Parser[String] = {
    def stringN(n: Int, p: Parser[Char]): Parser[String] = 
      p.repExactlyAs[NonEmptyList[Char]](n).string

    val timeP: Parser[String] = for {
      _ <- char('T')
      h <- stringN(2, digit) <* char(':')
      m <- stringN(2, digit) <* char(':')
      s <- stringN(2, digit)
    } yield "T" + List(h, m, s).mkString(":")

    for {
      y <- stringN(4, digit) <* char('-')
      m <- stringN(2, digit) <* char('-')
      d <- stringN(2, digit)
      t <- timeP.?
    } yield List(y, m, d).mkString("-") + t.getOrElse("")
  }
}
