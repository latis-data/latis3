package latis.dsl

import cats.parse.Parser
import cats.parse.Parser.*
import cats.parse.Rfc5234.wsp
import cats.syntax.all.*

import latis.model.*
import latis.util.LatisException
import latis.util.dap2.parser.parsers.identifier

/**
 * Defines a parser that turns a functional data model expression
 * into a DataType.
 */
object ModelParser {
  private val defaultScalarType: ValueType = IntValueType

  def parse(exp: String): Either[LatisException, DataType] =
    dataType.parseAll(exp).leftMap { s =>
      val msg = s"Failed to parse model expression: $exp. $s"
      LatisException(msg)
    }

  def unsafeParse(exp: String): DataType =
    ModelParser.parse(exp).fold(throw _, identity)

  def apply(exp: String): Either[LatisException, DataType] =
    ModelParser.parse(exp)

  // private def variable: Parser[String] =
  //   identifier.repSep(char('.')).string

  private def dataType: Parser[DataType] =
    function.backtrack | tuple.backtrack | scalar

  /** Doesn't support nested functions in the domain. */
  def function: Parser[DataType] =
    functionWithoutParens.between(char('('), char(')')).backtrack | functionWithoutParens

  /** Doesn't support nested functions in the domain. */
  private def functionWithoutParens: Parser[DataType] = for {
      d <- (tuple.backtrack | scalar) <* wsp.rep0
      _ <- string("->") <* wsp.rep0
      r <- dataType <* wsp.rep0
    } yield Function.from(d, r).fold(throw _, identity)
  
  //TODO: support functions in tuples
  def tuple: Parser[DataType] = Parser.recursive[DataType] { recurse =>
    for {
      l <- char('(') *> ((scalar.backtrack | recurse) <* wsp.rep0).repSep0(char(',') <* wsp.rep0) <* char(')')
    } yield Tuple.fromSeq(l.toList).fold(throw _, identity)
  }

  def scalar: Parser[DataType] =
    scalarWithType.backtrack | scalarWithoutType

  private def scalarWithType: Parser[DataType] = for {
    id <- identifier <* wsp.rep0
    _  <- string(":") <* wsp.rep0
    t  <- valueType <* wsp.rep0
  } yield Scalar(id, ValueType.fromName(t).fold(throw _, identity))

  private def scalarWithoutType: Parser[DataType] = for {
    id <- identifier <* wsp.rep0
  } yield Scalar(id, defaultScalarType)

  private def valueType: Parser[String] =
    ignoreCase("boolean").string |
      ignoreCase("byte").string |
      ignoreCase("char").string |
      ignoreCase("short").string |
      ignoreCase("int").string |
      ignoreCase("long").string |
      ignoreCase("float").string |
      ignoreCase("double").string |
      ignoreCase("binary").string |
      ignoreCase("string").string |
      ignoreCase("bigint").string |
      ignoreCase("bigdecimal").string
}
