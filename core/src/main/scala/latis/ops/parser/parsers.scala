package latis.ops.parser

import cats.parse.Parser

object parsers {

  def scalarArg: Parser[String] = latis.util.dap2.parser.parsers.scalarArg

}
