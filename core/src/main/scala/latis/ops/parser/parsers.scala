package latis.ops.parser

// import atto.Parser
import cats.parse.Parser

object parsers {

  def scalarArg: Parser[String] = latis.util.dap2.parser.parsers.scalarArg

}
