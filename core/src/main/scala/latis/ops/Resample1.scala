package latis.ops

import cats.syntax.all.*

import latis.util.*

/**
 * Operation to resample a dataset onto a set of domain values.
 *
 * Resampling will be applied to the Function (potentially nested) with
 * the target domain variable. The given interpolation strategy will be
 * used to create (or reuse) a sample for each of the given domain values.
 * Values outside the coverage will not be used (i.e. no extrapolation).
 * This uses the default behavior of the InterpOperation.
 * 
 * The model does not change other that dropping the binWidth if present.
 *
 */
class Resample1(
  val id: Identifier,
  val values: List[String],
  val interp: Interpolation
) extends InterpOperation


object Resample1 {

  def builder: OperationBuilder = (args: List[String]) => fromArgs(args)

  //TODO: allow set-like notation to support list, linear set ...: [], {}
  def fromArgs(args: List[String]): Either[LatisException, Resample1] = args match {
    case id +: values :+ interp => for {
      id     <- Identifier.fromString(id).toRight(LatisException("Invalid identifier"))
      interp <- Interpolation.fromName(interp)
    } yield Resample1(id, values, interp)
    case _ =>
      val msg = "Resample1 requires domain variable, new domain values, and interpolation"
      LatisException(msg).asLeft
  }
}
