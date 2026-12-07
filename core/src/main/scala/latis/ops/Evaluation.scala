package latis.ops

import cats.syntax.all.*
import fs2.*

import latis.data.*
import latis.model.*
import latis.util.*

/**
 * Operation to evaluate a Function with a set of domain values.
 *
 * Resampling will be applied using the given interpolation and 
 * the domain will be dropped, resulting in the range of the Function.
 */
class Evaluation(
  val id: Identifier,
  val values: List[String],
  val interp: Interpolation
) extends InterpOperation {

  /** Removes domain value from sample */
  override def outputSample[F[_]](sample: Sample): Pull[F, Sample, Unit] =
    Pull.output1(Sample(DomainData(), sample.range))

  /** Removes domain from evaluated Function */
  override def applyToModel(model: DataType): Either[LatisException, DataType] = {
    model.map { //traverse model and replace resampled Function with range
      case f @ Function(s: Scalar, range) if (s.id == id) => range
      case dt => dt
    }.asRight
  }
}


object Evaluation {

  def builder: OperationBuilder = (args: List[String]) => fromArgs(args)

  //TODO: allow set-like notation to support list, linear set ...: [], {}
  def fromArgs(args: List[String]): Either[LatisException, Evaluation] = args match {
    case id +: values :+ interp => for {
      id     <- Identifier.fromString(id).toRight(LatisException("Invalid identifier"))
      interp <- Interpolation.fromName(interp)
    } yield Evaluation(id, values, interp)
    case _ =>
      val msg = "Evaluation requires domain variable, new domain values, and interpolation"
      LatisException(msg).asLeft
  }
}
