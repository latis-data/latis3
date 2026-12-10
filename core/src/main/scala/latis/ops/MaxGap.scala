package latis.ops

import cats.effect.IO
import cats.syntax.all.*
import fs2.*

import latis.data.*
import latis.model.*
import latis.util.LatisException

/**
 * Inserts Samples such that the domain values have no gap greater
 * than the given [[gapSize]], using the given Interpolation algorithm.
 * The resulting intervals will be no larger than the gap size.
 *
 * Expects a one-dimensional Function with a numeric or text time domain
 * variable, and expects the gap size is in the numeric units of that
 * variable. Text Time variables will expect gap size in epoch milliseconds.
 * This does not support nested Functions.
 */
class MaxGap private (gapSize: Double, interp: Interpolation) extends StreamOperation {
  //Note this can't be an InterpOperation since it does not use given domain values.

  def pipe(model: DataType): Pipe[IO, Sample, Sample] = stream => {

    val function: Function = model match {
      case f: Function => f
      case _ => throw LatisException("MaxGap expects a Function")
    }
    val domainVar: Scalar = Interpolation.getDomainVar(function)
      .fold(throw _, identity)

    // Define multiplier to support descending order
    val order = if (domainVar.ascending) 1.0 else -1.0

    // Loop, dropping samples that have the same target variable value.
    def go(prev: Sample, rest: Stream[IO, Sample]): Pull[IO, Sample, Unit] = {
      rest.pull.uncons1.flatMap {
        case Some((curr, tail)) =>
          //Note that an invalid sample will result in a NaN
          //  which will fail the gap test thus no sample added.
          val d0 = domainVar.valueAsDouble(getDomainData(prev))
          val d1 = domainVar.valueAsDouble(getDomainData(curr))
          if (math.abs(d1 - d0) > gapSize) {
            val d = d0 + order * gapSize
            val data = domainVar.convertDouble(d).fold(throw _, identity)
            val insert = interp.interpolate(function, List(prev, curr), data)
              .fold(throw _, identity) //invalid sample or bug
            Pull.output1(insert) >> go(insert, Stream.emit(curr) ++ tail)
          } else Pull.output1(curr) >> go(curr, tail)
        case None =>
          Pull.done
      }
    }

    // Get and emit first sample then start iterating
    stream.pull.uncons1.flatMap {
      case Some((first, tail)) =>
        Pull.output1(first) >> go(first, tail)
      case None =>
        Pull.done
    }.stream
  }

  // Get the Data object of the domain variable from a Sample
  private def getDomainData(sample: Sample): Datum = sample match {
    case Sample(d :: Nil, _) => d
    case _ => throw LatisException("MaxGap expects a 1D domain")
  }

  // Model does not change other than binWidth being removed from the domain scalar.
  override def applyToModel(model: DataType): Either[LatisException, DataType] = {
    model match {
      case Function(s: Scalar, r) =>
        Scalar.fromMetadata(s.metadata - "binWidth").flatMap { s =>
          Function.from(s, r)
        }
      case dt => dt.asRight
    }
  }
}

object MaxGap {

  def builder: OperationBuilder = (args: List[String]) => fromArgs(args)

  def fromArgs(args: List[String]): Either[LatisException, MaxGap] = args match {
    case s1 :: s2 :: Nil =>
      for {
        value  <- parseGapSize(s1)
        interp <- parseInterpolation(s2)
      } yield MaxGap(value, interp)
    case _ => LatisException("MaxGap requires a gap size and interpolation").asLeft
  }

  private def parseGapSize(s: String): Either[LatisException, Double] = {
    //TODO: support ISO 8601 duration, need model to get units right
    s.toDoubleOption.filter(_ > 0)
      .toRight(LatisException("Gap size must be a positive number"))
  }

  private def parseInterpolation(s: String): Either[LatisException, Interpolation] =
    Interpolation.fromName(s).flatMap {
      case NoInterpolation() => LatisException("MaxGap requires interpolation").asLeft
      case interp => interp.asRight
    }
}
