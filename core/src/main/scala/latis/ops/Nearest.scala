package latis.ops

import cats.syntax.all.*

import latis.data.Sample

import latis.data.*
import latis.model.*
import latis.util.Identifier
import latis.util.LatisException

/**
 * Interpolation operation to keep the nearest sample.
 *
 * As an InterpOperation, this expects the target variable
 * to be the domain of a one-dimensional Function with values, 
 * as a list of a single string, that is consistent with its type.
 *
 * This is designed to support "selections" of the form `w ~ 120` which
 * represents a slice with `w` that is approximately `120`. This is common
 * for spectral irradiance datasets of the form `t -> w -> ...`.
 * In cases where it is modeled as a 2D Function: `(t, w) -> ...`,
 * CurryRight(1) could be used to get `w` into a 1D domain position.
 *
 * Unlike Resample1 with NearestInterpolation, this will keep the
 * nearest sample in its entirety instead of on the given domain values.
 * As such, this only supports a single domain value to avoid getting 
 * samples with duplicate domain values.
 *
 * @param id Identifier of domain variable for the interpolation values
 * @param value A domain value, as a string, to be used for interpolation
 */
class Nearest(
  val id: Identifier,
  val value: String,
) extends InterpOperation {
  //TODO: consider an epsilon when the nearest really isn't very near

  override def values: List[String] = List(value)
  override val interp: NearestInterpolation = NearestInterpolation()

  /** Gets the sample nearest to the given domain value. */
  override def interpolate(
    function: Function,
    samples: (Sample, Sample),
    value: Datum
  ): Either[LatisException, Sample] = for {
    domainVar <- function.domain match {
      case s: Scalar => s.asRight
      case _ => LatisException("Interpolated Function must be 1D").asLeft
    }
    sample <- interp.nearest(domainVar, samples._1, samples._2, value)
  } yield sample

}

/** Builds a Nearest operation from a variable id and single domain value. */
object Nearest {

  def builder: OperationBuilder = (args: List[String]) => fromArgs(args)

  def fromArgs(args: List[String]): Either[LatisException, Nearest] = args match {
    case id :: value :: Nil =>
      Identifier.fromString(id).toRight(LatisException("Invalid identifier"))
        .map(Nearest(_, value))
    case _ =>
      val msg = "Nearest requires a single variable id and value"
      LatisException(msg).asLeft
  }

}
