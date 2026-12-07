package latis.ops

import cats.syntax.all.*

import latis.data.*
import latis.model.*
import latis.ops.Interpolation.*
import latis.time.Time
import latis.util.*

/**
 * Trait for interpolation algorithms.
 *
 * Given a list of Samples, returns a single Sample based on
 * the given domain value.
 *
 * This expects a 1D domain with a value type that is consistent
 * with the domain Scalar. The samples are expected to be
 * consistent with the Function type.
 */
sealed trait Interpolation {

  /** Can this interpolation strategy work for the given domain variable */
  def validDomainType(scalar: Scalar): Boolean

  /** Interpolates within the given samples for the given domain value */
  def interpolate(
    function: Function,
    samples: List[Sample],
    value: Datum
  ): Either[LatisException, Sample]

}

object Interpolation {

  /**
   * Constructs an Interpolation by its (case-insensitive) name.
   *
   * Supported interpolation strategies:
   *  - `floor`: Returns the "lowest" of the bounding Samples
   *  - `linear`: Computes a linear interpolation between the bounding Samples
   *  - `near/nearest`: Returns the nearest of the bounding Samples
   *  - `none`: No interpolation will be done, Sample must match
   */
  def fromName(name: String): Either[LatisException, Interpolation] =
    name.toLowerCase match {
      case "floor" => FloorInterpolation().asRight
      case "linear" => LinearInterpolation().asRight
      case "near" | "nearest" => NearestInterpolation().asRight
      case "none" => NoInterpolation().asRight
      case s => LatisException(s"Unsupported interpolation type: $s").asLeft
    }

  //---- Utility Methods ----//

  /** Extracts the domain Scalar assuming a 1D, non-Index Function. */
  def getDomainVar(function: Function): Either[LatisException, Scalar] =
    function.domain match {
      case scalar: Scalar if (! scalar.isInstanceOf[Index]) =>
        scalar.asRight
      case _ =>
        LatisException("Interpolation expects a 1D non-index domain").asLeft
    }

  /** Extracts the domain data from an assumed arity-1 Sample as a Datum */
  def getDomainData(sample: Sample): Either[LatisException, Datum] =
    sample match {
      case Sample((d: Datum) :: Nil, _) => d.asRight
      case _ =>
        LatisException("Interpolation expects a 1D non-index domain").asLeft
    }
}

//==== No Interpolation (equality only) ====//

/** Returns a Sample only if its domain value is equivalent */
case class NoInterpolation() extends Interpolation {

  // Does not interpolate, can handle a Function with any domain type
  override def validDomainType(scalar: Scalar): Boolean = true

  override def interpolate(
    function: Function,
    samples: List[Sample],
    value: Datum
  ): Either[LatisException, Sample] = {
    for {
      domainVar <- getDomainVar(function)
      ordering   = domainVar.ordering
      before    <- samples.filterA { sample =>
        getDomainData(sample).map(ordering.lteq(_, value))
      }
      last      <- before.lastOption.toRight {
        LatisException("Interpolation cannot extrapolate")
      }
      sample    <- getDomainData(last).flatMap { n =>
        if (ordering.equiv(n, value)) last.asRight
        else LatisException("NoInterpolation will not interpolate").asLeft
      }
    } yield sample
  }
}

//==== Floor (round down) Interpolation ====//

/** Returns the Sample that would immediately precede or equal the given domain value */
case class FloorInterpolation() extends Interpolation {
  //TODO: error if no greater sample? essentially extrapolation

  // Uses only ordering, can interpolate a Function with any domain type
  override def validDomainType(scalar: Scalar): Boolean = true

  override def interpolate(
    function: Function,
    samples: List[Sample],
    value: Datum
  ): Either[LatisException, Sample] = {
    for {
      domainVar <- getDomainVar(function)
      ordering   = domainVar.ordering
      before    <- samples.filterA { sample =>
        getDomainData(sample).map(ordering.lteq(_, value))
      }
      last      <- before.lastOption.toRight {
        LatisException("Interpolation cannot extrapolate")
      }
    } yield Sample(DomainData(value), last.range)
  }
}

//==== Nearest Neighbor Interpolation ====//

/**
 * Returns the Sample closest to the given domain value,
 * rounding up if equidistant.
 */
case class NearestInterpolation() extends Interpolation {

  // Computes differences, domain type must be numeric or text time
  override def validDomainType(scalar: Scalar): Boolean = scalar match {
    case t: Time => t.valueType.isInstanceOf[NumericType] ||
                    t.valueType.isInstanceOf[StringValueType.type]
    case _       => scalar.valueType.isInstanceOf[NumericType]
  }

  override def interpolate(
    function: Function,
    samples: List[Sample],
    value: Datum
  ): Either[LatisException, Sample] = {
    for {
      domainVar <- getDomainVar(function)
      ordering = domainVar.ordering
      before <- samples.filterA { sample =>
        getDomainData(sample).map(ordering.lteq(_, value))
      }
      after <- samples.filterA { sample =>
        getDomainData(sample).map(ordering.gt(_, value))
      }
      s1 <- before.lastOption
        .toRight(LatisException("Interpolation cannot extrapolate"))
      s2 <- after.headOption match {
        case Some(s) => s.asRight
        case None => getDomainData(s1).flatMap { d =>
          // If no samples greater than, see if value matches last sample
          if (ordering.equiv(d, value)) s1.asRight
          else LatisException("Interpolation cannot extrapolate").asLeft
        }
      }
      sample <- nearest(domainVar, s1, s2, value)
    } yield {
      // Interpolation needs to use new domain value
      Sample(DomainData(value), sample.range)
    }
  }

  /** Returns the Sample with the domain value closest to the given value. */
  def nearest(domainVar: Scalar, s1: Sample, s2: Sample, value: Datum):
    Either[LatisException, Sample] = for {
    d1 <- getDomainData(s1).map(domainVar.valueAsDouble) //NaN for invalid data
    d2 <- getDomainData(s2).map(domainVar.valueAsDouble) //NaN for invalid data
    d   = domainVar.valueAsDouble(value) //NaN for invalid data
    dd1 = math.abs(d1 - d)
    dd2 = math.abs(d2 - d)
    sample <-
      if (dd1.isNaN || dd2.isNaN) LatisException("Invalid data").asLeft
      // Note: rounds up if eq, consistent with math.round
      else if (dd1 < dd2) s1.asRight
      else s2.asRight
  } yield sample
}

//==== Linear Interpolation ====//

/**
 * Interpolates the given samples for the given domain value using
 * linear interpolation between bounding samples.
 *
 * The domain is expected to be numeric or text time.
 * Range variables may be of any type, but only numeric Scalars
 * (or text time) will be interpolated. Fill data will be used
 * for other variable type, including NullData as needed.
 */
case class LinearInterpolation() extends Interpolation {

  // Domain type must be numeric or text time to support computations
  override def validDomainType(scalar: Scalar): Boolean = scalar match {
    case t: Time => t.valueType.isInstanceOf[NumericType] ||
      t.valueType.isInstanceOf[StringValueType.type]
    case _ => scalar.valueType.isInstanceOf[NumericType]
  }

  override def interpolate(
    function: Function,
    samples: List[Sample],
    value: Datum
  ): Either[LatisException, Sample] = {
    for {
      domainVar <- getDomainVar(function)
      ordering   = domainVar.ordering
      before    <- samples.filterA { sample =>
        getDomainData(sample).map(ordering.lteq(_, value))
      }
      after <- samples.filterA { sample =>
        getDomainData(sample).map(ordering.gt(_, value))
      }
      s1 <- before.lastOption.toRight(LatisException("Interpolation cannot extrapolate"))
      s2 <- after.headOption match {
        case Some(s) => s.asRight
        case None    => getDomainData(s1).flatMap { d =>
          // If no samples greater than, see if number matches last sample
          if (ordering.equiv(d, value)) s1.asRight
          else LatisException("Interpolation cannot extrapolate").asLeft
        }
      }
      d1 <- getDomainData(s1).map(domainVar.valueAsDouble) //NaN for invalid data
      d2 <- getDomainData(s2).map(domainVar.valueAsDouble) //NaN for invalid data
      sample <-
        // Don't interp if number equals domain value
        if (d1 == domainVar.valueAsDouble(value)) s1.asRight
        else if (d2 == domainVar.valueAsDouble(value)) s2.asRight
        else interp(function, s1, s2, value)
    } yield sample
  }

  private def interp(
    function: Function,
    s1: Sample,
    s2: Sample,
    value: Datum
  ): Either[LatisException, Sample] = {
    //TODO: interp between nested tuples? fill data for now
    for {
      domainVar <- getDomainVar(function)
      x1 <- getDomainData(s1).map(domainVar.valueAsDouble) //NaN for invalid data
      x2 <- getDomainData(s2).map(domainVar.valueAsDouble) //NaN for invalid data
    } yield {
      // Range variables
      val rs = function.range match {
        case Tuple(es*) => es
        case dt => List(dt)
      }
      // Compute linear interpolation of range values
      val ds = (rs, s1.range, s2.range).mapN {
        case (s: Scalar, datum1: Datum, datum2: Datum) =>
          val num = s.valueAsDouble(value)
          val d1 = s.valueAsDouble(datum1)
          val d2 = s.valueAsDouble(datum2)
          val d = (d2 - d1) * (num - x1) / (x2 - x1) + d1
          // Convert data to original type
          if (d.isNaN) s.fillData
          // Unfortunately need to go through string to get text time support
          //TODO: add Scalar/Time.convertDouble? 
          else s.convertValue(d.toString).toOption.getOrElse(s.fillData)
          //else s.valueType.convertDouble(d).getOrElse(s.fillData)
        case (dt, _, _) => dt.fillData //fill data for non-Scalar or NullData
      }
      Sample(DomainData(value), RangeData(ds))
    }
  }

}
