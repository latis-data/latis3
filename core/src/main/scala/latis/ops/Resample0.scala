package latis.ops

import scala.annotation.unused

import cats.data.Validated
import cats.data.ValidatedNel
import cats.effect.IO
import cats.syntax.all.*
import fs2.*

import latis.data.*
import latis.model.*
import latis.model.NumericType
import latis.time.Time
import latis.util.*

/**
 * Operation to resample a dataset onto a set of domain values.
 *
 * Resampling will be applied to the Function (potentially nested) with
 * the target domain variable. The given interpolation strategy will be
 * used to create (or reuse) a sample for each of the given domain values.
 * Values outside the coverage will not be used (i.e. no extrapolation).
 * The model does not change.
 *
 * This requires that the model is simply nested. The Function to be resampled
 * must be one-dimensional. Note that curry could be used to ensure that.
 *
 * This assumes that the values are numeric and ordered, ascending or descending,
 * as defined for the target domain variable.
 */
class Resample0(
  id: Identifier,
  values: List[String],
  interp: Interpolation
) extends StreamOperation {
  //TODO: use DomainSet, SortedSet? need model
  //TODO: use this pattern for nested functions in other ops, Evaluation ...

  //def makeSample()

  /** Handle outer Function effect-fully. Recurse into model as needed. */
  def pipe(model: DataType): Pipe[IO, Sample, Sample] = {
    model match {
      // Outer Function will be processed effect-fully
      case f @ Function(s: Scalar, _) if (s.id == id) => _pipe[IO](f)
      // Apply to nested Functions
      case Function(_, rt) => _.map {
        case Sample(d, rd) => Sample(d, nested(rt, rd))
      }
      // Apply to Tuple that contains the target Function
      case t: Tuple => _.map {
        case Sample(d, rd) => Sample(d, nested(t, rd))
      }
      case _: Scalar => throw LatisException("BUG: Invalid model")
    }
  }

  /**
   * Resample target Function while streaming samples.
   *
   * Outer Function samples will be processed effect-fully (F = IO).
   * Nested Functions must be memoized (F = Pure).
   */
  private def _pipe[F[_]](model: Function): Pipe[F, Sample, Sample] = stream => {
    // Get the target domain variable
    val domainVar: Scalar = model match {
      case Function(domain: Scalar, _) => domain
      case _ => throw LatisException("BUG: Invalid domain variable")
    }

    // Recursively output samples for the given domain values.
    def go(values: List[Datum], prev: Sample, rest: Stream[F, Sample]): Pull[F, Sample, Unit] = {
      if (values.isEmpty) Pull.done //no more samples needed
      else rest.pull.uncons1.flatMap {
        case Some((curr, tail)) =>
          val d  = domainVar.valueAsDouble(values.head)
          val d0 = domainVar.valueAsDouble(prev.domain.head) //assumes valid 1D sample
          val d1 = domainVar.valueAsDouble(curr.domain.head) //assumes valid 1D sample

          // Matches lower sample, output sample, drop value, recurse with same samples
          if (d == d0) Pull.output1(prev) >>
            go(values.tail, prev, Stream.emit(curr) ++ tail)
          // Matches upper sample, output sample, drop value, recurse with next samples
          else if (d == d1) Pull.output1(curr) >>
            go(values.tail, curr, tail)
          // Before lower sample, no output, drop value, recurse with same samples
          else if (domainVar.ascending == (d < d0))
            go(values.tail, prev, Stream.emit(curr) ++ tail)
          // After upper sample, no output, keep value, recurse with next samples
          else if (domainVar.ascending == (d > d1)) go(values, curr, tail)
          // Between samples, interpolate, output, drop value, recurse with same samples
          else if ((domainVar.ascending == (d > d0)) && (domainVar.ascending == (d < d1))) {
            val sample0 = interp.interpolate(model, List(prev, curr), values.head)
              //TODO: modify sample for resample vs near vs eval
              
              .fold(throw _, identity) //bug or invalid sample
            val sample = mungeSample(values.head, sample0)
            Pull.output1(sample) >> go(values.tail, sample, Stream.emit(curr) ++ tail)
          }
          else throw (LatisException("Invalid data for resampling")) //e.g. NaN
        case None =>
          Pull.done // No more samples, ignore remaining domain values
      }
    }

    // Start processing samples
    if (domainVar.isInstanceOf[Index]) {
      // Index variable is just a placeholder, akin to array indices
      val indices = values.traverse(_.toLongOption).get //else bug
      stream.zipWithIndex.filter { (_, i) =>
        // Filter samples based on index
        indices.contains(i)
      }.map(_._1)
    } else {
      // Parse string values into domain data
      val datums = values.traverse(domainVar.convertValue)
        .fold(throw _, identity) //else bug, should be validated
      // Start recursion with new domain values and dataset samples
      stream.pull.uncons1.flatMap {
        case Some((first, tail)) => go(datums, first, tail)
        case None => Pull.done
      }.stream
    }
  }

  //TODO: abstract interface?
  //  parent of resample, nearest, eval
  def mungeSample(@unused data: Datum, sample: Sample): Sample = {
    //resample: sample
    //nearest: replace domain with data
    //eval: replace domain with no data
    sample
  }
  
  /** Recursively apply to nested Functions */
  private def nested(model: DataType, data: RangeData): RangeData = {
    (model, data) match {
      // Resample Function with target domain
      case (f @ Function(s: Scalar, _), RangeData(mf: MemoizedFunction)) if (s.id == id) =>
        val samples = Stream.emits(mf.sampleSeq).through(_pipe(f)).toList
        RangeData(SeqFunction(samples))
      // Recurse into nested Functions
      case (Function(_, range), RangeData(mf: MemoizedFunction)) =>
        val samples = mf.sampleSeq.map {
          /*
          //TODO: near (d from data sample) and eval (no d) differ here only?
          //  only place we make a sample? and in pipe
          //  but need different d
          // how are we getting new d here? already recursed beyond it?
          //   can be any d
          // * f matches mf in sample domain, not the sample itself
          // * interp makes new sample, in _pipe, would need to munge domain value
               other samples made here have nested stuff
           */
          case Sample(d, rdata) => Sample(d, nested(range, rdata))
        }
        RangeData(SeqFunction(samples))
      // Recurse into Tuple
      case (Tuple(ts*), RangeData(ds*)) =>
        // Flatten nested tuples, for now
        val datas = ts.zip(ds).flatMap {
          case (f: Function, mf: MemoizedFunction) =>
            nested(f, RangeData(mf))
          case (_, d) => RangeData(d)
        }
        RangeData(datas)
      case _ => throw LatisException("BUG: Invalid nesting")
    }
  }

  // Model does not change other than binWidth being removed from the target scalar.
  // Note that we could set a new binWidth from a LinearSet.
  override def applyToModel(model: DataType): Either[LatisException, DataType] = {
    //TODO: validate when operations are applied
    validate(model).toEither.leftMap { exs =>
      val msg = exs.map(_.message).toList
        .mkString("Invalid Resample:\n  ", "\n  ", "\n")
      LatisException(msg)
    }.map { _ => model.map { //traverse model and update target variable metadata
      case s: Scalar if (s.id == id) =>
        Scalar.fromMetadata(s.metadata - "binWidth").fold(throw _, identity)
      case dt => dt
    }}
  }

//==== Validation ====//

  // Make sure this Operation is applicable for a Dataset with the given model
  def validate(model: DataType): ValidatedNel[LatisException, Resample0] = {

    // Target variable must exist in the Dataset
    val variableExists: ValidatedNel[LatisException, Unit] = {
      Validated.condNel(
        model.findVariable(id).nonEmpty,
        (),
        LatisException(s"Resampling variable not found: ${id.asString}")
      )
    }

    // Target variable must be in a domain position
    val variableInDomain: ValidatedNel[LatisException, Unit] = {
      val indexOrDomain =
        model.findVariable(id).exists(_.isInstanceOf[Index]) ||
        model.findPath(id).exists(_.last.isInstanceOf[DomainPosition])
      Validated.condNel(
        indexOrDomain,
        (),
        LatisException(s"Resampling variable not in a domain position")
      )
    }

    // Target variable must not be in a Tuple
    val oneDimensional: ValidatedNel[LatisException, Unit] = {
      // Recursively looks for the target Scalar in a Tuple
      def varInTuple(model: DataType): Boolean = model match {
        case s: Scalar => false
        case Tuple(es*) =>
          val inTuple = es.exists {
            case s: Scalar => s.id == id
            case _ => false
          }
          inTuple || es.map(varInTuple).exists(identity)
        case Function(domain, range) =>
          varInTuple(domain) || varInTuple(range)
      }

      if (varInTuple(model)) {
        val msg = s"Resampled Function must be one-dimensional"
        LatisException(msg).invalidNel
      } else ().validNel
    }

    // Target variable type must be conducive to resampling.
    // Interpolation that does math (e.g. linear, nearest)
    // requires a numeric domain variable. Floor and No interpolation
    // can be used for any domain type (will have an ordering).
    val validType: ValidatedNel[LatisException, Unit] = {
      val valid = model.findVariable(id) match {
        case Some(_: Index) =>
          // Can't interpolate index Function
          interp.isInstanceOf[NoInterpolation]
        case Some(t: Time) =>
          t.valueType.isInstanceOf[NumericType] ||
          t.valueType.isInstanceOf[StringValueType.type] //converted to epoch ms
        case Some(s: Scalar) =>
          s.valueType.isInstanceOf[NumericType] ||
          interp.isInstanceOf[NoInterpolation] ||
          interp.isInstanceOf[FloorInterpolation]
        case _ => false
      }
      Validated.condNel(
        valid,
        (),
        LatisException("Invalid variable type for resampling")
      )
    }

    // Short-circuit if a validation fails
    variableExists
      .andThen(_ => variableInDomain)
      .andThen(_ => oneDimensional)
      .andThen(_ => validType)
      .andThen(_ => this.validNel)
  }

}

object Resample0 {

  def builder: OperationBuilder = (args: List[String]) => fromArgs(args)

  //TODO: allow set-like notation to support list, linear set ...: [], {}
  def fromArgs(args: List[String]): Either[LatisException, Resample0] = args match {
    case id +: values :+ interp => for {
      id     <- Identifier.fromString(id).toRight(LatisException("Invalid identifier"))
      interp <- Interpolation.fromName(interp)
    } yield Resample0(id, values, interp)
    case _ =>
      val msg = "Resample0 requires domain variable, new domain values, and interpolation"
      LatisException(msg).asLeft
  }

}

//==== Nearest ====//

/**
 * Builds a Resample0 operation from a variable id and single value
 * using NearestInterpolation. This is designed to support "selections"
 * of the form `w ~ 120` which represents a slice with `w` that is
 * approximately `120`. Like Resample0, this expects the target variable
 * to be the domain of a one-dimensional Function. This is common for
 * spectral irradiance datasets of the form `time -> wavelength -> ...`.
 * In cases where it is modeled as a 2D Function: `(time, wavelength) -> ...`,
 * CurryRight(1) could be used to get `wavelength` into a 1D domain position.
 */
//object Nearest {
//
//  def builder: OperationBuilder = (args: List[String]) => fromArgs(args)
//
//  def fromArgs(args: List[String]): Either[LatisException, Resample0] = args match {
//    case id :: value :: Nil =>
//      Identifier.fromString(id).toRight(LatisException("Invalid identifier"))
//        .map(Resample0(_, List(value), NearestInterpolation()))
//    case _ =>
//      val msg = "Nearest requires a single variable id and value"
//      LatisException(msg).asLeft
//  }
//
//}
