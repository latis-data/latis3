package latis.ops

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

/*
assume id is distinct TODO test, validate
TODO: subtype validation with core here?
  near and linear need numeric or text time
 */

/**
 * Trait for Operations that use interpolation.
 *
 * Interpolation will be applied to a Function (expected to be
 * one-dimensional, potentially nested) with the target domain variable.
 * The given interpolation strategy will be used to create (or reuse) a
 * sample for each of the given domain values. InterpOperations will be
 * applied to samples as they stream.
 */
trait InterpOperation extends StreamOperation { self =>

  def id: Identifier         //Target domain variable id
  def values: List[String]   //Domain values to interpolate onto
  def interp: Interpolation  //Interpolation strategy TODO: drop, delegate validation to subtype

  //TODO: reused? or put in Resample1, or inline since this is not the right abstraction
  /**
   * Apply the interpolation to get a Sample.
   *
   * The returned Sample will be between (inclusive) the given
   * bounding Samples (i.e. this does not support extrapolation).
   * Values outside these bounds may silently be dropped or result
   * in an exception.  //TODO: always drop outliers?
   *
   * The given Function type is expected to be one-dimensional
   * and consistent with the Samples. The Samples are expected
   * to be in the order as defined by the Function domain. The
   * value is expected to be consistent with the domain of the
   * Function.
   */
  protected[ops] def interpolate(
    function: Function,
    boundingSamples: (Sample, Sample),
    value: Datum
  ): Either[LatisException, Sample] = {
    interp.interpolate(function, boundingSamples.toList, value)
  }

  /** Handles outer Function effect-fully. Recurse into model as needed. */
  def pipe(model: DataType): Pipe[IO, Sample, Sample] = {
    model match {
      // Outer Function will be processed effect-fully
      case f@Function(s: Scalar, _) if (s.id == id) => _pipe[IO](f)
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
   * Resamples target Function while streaming samples.
   *
   * Outer Function samples will be processed effect-fully (F = IO).
   * Nested Functions must be memoized (F = Pure).
   */
  private def _pipe[F[_]](function: Function): Pipe[F, Sample, Sample] = stream => {
    // Get the target domain variable
    val domainVar: Scalar = function.domain match {
      case s: Scalar => s
      case _ => throw LatisException("Interpolated Function must be 1D")
    }
    val order = domainVar.ordering

    // Recursively output samples for the given domain values.
    def go(
      values: List[Datum],
      prev: Sample,
      rest: Stream[F, Sample]
    ): Pull[F, Sample, Unit] = {
      if (values.isEmpty) Pull.done //no more samples needed
      else rest.pull.uncons1.flatMap {
        case Some((curr, tail)) =>
          val d  = values.head
          val d0 = prev.domain.head //TODO: will be empty with sample back from eval!!
          val d1 = curr.domain.head

          // Before lower sample, no output, drop value, recurse with same samples
          if (order.lt(d, d0))
            go(values.tail, prev, Stream.emit(curr) ++ tail)
          // After upper sample, no output, keep value, recurse with next samples
          else if (order.gt(d, d1)) go(values, curr, tail)
          //Between samples (inclusive),
          // interpolate, output, drop value, recurse with same samples
          else if (order.gteq(d, d0) && order.lteq(d, d1)) {
            val sample = interpolate(function, (prev, curr), values.head)
              .fold(throw _, identity) //TODO: fail gracefully?
    /*
    TODO!!: sample domain will be empty from eval interp
      nearest also won't have expected value?
      used to have d == d0 that output prev
      need to munge sample elsewhere
        range values should be the sample
        another pipe?
      but nearest needs to know nearest of bounding samples!
        too late for pipe
        munge when doing output? 
          !but still need nearest domain value!
          ***abstract interp but put diff sample back in queue?
            will nearest work putting interped sample back in queue? 
              ?d nearest prev, inf loop? but next value, tests pass
              would putting eq case back in help?
    */
            outputSample(sample) >> go(values.tail, sample, Stream.emit(curr) ++ tail)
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

  private[ops] def outputSample[F[_]](sample: Sample): Pull[F, Sample, Unit] = 
    Pull.output1(sample)
  
  /** Recursively apply to nested Functions */
  private def nested(model: DataType, data: RangeData): RangeData = {
    (model, data) match {
      // Resample Function with target domain
      case (f @ Function(s: Scalar, _), RangeData(mf: MemoizedFunction))
        if (s.id == id) =>
          val samples = Stream.emits(mf.sampleSeq).through(_pipe(f)).toList
          RangeData(SeqFunction(samples))
      // Recurse into nested Functions
      case (Function(_, range), RangeData(mf: MemoizedFunction)) =>
        val samples = mf.sampleSeq.map { s =>
          Sample(s.domain, nested(range, s.range))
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
    }.map { _ =>
      model.map { //traverse model and update target variable metadata
        case s: Scalar if (s.id == id) =>
          Scalar.fromMetadata(s.metadata - "binWidth").fold(throw _, identity)
        case dt => dt
      }
    }
  }

  //==== Validation ====//

  // Make sure this Operation is applicable for a Dataset with the given model
  def validate(model: DataType): ValidatedNel[LatisException, InterpOperation] = {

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
      .andThen(_ => self.validNel)
  }

}
