package latis.ops

import fs2.Stream
import munit.CatsEffectSuite

import latis.data.*
import latis.data.Data.*
import latis.dataset.MemoizedDataset
import latis.dataset.TappedDataset
import latis.metadata.Metadata
import latis.model.*
import latis.time.Time
import latis.util.Identifier.id

class ResampleSuite extends CatsEffectSuite {

  private lazy val x = Scalar(id"x", DoubleValueType)
  private lazy val y = Scalar(id"y", DoubleValueType)
  private lazy val z = Scalar(id"z", DoubleValueType)
  private lazy val a = Scalar(id"a", DoubleValueType)
  private lazy val textTime = Time.fromMetadata(Metadata(
    "id" -> "t",
    "type" -> "string",
    "units" -> "yyyy-MM-dd"
  )).fold(throw _, identity)
  private lazy val numericTime = Time.fromMetadata(Metadata(
    "id" -> "t",
    "type" -> "long",
    "units" -> "seconds since 2000-01-01"
  )).fold(throw _, identity)

  // x -> a
  private lazy val function =
    Function.from(x, a).fold(throw _, identity)
  // y -> x -> a
  private lazy val nested =
    Function.from(y, function).fold(throw _, identity)
  // (y, x -> a)
  private lazy val funcInTuple =
    Tuple.fromElements(y, function).fold(throw _, identity)
  // z -> (y, x -> a)
  private lazy val nestedFuncInTuple =
    Function.from(z, funcInTuple).fold(throw _, identity)

  private lazy val functionData = {
    val samples = List(
      Sample(DomainData(0.0), RangeData(0.0)),
      Sample(DomainData(3.0), RangeData(3.0))
    )
    SampledFunction(samples)
  }

  test("nearest") {
    val ds = MemoizedDataset(Metadata(id"test"), function, functionData)
    val vs = List(
      "-1", //before samples, drop
      "0",  //equals first
      "1",  //between close to first
      "2",  //between close to last
      "3",  //equals last
      "4",  //after last, drop
    )
    val op = Resample1(id"x", vs, NearestInterpolation())
    val samples = ds.withOperation(op).samples.compile.toList
    samples.assertEquals(
      List(
        Sample(DomainData(0.0), RangeData(0.0)),
        Sample(DomainData(1.0), RangeData(0.0)),
        Sample(DomainData(2.0), RangeData(3.0)),
        Sample(DomainData(3.0), RangeData(3.0))
      )
    )
  }

  test("nested function") {
    val f = SeqFunction(List(
      Sample(DomainData(0), RangeData(functionData))
    ))
    val ds = MemoizedDataset(Metadata(id"test"), nested, f)
    val vs = List(
      "-1", //before samples, drop
      "0",  //equals first
      "1",  //between close to first
      "2",  //between close to last
      "3",  //equals last
      "4",  //after last, drop
    )
    val op = Resample1(id"x", vs, NearestInterpolation())
    val samples = ds.withOperation(op).samples.compile.toList.map {
      case Sample(_, RangeData(mf: MemoizedFunction)) :: Nil =>
        mf.sampleSeq
      case _ => fail("Failed to get nested function samples")
    }
    samples.assertEquals(
      List(
        Sample(DomainData(0.0), RangeData(0.0)),
        Sample(DomainData(1.0), RangeData(0.0)),
        Sample(DomainData(2.0), RangeData(3.0)),
        Sample(DomainData(3.0), RangeData(3.0))
      )
    )
  }

  test("linear interpolate multiple values between samples") {
    val ds = MemoizedDataset(Metadata(id"test"), function, functionData)
    val op = Resample1(id"x", List("1", "2"), LinearInterpolation())
    val samples = ds.withOperation(op).samples.compile.toList
    samples.assertEquals(
      List(
        Sample(DomainData(1.0), RangeData(1.0)),
        Sample(DomainData(2.0), RangeData(2.0))
      )
    )
  }

  test("function in tuple") {
    val t = TupleData(DoubleValue(1), functionData)
    val samples = Stream.emit(Sample(DomainData(), RangeData(t)))
    val op = Resample1(id"x", List("2"), NearestInterpolation())
    samples.through(op.pipe(funcInTuple)).compile.toList.map {
      _.head match {
        case Sample(DomainData(), RangeData(ds*)) =>
          assertEquals(ds.head, DoubleValue(1.0))
          ds(1) match {
            case mf: MemoizedFunction => mf.sampleSeq.map {
              case Sample(DomainData(Number(d)), RangeData(Number(r))) =>
                assertEquals(d, 2.0)
                assertEquals(r, 3.0)
            }
            case _ => fail("oops")
          }
      }
    }
  }

  test("nested function in tuple") {
    val t = TupleData(DoubleValue(8), functionData)
    val mf = SeqFunction(Sample(DomainData(9.0), RangeData(t)))
    val ds = MemoizedDataset(Metadata(id"test"), nestedFuncInTuple, mf)
    val op = Resample1(id"x", List("2"), NearestInterpolation())
    ds.withOperation(op).samples.map {
      case Sample(DomainData(Number(z)), RangeData(ds*)) =>
        assertEquals(z, 9.0)
        assertEquals(ds.head.asInstanceOf[DoubleValue].value, 8.0)
        ds(1).asInstanceOf[MemoizedFunction].sampleSeq.head match {
          case Sample(DomainData(Number(d)), RangeData(Number(r))) =>
            assertEquals(d, 2.0)
            assertEquals(r, 3.0)
        }
    }.compile.drain
  }

  test("index domain") {
    val model = Function.from(Index(id"i"), a).fold(throw _, identity)
    val samples = Stream.emits(List(
      Sample(DomainData(), RangeData(1.0)),
      Sample(DomainData(), RangeData(2.0)),
      Sample(DomainData(), RangeData(3.0))
    ))
    val ds = TappedDataset(Metadata(id"test"), model, StreamFunction(samples))
    val op = Resample1(id"i", List("1"), NoInterpolation())
    ds.withOperation(op).samples.map {
      case Sample(_, RangeData(Number(d))) => assertEquals(d, 2.0)
    }.compile.drain
  }

  test("text time domain") {
    val model = Function.from(textTime, a).fold(throw _, identity)
    val samples = Stream.emits(List(
      Sample(DomainData("1970-01-01"), RangeData(1.0)),
      Sample(DomainData("1970-01-10"), RangeData(2.0))
    ))
    val ds = TappedDataset(Metadata(id"test"), model, StreamFunction(samples))
    val op = Resample1(id"t", List("1970-01-09"), NearestInterpolation())
    ds.withOperation(op).samples.map {
      case Sample(DomainData(Text(t)), RangeData(Number(d))) =>
        assertEquals(t, "1970-01-09")
        assertEquals(d, 2.0)
    }.compile.drain
  }

  test("numeric time with ISO values") {
    val model = Function.from(numericTime, a).fold(throw _, identity)
    val samples = Stream.emits(
      List(
        Sample(DomainData(0L), RangeData(1.0)),
        Sample(DomainData(86401L), RangeData(2.0))
      )
    )
    val ds = TappedDataset(Metadata(id"test"), model, StreamFunction(samples))
    val op = Resample1(id"t", List("2000-01-02"), NearestInterpolation())
    ds.withOperation(op).samples.compile.last.map {
      case Some(Sample(DomainData(Integer(t)), RangeData(Number(d)))) =>
        assertEquals(t, 86400L)
        assertEquals(d, 2.0)
      case _ => fail("Failed to resample numeric time with ISO values")
    }
  }

  //==== Validation ====//

  test("validate missing variable") {
    val op = Resample1(id"foo", List("1.0"), NearestInterpolation())
    assert(op.validate(function).isInvalid)
  }

  test("validate variable in domain") {
    val op = Resample1(id"a", List("1.0"), NearestInterpolation())
    assert(op.validate(function).isInvalid)
  }

  test("validate one-dimensional") {
    val tuple = Tuple.fromElements(x, y).fold(throw _, identity)
    val model = Function.from(tuple, a).fold(throw _, identity)
    val op = Resample1(id"x", List("1.0"), NearestInterpolation())
    assert(op.validate(model).isInvalid)
  }

  test("invalid variable type for numeric interpolation") {
    val s = Scalar(id"s", StringValueType)
    val model = Function.from(s, a).fold(throw _, identity)
    val op = Resample1(id"s", List("foo"), NearestInterpolation())
    assert(op.validate(model).isInvalid)
  }

  test("valid variable type for non-numeric interpolation") {
    val s = Scalar(id"s", StringValueType)
    val model = Function.from(s, a).fold(throw _, identity)
    val op = Resample1(id"s", List("foo"), FloorInterpolation())
    assert(op.validate(model).isValid)
  }

  test("can't resample a lone scalar") {
    val op = Resample1(id"x", List("1.0"), NearestInterpolation())
    assert(op.validate(x).isInvalid)
  }

}
