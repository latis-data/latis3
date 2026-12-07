package latis.ops

import munit.CatsEffectSuite

import latis.data.*
import latis.dataset.MemoizedDataset
import latis.metadata.Metadata
import latis.model.*
import latis.util.Identifier.id

class EvaluationSuite extends CatsEffectSuite {

  private def function = Function.from(
    Scalar(id"x", DoubleValueType),
    Scalar(id"a", DoubleValueType)
  ).fold(throw _, identity)

  private def dataset1D = {
    val md = Metadata(id"test")
    val samples = List(
      Sample(DomainData(0), RangeData(0)),
      Sample(DomainData(3), RangeData(3))
    )
    new MemoizedDataset(md, function, SampledFunction(samples))
  }

  test("eval first sample without interpolation") {
    val eval = Evaluation(id"x", List("0"), NoInterpolation())
    dataset1D.withOperation(eval).samples.map {
      case Sample(DomainData(), RangeData(Integer(n))) =>
        assertEquals(n, 0L)
    }.compile.drain
  }

  test("eval with nearest") {
    val eval = Evaluation(id"x", List("2"), NearestInterpolation())
    dataset1D.withOperation(eval).samples.map {
      case Sample(DomainData(), RangeData(Number(n))) =>
        assertEquals(n, 3.0) //rounds up
    }.compile.drain
  }

  test("nested function") {
    val model = Function.from(Scalar(id"y", IntValueType), function).fold(throw _, identity)
    val f = SeqFunction(List(
      Sample(DomainData(0), RangeData(dataset1D.data))
    ))
    val ds = MemoizedDataset(Metadata(id"test"), model, f)
    val vs = List(
      "-1", //before samples, drop
      "0", //equals first
      "1", //between close to first
      "2", //between close to last
      "3", //equals last
      "4", //after last, drop
    )
    val op = Evaluation(id"x", vs, NearestInterpolation())
    //import latis.dsl.*
    //ds.withOperation(op).show() //TODO: 0 -> error
    ds.withOperation(op).samples.compile.toList.map {
      case Sample(_, RangeData(mf: MemoizedFunction)) :: Nil =>
        val rs = mf.sampleSeq.map {
          case Sample(_, RangeData(Integer(v))) => v
        }
        assertEquals(rs, List(0L, 0L, 3L, 3L))
      case _ => fail("Failed to get nested function samples")
    }
  }

}
