package latis.ops

import munit.CatsEffectSuite

import latis.data.*
import latis.data.Data.*
import latis.dataset.MemoizedDataset
import latis.metadata.Metadata
import latis.model.*
import latis.util.Identifier.id

class NearestSuite extends CatsEffectSuite {

  private lazy val x = Scalar(id"x", DoubleValueType)
  private lazy val a = Scalar(id"a", DoubleValueType)

  // x -> a
  private lazy val function = Function.from(x, a).fold(throw _, identity)

  private lazy val functionData = {
    val samples = List(
      Sample(DomainData(0.0), RangeData(0.0)),
      Sample(DomainData(3.0), RangeData(3.0))
    )
    SampledFunction(samples)
  }

  test("nearest operation") {
    val ds = MemoizedDataset(Metadata(id"test"), function, functionData)
    val op = Nearest.fromArgs(List("x", "1")).fold(throw _, identity)
    //import latis.dsl.*
    //ds.near(id"x", 1.0).show()
    ds.withOperation(op).samples.map {
      case Sample(DomainData(Number(d)), RangeData(Number(r))) =>
        assertEquals(d, 0.0)
        assertEquals(r, 0.0)
    }.compile.drain
  }
}
