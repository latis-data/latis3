package latis.ops

import munit.CatsEffectSuite

import latis.data.*
import latis.dataset.MemoizedDataset
import latis.dsl.*
import latis.metadata.Metadata
import latis.model.*
import latis.time.Time
import latis.util.Identifier.*

class MaxGapSuite extends CatsEffectSuite {

  private val md = Metadata(id"test")
  private val model = ModelParser.parse("x -> y").fold(throw _, identity)

  private def makeDataset(data: (Int, Int) *) = {
    val samples = data.map { (d, r) =>
      Sample(DomainData(d), RangeData(r))
    }
    new MemoizedDataset(md, model, SampledFunction(samples))
  }

  test("insert single sample for small gap") {
    val ds = makeDataset(
      (0, 0),
      (3, 3)
    )
    val mg = MaxGap.fromArgs(List("2", "floor"))
      .fold(_ => fail("Failed to make MaxGap"), identity)
    val samples = ds.withOperation(mg).samples.compile.toList
    samples.assertEquals(
      List(
        Sample(DomainData(0), RangeData(0)),
        Sample(DomainData(2), RangeData(0)), //range from previous sample
        Sample(DomainData(3), RangeData(3))
      )
    )
  }

  test("insert single sample with nearest interpolation") {
    val ds = makeDataset(
      (0, 0),
      (3, 3)
    )
    val mg = MaxGap.fromArgs(List("2", "near"))
      .fold(_ => fail("Failed to make MaxGap"), identity)
    val samples = ds.withOperation(mg).samples.compile.toList
    samples.assertEquals(
      List(
        Sample(DomainData(0), RangeData(0)),
        Sample(DomainData(2), RangeData(3)), //range from nearest sample
        Sample(DomainData(3), RangeData(3))
      )
    )
  }

  test("insert multiple samples for large gap") {
    val ds = makeDataset(
      (0, 0),
      (5, 5)
    )
    val mg = MaxGap.fromArgs(List("2", "floor"))
      .fold(_ => fail("Failed to make MaxGap"), identity)
    val samples = ds.withOperation(mg).samples.compile.toList
    samples.assertEquals(
      List(
        Sample(DomainData(0), RangeData(0)),
        Sample(DomainData(2), RangeData(0)),
        Sample(DomainData(4), RangeData(0)),
        Sample(DomainData(5), RangeData(5))
      )
    )
  }

  test("don't insert if gap equals max") {
    val ds = makeDataset(
      (0, 0),
      (2, 2)
    )
    val mg = MaxGap.fromArgs(List("2", "floor"))
      .fold(_ => fail("Failed to make MaxGap"), identity)
    val samples = ds.withOperation(mg).samples.compile.toList
    samples.assertEquals(
      List(
        Sample(DomainData(0), RangeData(0)),
        Sample(DomainData(2), RangeData(2))
      )
    )
  }

  test("text time") {
    val a = Scalar(id"a", DoubleValueType)
    val t = Time.fromMetadata(
      Metadata(
        "id" -> "t",
        "type" -> "string",
        "units" -> "yyyy-MM-dd"
      )
    ).fold(throw _, identity)
    val func = Function.from(t, a).fold(throw _, identity)
    val samples = List(
      Sample(DomainData("1970-01-01"), RangeData(1.0)),
      Sample(DomainData("1970-01-03"), RangeData(3.0))
    )
    val ds = MemoizedDataset(Metadata(id"test"), func, SeqFunction(samples))
    val mg = MaxGap.fromArgs(List("86400000", "linear"))
      .fold(_ => fail("Failed to make MaxGap"), identity)
    ds.withOperation(mg).samples.compile.toList.assertEquals(
      List(
        Sample(DomainData("1970-01-01"), RangeData(1.0)),
        Sample(DomainData("1970-01-02"), RangeData(2.0)),
        Sample(DomainData("1970-01-03"), RangeData(3.0))
      )
    )
  }
}
