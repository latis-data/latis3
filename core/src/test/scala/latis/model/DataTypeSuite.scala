package latis.model

import munit.FunSuite

import latis.data.*
import latis.metadata.Metadata
import latis.util.Identifier.*

class DataTypeSuite extends FunSuite {

  //TODO: property based test: generate model with "a" at random path
  //  make sure we can find it
  //  make sure we can get matching path
  //  https://www.scalatest.org/user_guide/generator_driven_property_checks

  private lazy val i = Index()
  private lazy val x = Scalar(id"x", IntValueType)
  //private lazy val y = Scalar(id"y", IntValueType)
  private lazy val z = Scalar(id"z", IntValueType)
  private lazy val a = Scalar(id"a", IntValueType)
  private lazy val b = Scalar(id"b", DoubleValueType)
  private lazy val c = Scalar(id"c", StringValueType)
  private lazy val namedTup  = Tuple.fromElements(id"t", a, b)             // t: (a, b)
    .fold(fail("failed to construct tuple", _), identity)
  //private lazy val anonTup   = Tuple.fromElements(a, b).value              // (a, b)
  private lazy val nestedTup = Tuple.fromElements(namedTup, c)             // (t: (a, b), c)
    .fold(fail("failed to construct tuple", _), identity)
  private lazy val f = Function.from(id"f", x, a)                          // f: x -> a
    .fold(fail("failed to construct function", _), identity)
  private lazy val fWithTup = Function.from(id"f", x, namedTup)            // f: x -> t: (a, b)
    .fold(fail("failed to construct function", _), identity)
  private lazy val tupWithF = Tuple.fromElements(a, fWithTup)              // (a, f: x -> t: (a, b))
    .fold(fail("failed to construct tuple", _), identity)
  private lazy val nestedF = Function.from(id"g", z, f)                    // g: z -> f: x -> a
    .fold(fail("failed to construct function", _), identity)
  private lazy val nestedFInTup = Function.from(id"g", i, tupWithF)        // g: _i -> (a, f: x -> t: (a, b))
    .fold(fail("failed to construct function", _), identity)

  test("to string") {
    assertEquals(nestedFInTup.toString, "g: _i -> (a, f: x -> t: (a, b))")
  }

  test("find tuple") {
    assert(nestedFInTup.findVariable(id"t").nonEmpty)
  }

  test("don't find") {
    assert(f.findVariable(id"nope").isEmpty)
  }

  test("find domain variable in complex nested tuple") {
    nestedFInTup.findVariable(id"x") match {
      case Some(s: Scalar) =>
        assertEquals(s.id.asString, "x")
      case _ => fail("Failed to find variable")
    }
  }

  //---- findPath ----//

  test("path to constant scalar") {
    assert(a.findPath(id"a").contains(List(RangePosition(0))))
  }

  test("path to scalar in constant tuple") {
    assert(namedTup.findPath(id"b").contains(List(RangePosition(1))))
  }

  test("path to scalar in nested tuple") {
    assert(nestedTup.findPath(id"c").contains(List(RangePosition(2))))
  }

  test("path to function in top level tuple") {
    assert(tupWithF.findPath(id"f").contains(List(RangePosition(1))))
  }

  test("no path to index") {
    assert(nestedFInTup.findVariable(id"_i").nonEmpty)
    assert(nestedFInTup.findPath(id"_i").isEmpty)
  }

  test("path to tuple") {
    // t: (a, b)
    assert(fWithTup.findPath(id"t").contains(List(RangePosition(0))))
    assert(fWithTup.findPath(id"a").contains(List(RangePosition(0))))
    assert(fWithTup.findPath(id"b").contains(List(RangePosition(1))))
  }

  test("path to nested tuple") {
    // (t: (a, b), c)
    assert(nestedTup.findPath(id"t").contains(List(RangePosition(0))))
    assert(nestedTup.findPath(id"c").contains(List(RangePosition(2))))
  }

  test("path in nested tuple with function") {
    // (z, t: (f: x -> a, b), c)
    //  0  1   1  0    0  2   3
    val model = Tuple.fromElements(id"t", f, b).flatMap {
      Tuple.fromElements(z, _, c)
    }.fold(fail("failed to construct model", _), identity)

    assert(model.findPath(id"c").contains(List(RangePosition(3))))
  }

  test("path to scalar in function domain") {
    assert(fWithTup.findPath(id"x").contains(List(DomainPosition(0))))
  }

  test("path to scalar in function range") {
    assert(fWithTup.findPath(id"b").contains(List(RangePosition(1))))
  }

  test("path to scalar in nested function") {
    assert(nestedF.findPath(id"a").contains(List(RangePosition(0),RangePosition(0))))
  }

  test("path to scalar in nested function in tuple") {
    assert(nestedFInTup.findPath(id"b").contains(List(RangePosition(1),RangePosition(1))))
  }

  //---- fillData ----//

  test("scalar fill data") {
    assert(a.fillData == NullData)
  }

  test("tuple with function fill data") {
    tupWithF.fillData match {
      case TupleData(a, f) =>
        assertEquals(a, NullData)
        assertEquals(f, NullData)
      case _ => fail("unexpected tuple")
    }
  }

  //---- exists ----//

  test("exists") {
    assert(fWithTup.exists(_.isInstanceOf[Tuple]))
  }

  test("not exists") {
    assert(! f.exists(_.isInstanceOf[Tuple]))
  }

  test("self exists") {
    assert(f.exists(_.isInstanceOf[Function]))
  }

  //---- simply nested function ---//

  test("scalar is not simply nested") {
    assert(! x.isSimplyNested)
  }

  test("tuple is not simply nested") {
    assert(! namedTup.isSimplyNested)
  }

  test("nested function is simply nested") {
    assert(nestedF.isSimplyNested)
  }

  test("complex nested function is not simply nested") {
    assert(! nestedFInTup.isSimplyNested)
  }

  //---- complexity ----//

  test("scalar is not complex") {
    assert(! x.isComplex)
  }

  test("nested tuple is not complex") {
    assert(! nestedTup.isComplex)
  }

  test("tuple with function is complex") {
    assert(tupWithF.isComplex)
  }

  test("simply nested function is not complex") {
    assert(! nestedF.isComplex)
  }

  test("complex nested function is complex") {
    assert(nestedFInTup.isComplex)
  }

  //---- missing ----//

  private lazy val nonNullableScalar = Scalar(id"nns", IntValueType)
  private lazy val scalarWithFill    = Scalar.fromMetadata(Metadata("id" -> "swf", "type" -> "int", "fillValue" -> "-1"))
    .fold(fail("failed to construct scalar", _), identity)
  private lazy val scalarWithMissing = Scalar.fromMetadata(Metadata("id" -> "swm", "type" -> "int", "missingValue" -> "-9"))
    .fold(fail("failed to construct scalar", _), identity)
  private lazy val tuple: Tuple = Tuple.fromElements(
    scalarWithMissing,
    scalarWithFill
  ).fold(fail("failed to construct tuple", _), identity)
  private lazy val nestedTuple: Tuple = Tuple.fromElements(
    scalarWithMissing,
    tuple
  ).fold(fail("failed to construct tuple", _), identity)
  private lazy val doubleNestedTuple: Tuple = Tuple.fromElements(
    scalarWithMissing,
    nestedTuple
  ).fold(fail("failed to construct tuple", _), identity)
  private lazy val function: Function = Function.from(nonNullableScalar, scalarWithFill)
    .fold(fail("failed to construct function", _), identity)
  private lazy val tupleWFunc: Tuple = Tuple.fromElements(
    scalarWithMissing,
    function
  ).fold(fail("failed to construct tuple", _), identity)
  private lazy val nestedTupleWFunc: Tuple = Tuple.fromElements(
    tupleWFunc,
    scalarWithMissing
  ).fold(fail("failed to construct tuple", _), identity)

  test("scalar with missing value") {
    assert(scalarWithMissing.isMissing(Data.IntValue(-9)))
  }

  test("scalar with fill value") {
    assert(scalarWithFill.isMissing(Data.IntValue(-1)))
  }

  test("scalar without missing or fill value") {
    assert(!nonNullableScalar.isMissing(Data.IntValue(4)))
  }

  test("scalar data is NaN") {
    assert(scalarWithFill.isMissing(Data.FloatValue(Float.NaN)))
  }

  test("scalar data is NullData") {
    assert(scalarWithFill.isMissing(NullData))
  }

  test("tuple with one missing value") {
    assert(tuple.isMissing(TupleData(Data.IntValue(0), Data.IntValue(-1))))
  }

  test("tuple with function") {
    assert(!tupleWFunc.isMissing(TupleData(Data.IntValue(0), SampledFunction(List()))))
  }

  test("tuple with no missing values") {
    assert(!tuple.isMissing(TupleData(Data.IntValue(8), Data.IntValue(4))))
  }

  test("nested tuple with none missing") {
    assert(!nestedTuple.isMissing(TupleData(Data.IntValue(3), TupleData(Data.IntValue(2), Data.IntValue(0)))))
  }

  test("nested tuple with NullData") {
    assert(nestedTuple.isMissing(TupleData(Data.IntValue(0), TupleData(Data.IntValue(1), NullData))))
  }

  test("nested tuple with NaN") {
    assert(nestedTuple.isMissing(TupleData(Data.IntValue(0), TupleData(Data.FloatValue(Float.NaN), Data.IntValue(2)))))
  }

  test("nested tuple with two missing") {
    assert(nestedTuple.isMissing(TupleData(Data.IntValue(3), TupleData(Data.IntValue(-9), Data.IntValue(-1)))))
  }

  test("nested tuple with function") {
    assert(!nestedTupleWFunc.isMissing(TupleData(TupleData(Data.IntValue(4), SampledFunction(List())), Data.IntValue(0))))
  }

  test("doubly nested tuple with missing") {
    assert(doubleNestedTuple.isMissing(TupleData(Data.IntValue(0), TupleData(Data.IntValue(3), TupleData(Data.IntValue(-9), Data.IntValue(-1))))))
  }

  test("function") {
    assert(!function.isMissing(SampledFunction(List())))
  }

  test("function containing nulldata") {
    assert(function.isMissing(NullData))
  }
}
