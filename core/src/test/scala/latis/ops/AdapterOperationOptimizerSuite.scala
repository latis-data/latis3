package latis.ops

import java.net.URI

import munit.CatsEffectSuite

import latis.data.Data
import latis.input.Adapter
import latis.util.Identifier.*

class AdapterOperationOptimizerSuite extends CatsEffectSuite {

  // Define an Adapter that can handle any Selection but no other ops
  private val adapter = new Adapter {
    override def canHandleOperation(op: Operation): Boolean = op match {
      case s: Selection => true
      case _ => false
    }
    def getData(baseUri: URI, ops: Seq[Operation]): Data = ???
  }

  test("no change if already first") {
    val ops = List(
      Selection.makeSelection("t>1").fold(throw _, identity),
      Take(1)
    )
    AdapterOperationOptimizer.optimize(adapter, ops) match {
      case (_: Selection) :: (_: Take) :: Nil => ()
      case _ => fail("operations changed")
    }
  }

  test("no change if not commutable") {
    val ops = List(
      Take(1),
      Selection.makeSelection("t>1").fold(throw _, identity)
    )
    AdapterOperationOptimizer.optimize(adapter, ops) match {
      case (_: Take) :: (_: Selection) :: Nil => ()
      case _ => fail("operations changed")
    }
  }

  test("commute") {
    val ops = List(
      Projection(id"t"),
      Selection.makeSelection("t>1").fold(throw _, identity)
    )
    AdapterOperationOptimizer.optimize(adapter, ops) match {
      case (_: Selection) :: (_: Projection) :: Nil => ()
      case _ => fail("failed commute")
    }
  }

  test("no change if can't bubble to top") {
    val ops = List(
      Take(1),
      Projection(id"t"),
      Selection.makeSelection("t>1").fold(throw _, identity)
    )
    AdapterOperationOptimizer.optimize(adapter, ops) match {
      case (_: Take) :: (_: Projection) :: (_: Selection) :: Nil => ()
      case _ => fail("failed bubble")
    }
  }

  test("preserve order") {
    val ops = List(
      Contains(id"t", "1"),
      Projection(id"t", id"w"),
      Selection.makeSelection("t>1").fold(throw _, identity),
      Selection.makeSelection("w>1").fold(throw _, identity),
      Take(1),
      Drop(1)
    )
    AdapterOperationOptimizer.optimize(adapter, ops) match {
      case
        (Selection(id1, _, _))
          :: (Selection(id2, _, _))
          :: (_: Contains)
          :: (_: Projection)
          :: (_: Take)
          :: (_: Drop)
          :: Nil =>
        assertEquals(id1, id"t")
        assertEquals(id2, id"w")
      case _ => fail("failed order")
    }
  }

  test("rename") {
    val ops = List(
      Rename(id"x", id"t"),
      Selection.makeSelection("t>1").fold(throw _, identity)
    )

    AdapterOperationOptimizer.optimize(adapter, ops) match {
      case (sel: Selection) :: (_: Rename) :: Nil =>
        assertEquals(sel.id, id"x")
      case _ => fail("failed rename")
    }
  }

  test("commute if target variable is different") {
    val ops = List(
      ReplaceMissing(id"x", "1"),
      Selection.makeSelection("t>1").fold(throw _, identity)
    )

    AdapterOperationOptimizer.optimize(adapter, ops) match {
      case (sel: Selection) :: (_: ReplaceMissing) :: Nil => ()
      case _ => fail("failed diff id commute")
    }
  }

  test("don't commute if target variable is same") {
    val ops = List(
      ReplaceMissing(id"t", "1"),
      Selection.makeSelection("t>1").fold(throw _, identity)
    )

    AdapterOperationOptimizer.optimize(adapter, ops) match {
      case (_: ReplaceMissing) :: (sel: Selection) :: Nil => ()
      case _ => fail("failed same id commute")
    }
  }

}
