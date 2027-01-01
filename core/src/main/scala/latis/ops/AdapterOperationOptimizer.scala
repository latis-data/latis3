package latis.ops

import cats.syntax.all.*

import latis.input.Adapter
import latis.util.dap2.parser.ast

/**
 * Reorder operations to front-load those that an Adapter can handle.
 *
 * To preserve order of operation, operations can only be pushed down
 * to an Adapter until there is an operation that it can't handle. This
 * will bubble up operations that an Adapter can handle, as commutability
 * allows. If an operation can't be bubbled up, it will be left in place.
 * In some cases, the operation may be modified, so simple ordering is
 * not sufficient.
 *
 * A common use case is a processing instruction defined in an fdml file
 * that an adapter can't handle, yet we want to push down user time
 * selections.
 */
object AdapterOperationOptimizer {
  /*
  TODO: support commuting selections with other operations
     ConvertTime, FormatTime; inverse, need model at point of op
   */

  /**
   * Reorder the given operations to put Adapter handled operations first
   * if they are commutable.
   */
  def optimize(
    adapter: Adapter,
    ops: List[UnaryOperation]
  ): List[UnaryOperation] = {

    /**
     * Recursively pop an operation off the adapter handled operations
     * (in the order they appear in the original list) and try to bubble
     * it to the top of the given list of operations.
     */
    def go(
      adapterOps: List[UnaryOperation], //remaining adapter operations
      ops: List[UnaryOperation] //all ops except those that have been bubbled up
    ): List[UnaryOperation] = {
      adapterOps.headOption.map { target =>
        val i = ops.indexOf(target)
        val beforeOps = ops.take(i)
        val afterOps = ops.drop(i + 1)
        // Try to bubble target op before leading ops, modifying as needed
        beforeOps.foldM(target)(bump) match {
          case Some(op) => op +: go(adapterOps.tail, beforeOps ++ afterOps)
          case None => go(adapterOps.tail, ops) //couldn't bubble up, try next
        }
      }.getOrElse(ops) //no more handled ops to try to bubble up
    }

    val adapterOps = ops.filter(adapter.canHandleOperation)
    go(adapterOps, ops)
  }

  /** Return op1 if it can be moved before op2, modified as needed. */
  private def bump(
    op1: UnaryOperation,
    op2: UnaryOperation
  ): Option[UnaryOperation] = {
    op1 match {
      case sel: Selection => bumpSelection(sel, op2)
      case _ => None //not a time selection
    }
  }

  /**
   * Return a selection if it can be moved before the given operation,
   * modified as needed.
   */
  private def bumpSelection(
    sel: Selection,
    op: UnaryOperation,
  ): Option[Selection] = {
    op match {
      case _: Contains       => sel.some
      case _: Selection      => sel.some
      case _: Projection     => sel.some //bug if target var is not projected
      case _: Head | _: Take | _: Drop | _: Tail =>
        // ops that affect front end with upper bound
        if (List(ast.Lt, ast.LtEq).contains(sel.operator)) sel.some
        else None
      case _: Last | _: TakeRight | _: DropRight | _: DropLast =>
        // ops that affect back end with lower bound
        if (List(ast.Gt, ast.GtEq).contains(sel.operator)) sel.some
        else None
      case _: ExcludeMissing => sel.some
      case ReplaceMissing(id, _) if (id != sel.id) => sel.some //TODO: consider inverse
      case _: CurryRight     => sel.some //TODO: need nested select support LATIS-1352
      case _: Uncurry        => sel.some
      case _: Transpose      => sel.some
      case ConvertBinary(id, _) if (id != sel.id) => sel.some //TODO: consider inverse
      case Rename(id1, id2) =>
        if (id2 == sel.id) sel.copy(id = id1).some
        else sel.some
      case _ => None //not commutable
    }
  }

}
