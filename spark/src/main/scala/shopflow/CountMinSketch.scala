package shopflow

import org.apache.spark.sql.{Encoder, Encoders}
import org.apache.spark.sql.expressions.Aggregator

/** Count-Min Sketch (Cormode & Muthukrishnan, 2005) stored as a flat Array[Long] of d rows x w columns.
  *
  * Parameters from the accepted error:  w = ceil(e / eps),  d = ceil(ln(1 / delta)).
  * Guarantee: estimate >= true count, and estimate <= true + eps * N with probability >= 1 - delta,
  * where N is the total number of items added.
  *
  * Row hashes use the Kirsch-Mitzenmacher trick h_i(x) = h1(x) + i * h2(x) (mod w),
  * with h1/h2 from the SplitMix64 mixer (the dashboard re-implements the same hash in Python). */
object CountMinSketch {

  def width(eps: Double): Int   = math.ceil(math.E / eps).toInt
  def depth(delta: Double): Int = math.ceil(math.log(1.0 / delta)).toInt
  def memoryBytes(w: Int, d: Int): Long = w.toLong * d * 8L

  private def mix64(z0: Long): Long = {
    var z = z0 + 0x9E3779B97F4A7C15L
    z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L
    z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL
    z ^ (z >>> 31)
  }

  @inline def index(x: Long, row: Int, w: Int): Int = {
    val h1 = mix64(x)
    val h2 = mix64(x ^ 0x5DEECE66DL) | 1L
    java.lang.Long.remainderUnsigned(h1 + row.toLong * h2, w.toLong).toInt
  }

  def add(table: Array[Long], w: Int, d: Int, x: Long, count: Long = 1L): Unit = {
    var r = 0
    while (r < d) { table(r * w + index(x, r, w)) += count; r += 1 }
  }

  def estimate(table: Array[Long], w: Int, d: Int, x: Long): Long = {
    var m = Long.MaxValue; var r = 0
    while (r < d) { val c = table(r * w + index(x, r, w)); if (c < m) m = c; r += 1 }
    m
  }

  def merge(a: Array[Long], b: Array[Long]): Array[Long] = {
    var i = 0
    while (i < a.length) { a(i) += b(i); i += 1 }
    a
  }
}

// ---------------------------------------------------------------------------------------------
// Spark aggregator: CMS + a small candidate list -> top-K heavy hitters of a group (a window).
// ---------------------------------------------------------------------------------------------

/** Aggregation buffer: the sketch, the current top candidates (id -> estimate) and the total count. */
case class CmsBuffer(table: Array[Long], cand: Map[Long, Long], total: Long)

case class HeavyHitter(product_id: Long, est_views: Long)

case class CmsResult(top: Seq[HeavyHitter], total: Long, width: Int, depth: Int, memory_bytes: Long)

/** Memory per window = w*d*8 bytes for the table + O(K) for the candidates,
  * independent of how many distinct products appear in the window. */
class CmsTopKAggregator(w: Int, d: Int, k: Int) extends Aggregator[Long, CmsBuffer, CmsResult] {

  private val maxCand = 4 * k // keep more candidates than K, so a product that grows later is not lost

  def zero: CmsBuffer = CmsBuffer(new Array[Long](w * d), Map.empty, 0L)

  private def prune(c: Map[Long, Long]): Map[Long, Long] =
    if (c.size <= maxCand) c else c.toSeq.sortBy(-_._2).take(maxCand).toMap

  def reduce(b: CmsBuffer, x: Long): CmsBuffer = {
    CountMinSketch.add(b.table, w, d, x)
    val est  = CountMinSketch.estimate(b.table, w, d, x)
    CmsBuffer(b.table, prune(b.cand.updated(x, est)), b.total + 1)
  }

  def merge(a: CmsBuffer, b: CmsBuffer): CmsBuffer = {
    val t    = CountMinSketch.merge(a.table, b.table)
    val ids  = a.cand.keySet ++ b.cand.keySet
    val cand = ids.iterator.map(id => id -> CountMinSketch.estimate(t, w, d, id)).toMap
    CmsBuffer(t, prune(cand), a.total + b.total)
  }

  def finish(b: CmsBuffer): CmsResult = {
    val top = b.cand.toSeq.sortBy(-_._2).take(k).map { case (id, c) => HeavyHitter(id, c) }
    CmsResult(top, b.total, w, d, CountMinSketch.memoryBytes(w, d))
  }

  def bufferEncoder: Encoder[CmsBuffer] = Encoders.product[CmsBuffer]
  def outputEncoder: Encoder[CmsResult] = Encoders.product[CmsResult]
}
