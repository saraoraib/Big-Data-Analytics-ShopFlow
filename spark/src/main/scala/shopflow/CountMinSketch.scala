package shopflow

import org.apache.spark.sql.{Encoder, Encoders}
import org.apache.spark.sql.expressions.Aggregator

// My Count-Min Sketch.
// The table has d rows and w columns. I keep it in one array: row r starts at r * w.
//   w = ceil(e / eps)        (eps   = allowed error)
//   d = ceil(ln(1 / delta))  (delta = chance that the error is bigger)
object CountMinSketch {

  def width(eps: Double): Int = math.ceil(math.E / eps).toInt

  def depth(delta: Double): Int = math.ceil(math.log(1.0 / delta)).toInt

  // each cell is a Long (8 bytes)
  def memoryBytes(w: Int, d: Int): Long = w.toLong * d * 8

  // SplitMix64: mixes the bits of a number so that close ids get very different hashes
  private def mix(x: Long): Long = {
    var z = x + 0x9E3779B97F4A7C15L
    z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L
    z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL
    z ^ (z >>> 31)
  }

  // column of product x in row r.
  // Two hashes give all d rows: h1 + r * h2 (Kirsch-Mitzenmacher). Same hash as dashboard/cms.py
  def column(x: Long, r: Int, w: Int): Int = {
    val h1 = mix(x)
    val h2 = mix(x ^ 0x5DEECE66DL) | 1L
    java.lang.Long.remainderUnsigned(h1 + r * h2, w).toInt
  }

  // add one view of product x: +1 in one cell of every row
  def add(table: Array[Long], w: Int, d: Int, x: Long): Unit =
    for (r <- 0 until d) table(r * w + column(x, r, w)) += 1

  // estimate = the smallest of the d cells
  def estimate(table: Array[Long], w: Int, d: Int, x: Long): Long =
    (0 until d).map(r => table(r * w + column(x, r, w))).min

  // two sketches of the same size are merged by adding them cell by cell
  def merge(a: Array[Long], b: Array[Long]): Array[Long] = {
    for (i <- a.indices) a(i) += b(i)
    a
  }
}

// Spark aggregator: one sketch per window, returns the top K products 
// what Spark keeps while it reads a window:
// the sketch table, the candidate products (id -> estimate) and the number of views
case class CmsBuffer(table: Array[Long], candidates: Map[Long, Long], total: Long)

case class HeavyHitter(product_id: Long, est_views: Long)

case class CmsResult(top: Seq[HeavyHitter], total: Long, width: Int, depth: Int, memory_bytes: Long)

class CmsTopKAggregator(w: Int, d: Int, k: Int) extends Aggregator[Long, CmsBuffer, CmsResult] {

  // keep 4K candidates, not only K, so a product that grows later is not lost
  private val maxCandidates = 4 * k

  // keep only the products with the highest estimates
  private def keepTop(c: Map[Long, Long]): Map[Long, Long] =
    if (c.size <= maxCandidates) c
    else c.toSeq.sortBy(-_._2).take(maxCandidates).toMap

  // empty sketch
  def zero: CmsBuffer = CmsBuffer(new Array[Long](w * d), Map.empty, 0L)

  // one view arrives
  def reduce(b: CmsBuffer, productId: Long): CmsBuffer = {
    CountMinSketch.add(b.table, w, d, productId)
    val est = CountMinSketch.estimate(b.table, w, d, productId)
    CmsBuffer(b.table, keepTop(b.candidates.updated(productId, est)), b.total + 1)
  }

  // two partitions of the same window are joined
  def merge(a: CmsBuffer, b: CmsBuffer): CmsBuffer = {
    val table = CountMinSketch.merge(a.table, b.table)
    val ids = a.candidates.keySet ++ b.candidates.keySet
    val candidates = ids.map(id => id -> CountMinSketch.estimate(table, w, d, id)).toMap
    CmsBuffer(table, keepTop(candidates), a.total + b.total)
  }

  // the window is done: return the top K
  def finish(b: CmsBuffer): CmsResult = {
    val top = b.candidates.toSeq.sortBy(-_._2).take(k).map { case (id, c) => HeavyHitter(id, c) }
    CmsResult(top, b.total, w, d, CountMinSketch.memoryBytes(w, d))
  }

  def bufferEncoder: Encoder[CmsBuffer] = Encoders.product[CmsBuffer]
  def outputEncoder: Encoder[CmsResult] = Encoders.product[CmsResult]
}
