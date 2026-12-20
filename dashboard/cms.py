"""Count-Min Sketch in numpy, with the same hash family as the Scala version (CountMinSketch.scala).
Used by the dashboard's sketch lab to rebuild a sketch of any width/depth from a window's counts."""
import math

import numpy as np

M64 = np.uint64


def width(eps: float) -> int:
    return math.ceil(math.e / eps)


def depth(delta: float) -> int:
    return math.ceil(math.log(1.0 / delta))


def _mix64(z: np.ndarray) -> np.ndarray:
    with np.errstate(over="ignore"):
        z = z + M64(0x9E3779B97F4A7C15)
        z = (z ^ (z >> M64(30))) * M64(0xBF58476D1CE4E5B9)
        z = (z ^ (z >> M64(27))) * M64(0x94D049BB133111EB)
        return z ^ (z >> M64(31))


def indexes(ids: np.ndarray, w: int, d: int) -> np.ndarray:
    """(d, n) array of column indexes, h_i(x) = h1(x) + i*h2(x) mod w."""
    x = ids.astype(np.int64).view(np.uint64)
    h1 = _mix64(x)
    h2 = _mix64(x ^ M64(0x5DEECE66D)) | M64(1)
    with np.errstate(over="ignore"):
        return np.stack([((h1 + M64(r) * h2) % M64(w)).astype(np.int64) for r in range(d)])


def build_and_estimate(ids: np.ndarray, counts: np.ndarray, w: int, d: int) -> np.ndarray:
    """Adds every id `count` times (same table as adding the events one by one) and
    returns the estimate for each id."""
    idx = indexes(ids, w, d)
    table = np.zeros((d, w), dtype=np.int64)
    for r in range(d):
        np.add.at(table[r], idx[r], counts)
    return np.min(np.stack([table[r, idx[r]] for r in range(d)]), axis=0)
