"""Draws the Count-Min Sketch figure of the paper from results/cms_eval.csv.

    python scripts/plot_eval.py          -> paper/figures/fig_cms.pdf (+ .png)

The HyperLogLog, top-K and latency results are shown as tables in the paper (numbers from results/*.csv).
"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

out = Path("paper/figures")
out.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"font.size": 8, "axes.spines.top": False, "axes.spines.right": False})

c = pd.read_csv("results/cms_eval.csv")
ours = c[c.impl == "shopflow"].sort_values("memory_bytes")
spark = c[c.impl == "spark_builtin"].sort_values("memory_bytes")
exact_kb = c.exact_memory_bytes.iloc[0] / 1024

fig, ax = plt.subplots(figsize=(3.4, 2.2))
ax.plot(ours.memory_bytes / 1024, ours.mean_abs_err, "o-", color="#2a6fdb", label="ShopFlow CMS (d=5)")
ax.plot(spark.memory_bytes / 1024, spark.mean_abs_err, "s--", color="#e8833a", label="Spark countMinSketch")
ax.axvline(exact_kb, color="#888888", ls=":", lw=1)
ax.text(exact_kb, ax.get_ylim()[1] * 0.8, " exact\n map", color="#888888", fontsize=7)
for _, r in ours.iterrows():
    ax.annotate(f"ε={r.eps:g}", (r.memory_bytes / 1024, r.mean_abs_err), textcoords="offset points",
                xytext=(4, 3), fontsize=6)
ax.set_xscale("log")
ax.set_yscale("log")
ax.set_xlabel("sketch memory (KB, log)")
ax.set_ylabel("mean over-count (views)")
ax.legend(frameon=False, fontsize=6)
fig.tight_layout()
for ext in ("pdf", "png"):
    fig.savefig(out / f"fig_cms.{ext}", dpi=200)
print("wrote", out / "fig_cms.pdf")
