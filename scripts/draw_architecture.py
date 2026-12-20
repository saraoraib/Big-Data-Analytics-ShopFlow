"""Architecture figure for the paper -> paper/figures/fig_architecture.pdf (+ .png)
    python scripts/draw_architecture.py
"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

fig, ax = plt.subplots(figsize=(7.0, 2.6))
ax.set_xlim(0, 100); ax.set_ylim(0, 38); ax.axis("off")

C = {"src": "#eef2f7", "kafka": "#fde9d9", "spark": "#e3effc", "mongo": "#e6f4ea", "ui": "#f3e8fd"}


def box(x, y, w, h, title, lines, color, n=None):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4,rounding_size=1.2",
                                fc=color, ec="#555555", lw=0.8))
    ax.text(x + w / 2, y + h - 2.2, title, ha="center", va="top", fontsize=7.5, weight="bold")
    ax.text(x + w / 2, y + h - 5.6, "\n".join(lines), ha="center", va="top", fontsize=5.8, linespacing=1.35)
    if n is not None:
        ax.text(x - 0.3, y + h + 0.3, str(n), fontsize=6.5, weight="bold", color="white", ha="center", va="center",
                bbox=dict(boxstyle="circle,pad=0.25", fc="#333333", ec="none"))


def arrow(x1, y1, x2, y2, text="", dy=1.2, style="-|>", ls="-"):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle=style, mutation_scale=8, lw=0.9,
                                 color="#333333", ls=ls, connectionstyle="arc3,rad=0"))
    if text:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + dy, text, ha="center", fontsize=5.5, style="italic")


box(1, 20, 14, 15, "REES46 replay", ["producer.py", "2M events (Oct 2019)", "event time = now", "rate set live"], C["src"], 1)
box(21, 20, 15, 15, "Kafka", ["topic shop-events", "3 partitions", "key = product_id", "JSON records"], C["kafka"], 2)
box(42, 15, 25, 21, "Spark Structured Streaming", ["Q1 per product: window 5 min / slide 1 min",
                                                    "watermark 2 min, update mode",
                                                    "views, carts, purchases, cart value",
                                                    "+ HyperLogLog distinct shoppers",
                                                    "Q2 Count-Min Sketch top-20 / window",
                                                    "Q3 throughput + latency per batch",
                                                    "trigger 5 s, foreachBatch upsert"], C["spark"], 3)
box(74, 20, 24, 15, "MongoDB", ["product_windows  (idx window_end)", "heavy_hitters · stream_metrics",
                                "products (category, brand embedded)", "insight_* · funnel_*"], C["mongo"], 4)
box(42, 4, 25, 9, "Spark SQL batch (every 60 s)", ["join windows with product catalogue",
                                                     "low conversion · money in carts · funnels"], C["spark"], 5)
box(77, 3.5, 21, 11, "Streamlit dashboard", ["alerts, insights, funnels, sketch lab",
                                             "controls: rate, flash sale,", "alert limits, sketch size"], C["ui"], 6)

arrow(15.8, 27.5, 20.2, 27.5, "JSON")
arrow(36.8, 27.5, 41.2, 27.5, "read", dy=1.2)
arrow(67.8, 27.5, 73.2, 27.5, "upsert")
arrow(68, 11, 75.5, 19.3, "", style="<|-|>")
ax.text(69.3, 6.0, "read /\nwrite", fontsize=5.5, style="italic", ha="left")
arrow(88, 19.2, 88, 15.3, "", style="<|-|>")
ax.text(89, 16.6, "query +\ncontrol docs", fontsize=5.5, style="italic")
# control loop: dashboard -> MongoDB control -> producer (dashed)
ax.plot([87.5, 87.5, 8, 8], [3.6, 1.2, 1.2, 19.0], ls="--", lw=0.8, color="#7a3db8")
ax.add_patch(FancyArrowPatch((8, 17), (8, 19.4), arrowstyle="-|>", mutation_scale=8, color="#7a3db8", lw=0.8))
ax.text(10, 2.0, "visitor control: replay rate and flash sale (producer reads MongoDB control documents every second)",
        fontsize=5.8, color="#7a3db8")

out = Path("paper/figures")
out.mkdir(parents=True, exist_ok=True)
fig.tight_layout(pad=0.1)
for ext in ("pdf", "png"):
    fig.savefig(out / f"fig_architecture.{ext}", dpi=250)
print("wrote", out / "fig_architecture.pdf")
