"""Read summary.csv and draw the three metrics; requires matplotlib."""
import csv
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).resolve().parent / "results"

with (RESULTS / "summary.csv").open(encoding="utf-8") as file:
    rows = list(csv.DictReader(file))
fig, axes = plt.subplots(1, 3, figsize=(11, 3.5))
settings = [("mean_response", "Response time (virtual s)", 1),
            ("throughput", "Throughput (requests / virtual s)", 1),
            ("loss", "Loss (%)", 100)]
for ax, (metric, title, scale) in zip(axes, settings):
    values = [float(row[metric]) * scale if row[metric] else float("nan") for row in rows]
    ax.bar([r["case"] for r in rows], values, color="#477d9c", width=0.6)
    ax.set_title(title)
    ax.tick_params(axis="x", rotation=20)
    ax.set_ylim(bottom=0)
fig.suptitle("Four API workloads - one seed per case")
fig.tight_layout()
fig.savefig(RESULTS / "metrics.png", dpi=180)
print(f"Saved {RESULTS / 'metrics.png'}")
