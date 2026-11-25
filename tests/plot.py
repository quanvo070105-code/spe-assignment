"""Read summary.csv and redraw the six OFAT figures: python -m tests.plot."""
import argparse
import csv
import math
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

METRICS = (
    ("mean_response", "response", "Mean response time (virtual seconds)", 1),
    ("throughput", "throughput", "Successful throughput (requests / virtual second)", 1),
    ("loss", "loss", "Overall loss (%)", 100),
)


def plot_results(out):
    with (out / "summary.csv").open(encoding="utf-8") as file:
        summary = list(csv.DictReader(file))
    destination = out
    for study in ("load", "routing"):
        names = ("light", "baseline", "high_load") if study == "load" else ("notification_bias", "baseline", "db_bias")
        rows = [r for r in summary if r["case"] in names]
        if not rows:
            continue
        factor = "rate" if study == "load" else "p_db"
        rows.sort(key=lambda r: float(r[factor]))
        x = [float(r[factor]) for r in rows]
        labels = [f"{v:.2f}" + ("\nbaseline" if r["case"] == "baseline" else "")
                  for v, r in zip(x, rows)]
        title = "Change arrival rate" if study == "load" else "Change routing probability"
        fixed = "pDB fixed at 0.50" if study == "load" else "Arrival rate fixed at 1.60"
        xlabel = "Arrival rate (requests / virtual second)" if study == "load" else "Probability of routing to Database"
        for metric, suffix, ylabel, scale in METRICS:
            y = [float(r[metric]) * scale if r.get(metric) else float("nan") for r in rows]
            fig, ax = plt.subplots(figsize=(6.7, 4.5))
            ax.plot(x, y, "o-", color="#28678e", linewidth=2, markersize=7)
            for pos, value, row in zip(x, y, rows):
                if math.isfinite(value):
                    if row["case"] == "baseline":
                        ax.scatter([pos], [value], color="#d47727", s=55, zorder=3)
                    ax.annotate(f"{value:.2f}" if metric == "loss" else f"{value:.3f}",
                                (pos, value), xytext=(0, 10), textcoords="offset points",
                                ha="center", fontsize=11)
            ax.set_title(title + "\n" + fixed, fontsize=13)
            ax.set_xlabel(xlabel, fontsize=10)
            ax.set_ylabel(ylabel, fontsize=10)
            ax.set_xticks(x, labels)
            ax.set_ylim(bottom=0)
            finite = [v for v in y if math.isfinite(v)]
            if finite:
                ax.set_ylim(0, max(max(finite) * 1.22, 0.01))
            ax.margins(x=0.15)
            ax.grid(axis="y", alpha=0.22)
            ax.spines[["top", "right"]].set_visible(False)
            fig.tight_layout(rect=(0, 0.045, 1, 1))
            path = destination / f"{study}_{suffix}.png"
            fig.savefig(path, dpi=160)
            plt.close(fig)
            print(f"Saved {path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=Path(__file__).resolve().parent / "results")
    plot_results(parser.parse_args().results)


if __name__ == "__main__":
    main()
