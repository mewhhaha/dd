"""Render a worker HTTP benchmark JSON result as the README comparison chart."""
import argparse
import json
from io import StringIO
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import MaxNLocator


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    rounds = json.loads(args.results.read_text())["rounds_by_runtime"]
    palette = {"dd": "#196b60", "workerd": "#536b91", "celld": "#aa612e"}
    names = [name for name in ("dd", "workerd", "celld") if name in rounds]
    colors = [palette[name] for name in names]

    def warm(path, metric):
        return [median(r["routes"][path][metric] for r in rounds[name]) for name in names]

    def process_metric(key, divisor):
        return [median(r[key] for r in rounds[name]) / divisor for name in names]

    rows = [
        [("Warm text · median (µs)", warm("/text", "p50_us")),
         ("Warm JSON · median (µs)", warm("/json", "p50_us"))],
        [("Warm text · p95 (µs)", warm("/text", "p95_us")),
         ("Warm JSON · p95 (µs)", warm("/json", "p95_us"))],
        [("First text request (ms)", process_metric("first_us", 1000)),
         ("Idle server PSS (MiB)", process_metric("idle_pss_kib", 1024))],
    ]
    plt.rcParams.update({"font.family": "DejaVu Sans", "svg.fonttype": "none",
                         "svg.hashsalt": "dd-worker-http", "text.color": "#1c2b35"})
    fig, axes = plt.subplots(3, 2, figsize=(8, 4.9 if len(names) == 2 else 5.75))
    fig.subplots_adjust(left=0.115, right=0.982, top=0.938, bottom=0.06, wspace=0.24, hspace=0.88)
    for i, row in enumerate(rows):
        for j, (title, values) in enumerate(row):
            ax = axes[i, j]
            # Corresponding text and JSON percentiles use identical scales.
            maximum = max(max(v) for _, v in row) if i < 2 else max(values)
            ax.set_xlim(0, maximum * 1.24)
            ax.set_ylim(len(names) - 0.5, -0.5)
            ax.barh(range(len(names)), values, height=0.52, color=colors)
            ax.set_title(title, loc="left", fontsize=12, fontweight="bold", pad=7)
            ax.set_yticks(range(len(names)), names if j == 0 else [""] * len(names))
            ax.tick_params(axis="y", length=0, pad=7, labelsize=10)
            ax.xaxis.set_major_locator(MaxNLocator(nbins=4))
            ax.tick_params(axis="x", length=0, labelsize=8, colors="#536478")
            ax.set_axisbelow(True)
            ax.grid(axis="x", color="#dce3e6", linewidth=0.6)
            ax.spines[:].set_visible(False)
            for index, value in enumerate(values):
                label = f"{value:.2f}" if i == 2 and j == 0 else f"{value:.0f}"
                ax.annotate(label, (value, index), xytext=(4, 0), textcoords="offset points",
                            va="center", fontsize=10, color="#1c2b35")
    svg = StringIO()
    fig.savefig(svg, format="svg", facecolor="white", metadata={"Date": None, "Title": "Worker HTTP benchmarks"})
    args.output.write_text("\n".join(line.rstrip() for line in svg.getvalue().splitlines()) + "\n")
    plt.close(fig)


if __name__ == "__main__":
    main()
