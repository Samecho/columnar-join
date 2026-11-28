import argparse
import json
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("data", type=Path)
    parser.add_argument("image", type=Path)
    args = parser.parse_args()
    cases = json.loads(args.data.read_text())["cases"]
    plots = [
        ("Query wall time", "ms", "elapsed_ms", 1),
        ("Peak process RSS", "MiB", "peak_rss_kib", 1024),
        ("Bytes written to spill files", "MiB", "spill_bytes", 1024 * 1024),
    ]
    fig, axes = plt.subplots(1, 3, figsize=(10, 3.7), layout="constrained")
    for ax, (title, unit, metric, scale) in zip(axes, plots):
        for offset, mode, label, color in [
            (-0.23, "row", "Row", "#657781"),
            (0, "batch", "Batch", "#1d8391"),
            (0.23, "spill", "Spill", "#a46a3b"),
        ]:
            values = [median(item[metric] for item in case["modes"][mode]) / scale for case in cases.values()]
            bars = ax.bar([i + offset for i in range(len(cases))], values, width=0.21, label=label, color=color)
            ax.bar_label(bars, labels=[f"{value:.3g}" if value else "" for value in values], padding=2, fontsize=8)
        ax.set_title(title, loc="left")
        ax.set_xticks(range(len(cases)), ["Even keys", "Skewed keys"])
        ax.set_ylabel(unit)
        ax.set_ylim(0, ax.get_ylim()[1] * 1.14)
        ax.spines[["top", "right"]].set_visible(False)
        ax.set_axisbelow(True)
        ax.grid(axis="y", alpha=0.18)
    axes[0].legend(ncols=3, loc="upper left", borderaxespad=0, frameon=False, fontsize=8)
    fig.savefig(args.image, dpi=160)


if __name__ == "__main__":
    main()
