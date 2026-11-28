import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("data", type=Path)
    parser.add_argument("image", type=Path)
    args = parser.parse_args()
    report = json.loads(args.data.read_text())
    entries = [report[phase] for phase in ("initial", "restart", "replay", "normal_tail")]
    labels = [f"{phase}\n{row['events']:,} events" for phase, row in
              zip(("Initial", "After kill", "Empty replay", "Warm tail"), entries)]
    fig, axes = plt.subplots(1, 2, figsize=(9.4, 3.6), layout="constrained")
    for ax, key, unit, fmt in (
        (axes[0], "seconds", "Seconds", "%.2f"),
        (axes[1], "events_per_second", "Events per second", "%.0f"),
    ):
        values = [row[key] for row in entries]
        bars = ax.bar(labels, values, color=["#657983", "#ae6b35", "#1a8492", "#7875ab"], width=0.58)
        ax.bar_label(bars, fmt=fmt, padding=2)
        ax.set_ylim(0, max(values) * 1.18)
        ax.set_ylabel(unit)
        ax.grid(axis="y", alpha=0.2)
        ax.set_axisbelow(True)
        ax.spines[["top", "right"]].set_visible(False)
    fig.suptitle("Time to commit input offsets")
    fig.savefig(args.image, dpi=160)


if __name__ == "__main__":
    main()
