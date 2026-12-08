"""Plot event counts and weight totals across selection stages."""

from __future__ import annotations

from math import fsum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

    from laddu import Dataset
    from matplotlib.figure import Figure


def _stage_totals(label: str, dataset: Dataset) -> tuple[int, int, float, float]:
    import numpy as np  # noqa: PLC0415 - Keep style loading independent of dataset operations.

    from .._combo import LOCAL_EXECUTION, source_columns, source_keys  # noqa: PLC0415

    names = source_columns(dataset)
    entries: set[tuple[int, ...]] = set()
    combos = 0
    sums = []
    squares = []
    with dataset.batches(execution=LOCAL_EXECUTION) as batches:
        for batch in batches:
            entries.update(source_keys(batch, names))
            combos += len(batch)
            weights = np.asarray(batch.weights, dtype=np.float64)
            with np.errstate(over="ignore", invalid="ignore"):
                batch_sum = float(np.sum(weights))
                batch_sum2 = float(np.dot(weights, weights))
            if not np.isfinite(batch_sum) or not np.isfinite(batch_sum2):
                message = f"cut flow stage {label!r} has nonfinite weight totals"
                raise ValueError(message)
            sums.append(batch_sum)
            squares.append(batch_sum2)
    return len(entries), combos, fsum(sums), fsum(squares)


def plot_cut_flow(stages: Sequence[tuple[str, Dataset]], *, log_y: bool = False) -> Figure:
    """
    Plot counts and weight totals for an ordered sequence of (label, dataset) stages.

    Set log_y=True for base-10 axes. Nonpositive values appear as labels
    along the bottom of their panel because their logarithm is undefined.
    """
    import matplotlib.pyplot as plt  # noqa: PLC0415 - Keep plotting dependencies optional.
    from matplotlib.ticker import StrMethodFormatter  # noqa: PLC0415

    if not stages:
        message = "plot_cut_flow requires at least one cut-flow stage"
        raise ValueError(message)

    labels = [label for label, _ in stages]
    entries, combos, sumw, sumw2 = zip(*(_stage_totals(label, data) for label, data in stages), strict=True)
    panels = (
        ("Source entries and combos", "Count", (("Source entries", entries), ("Combos", combos))),
        ("Weight totals", "Weight total", ((r"Signed $\sum w$", sumw), (r"$\sum w^2$", sumw2))),
    )
    figure, axes = plt.subplots(1, 2, figsize=(14, 6), layout="constrained")
    has_nonpositive = False
    for ax, (title, ylabel, series) in zip(axes, panels, strict=True):
        bottom = 0.0
        if log_y:
            positive = [value for _, values in series for value in values if value > 0]
            minimum = min(positive, default=10.0)
            bottom = minimum / 10 or minimum
            ax.set_yscale("log", base=10)
        else:
            ax.yaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))

        for index, (name, values) in enumerate(series):
            x = [stage + (index - 0.5) * 0.32 for stage in range(len(stages))]
            bars = [
                (position, value - bottom)
                for position, value in zip(x, values, strict=True)
                if not log_y or value > 0
            ]
            color = f"C{index}"
            ax.bar(
                [position for position, _ in bars], [height for _, height in bars],
                width=0.30, bottom=bottom, color=color, label=name,
            )
            if log_y:
                for position, value in zip(x, values, strict=True):
                    if value <= 0:
                        has_nonpositive = True
                        ax.annotate(
                            f"{value:g}", (position, 0), xycoords=ax.get_xaxis_transform(),
                            xytext=(0, 4), textcoords="offset points", ha="center", color=color,
                        )
        if log_y:
            ax.set_ylim(bottom, None if positive else 10.0)
        ax.set(title=title, ylabel=ylabel, xlim=(-0.5, len(stages) - 0.5))
        ax.set_xticks(range(len(stages)), labels)
        ax.tick_params(axis="x", which="minor", bottom=False)
        ax.legend()
    if has_nonpositive:
        figure.supxlabel("Values at or below zero are labeled at the bottom of their panel.", fontsize="small")
    return figure
