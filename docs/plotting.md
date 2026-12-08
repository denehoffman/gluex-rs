# Quick diagnostic plots

Install `gluex-rs[plots]` to make the figures with Matplotlib. The kinematic-fit and invariant-mass helpers use the named columns in a laddu dataset. [Loading Analysis Trees](format-io.md#gluex-analysis-trees)

## Kinematic-fit quality

```python
import gluex

ax = gluex.plotting.plot_kinfit_quality(data, mc=accepted_mc, cut=5.0)
ax.figure.savefig("kinfit-quality.pdf")
```

The plot uses `kinfit_chi2` and `kinfit_ndf` from the Analysis Tree schema. Each valid combination contributes one count by default. Data and accepted MC use the same bin edges. The dashed `cut=` line is a visual reference. Rows on either side of that line still contribute to the plot.

Use `bins=` to change the number of bins, `range=(low, high)` to set the horizontal limits, or `ax=` to draw on an existing Matplotlib axes. The legend identifies each sample and reports its underflow, overflow, and invalid rows. It also labels the reference cut when supplied. Invalid fits include nonfinite χ² or NDF, negative χ², and NDF at or below zero.

Both plotting helpers accept `weighted=True` to use the signed dataset weights. With `normalize=True`, each nonempty in-range sample is divided by its own net weight and the bin width so its histogram has unit area. This requires a positive net in-range weight. The diagnostic counts always count rows.

## Invariant masses

Pass the same ReactionFilter reaction that named the dataset columns.

```python
reaction = gluex.channels.Reaction("1_14__16_16_14")
figure = gluex.plotting.plot_mass_combinations(
    data,
    reaction,
    mc=accepted_mc,
    particles=("k_short_1", "k_short_2", "proton"),
    sizes=(2,),
)
figure.savefig("pair-masses.pdf")
```

The default pool contains the final-state leaves in reaction order and generates all subsets of size two or larger, including the full system. Repeated species are distinguished by their slot names. Use `particles=` to choose the pool and `sizes=` to choose the subset sizes. The example above shows the three pairs formed by two reconstructed kaons and a proton. The reader uses a stored four-vector for a named slot when present and resolves other slots through the reaction. A parent and any of its descendants would count some of the same four-momentum twice, so a pool containing both raises an error.

For photon production on a stationary proton, the default mass range starts at the sum of the selected mass thresholds. The upper edge is the maximum center-of-mass energy minus the masses of the remaining final-state leaves, including the recoil when it lies outside the combination. For a broad parent with specified daughters, the threshold comes from its daughters. The beam energy comes from the largest finite positive energy in the supplied samples or from an explicit `beam_energy_max=`.

Each panel names its range source. For an inclusive or otherwise unresolved threshold, both samples use a range based on their observed masses. Pass `range=(low, high)` to apply manual limits to every panel. Each panel has a legend with underflow, overflow, and invalid rows for each sample.

## Cut flow

Pass the labeled datasets in selection order. The two panels show source entries and combos, and the signed and squared-weight totals. [Counting events and weights](selection.md#count-events-and-weights)

```python
import gluex
import matplotlib.pyplot as plt

with plt.style.context("gluex.plotting.gluex"):
    figure = gluex.plotting.plot_cut_flow([
        ("Input", data),
        ("Fit cut", quality_selected),
        ("Hybrid RF", weighted),
    ], log_y=True)
    figure.savefig("cut-flow.pdf")
```

The default uses a linear y-axis. On the base-10 axes, zero and negative values appear as colored labels at the bottom of their panel.

## GlueX style and Preliminary logo

Use Matplotlib's style context for any figure, including plots you draw yourself. Add the Preliminary logo explicitly when needed.

```python
import gluex
import matplotlib.pyplot as plt

with plt.style.context("gluex.plotting.gluex"):
    ax = gluex.plotting.plot_kinfit_quality(data, mc=accepted_mc, cut=5.0)
    gluex.plotting.add_preliminary_logo(ax)
    ax.figure.savefig("kinfit-quality.pdf")
```

The style sets an 8 × 6 inch canvas, the collaboration's pad margins, sans-serif lettering, inward ticks, histogram line widths, and the Viridis palette. For a ROOT-style filled step histogram, use `ax.stairs(counts, edges, fill=True, facecolor="0.8", edgecolor="black", linewidth=1.44)`. Matplotlib still chooses tick positions and per-axis precision from the plotted range. [GlueX figure style guidelines](https://halldweb.jlab.org/wiki/index.php/Guidance_for_Presentations#Figure_Style_Guidelines)

The logo uses the artwork from slide 28 of Sean Dobbs's *Recent Results and Perspectives from the GlueX Experiment*. It keeps its transparent background by default. Pass `white_background=True` for contrast or `loc="lower left"` to move it away from data. The default tries the upper-right corner first and checks for an existing legend. `width=` sets its size as a fraction of the axes width. The helper returns the logo's inset axes, so you can remove it with `logo.remove()`. [GlueX presentation and artwork](https://indico.jlab.org/event/600/contributions/11167/attachments/8639/12441/FDSA22.pdf#page=28)
