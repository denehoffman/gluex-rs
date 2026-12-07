# Quick diagnostic plots

Install `gluex-rs[plots]` to make the figures with Matplotlib. These helpers use the named columns in a laddu dataset. [Loading Analysis Trees](format-io.md#gluex-analysis-trees)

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
