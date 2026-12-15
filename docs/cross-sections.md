# Cross sections with laddu

Use an absolute-rate fit (`laddu.ExtendedNLL`) and the generated Monte Carlo for the same analysis selection. Integrate the GlueX luminosity over the photon-energy window used for the fit. The window edges must align with the luminosity histogram bins. [Luminosity guide](luminosity.md), [laddu cross sections](https://github.com/denehoffman/laddu/blob/v0.35.0/docs/tutorials/cross-sections.md)

```python
exposure = luminosity_result.to_laddu(energy_range=(8.2, 8.8))
branching = pdg_source.quantity("S012.1/2026").to_laddu()
visible = likelihood.cross_section("ksks", generated_mc, exposure, fit.values)
parent = ld.CrossSection.combine([(visible, branching * branching)])

axis = ld.Axis(channel.mass("kaon_pair"), edges=mass_edges)
mass_spectrum = parent.project(axis).total
```

The visible cross section is the fitted generated yield divided by the integrated luminosity. The parent cross section for two $K_S \to \pi^+\pi^-$ decays divides again by $B^2$. Reusing `branching` represents one PDG uncertainty, so the relative first-order uncertainty on the correction is $2\,\delta B/B$. Its shifts in the projected bins are fully correlated. Use an explicit correlation model for any shared uncertainty across separately computed luminosity results. [PDG guide](pdg.md), [2026 K-short listing](https://pdg.lbl.gov/2026/listings/rpp2026-list-K-zero-S.pdf)

With an inverse-picobarn luminosity, `parent.total.central` is in picobarns and the mass projection is in picobarns per GeV/$c^2$. laddu divides by the mass-bin width as part of the projection. Divide the projected values by 1,000 to report them in nb/(GeV/$c^2$).

## Run the example

The [two-bin example](../examples/ksks_cross_section.py) supplies its own toy event weights and luminosity. Use a PDG snapshot containing the 2026 edition. Omit `--pdg` to use the configured snapshot or default cache.

```console
python examples/ksks_cross_section.py --pdg /path/to/pdgall-2026.0.sqlite
```

The script checks both projected bins against the hand calculation $G/(\mathcal{L}B^2\Delta m)$, where $G$ is the fitted generated yield in the bin. The bins have different widths. The output includes each bin’s branching uncertainty and their covariance.
