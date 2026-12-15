# Cut flow and RF accidental subtraction

Apply reaction cuts to a flattened Analysis Tree with laddu, then pass the selected dataset to `gluex.selection.subtract_accidentals()`. Pass the result and earlier datasets to the cut-flow plot in selection order. [Reading an Analysis Tree](format-io.md#gluex-analysis-trees)

```python
import gluex
import matplotlib.pyplot as plt

weighted, rf_report = gluex.selection.subtract_accidentals(
    quality_selected,
    rf=gluex.selection.RFConfig(max_side_bucket=4),
    return_provenance=True,
)
with plt.style.context("gluex.plotting.gluex"):
    figure = gluex.plotting.plot_cut_flow([
        ("Input", data),
        ("Quality cuts", quality_selected),
        ("Hybrid RF", weighted),
    ])
    figure.savefig("cut-flow.pdf")
```

The default call returns the weighted laddu dataset directly. Request `return_provenance=True` to also inspect the RF configuration, CCDB source and assignments, and resolved period for each run. `rf_report.side_buckets` reports the signed buckets in the denominator. `run.uses_unity_scale` identifies uncalibrated sidebands in a run entry.

## Choose the RF method and sidebands

The default hybrid method keeps the lowest valid χ²/NDF in each source entry, beam index, and relative RF bucket. An exact tie goes to the lower original `combo_index`. A valid fit has finite, nonnegative χ², positive NDF, and a finite ratio. Pass `method=gluex.selection.AccidentalMethod.SIDEBAND` to keep every eligible combo. Both methods discard combos with nonfinite RF timing or buckets outside the configured selection.

Both `subtract_accidentals()` and `AccidentalVariations()` require `rf=`. Set the required `max_side_bucket=` keyword on `RFConfig` to the outermost bucket you want to use on each side of the prompt peak. Check the production window before choosing this value. gluex-rs does not infer it from the tree name or surviving combinations.

| Production flag | Full window | Included buckets with the default exclusions | Sideband factor |
|---|---|---|---|
| `_B3` | `max_side_bucket=3` | −3, −2, +2, +3 | −scale / 4 |
| `_B4` | `max_side_bucket=4` | −4, −3, −2, +2, +3, +4 | −scale / 6 |

Use a window covered by every input file, or process different productions separately. The default `skip_buckets=(-1, 1)` excludes the adjacent peaks. Pass an empty tuple to include them. The following configuration additionally skips +3 and keeps −3, −2 and +2.

```python
rf = gluex.selection.RFConfig(max_side_bucket=3, skip_buckets=(-1, 1, 3))
weighted = gluex.selection.subtract_accidentals(quality_selected, rf=rf)
```

For each combo, subtract the measured RF time and the beam-to-target Z correction from the measured beam time. Divide that delay by the run's bunch period and take `floor(delay / period + 0.5)` to get the signed bucket. Prompt weights are unchanged. Multiply each included sideband weight by `-scale / len(rf.side_buckets)`. The denominator counts configured buckets, including those with zero surviving combos. [Hall D timing and scale conventions](https://github.com/JeffersonLab/gluex_root_analysis/blob/master/libraries/DSelector/DAnalysisUtilities.cc#L615-L780)

## Resolve RF calibrations

Pass an existing `session=gluex.GlueX(ccdb=...)` or set `CCDB_CONNECTION`. The period comes from `/PHOTON_BEAM/RF/beam_period`. The scale comes from `/ANALYSIS/accidental_scaling_factor` and uses the measured beam energy to choose the low TAGH, TAGM, or high TAGH region. A missing scale assignment uses unity. Setting `calibrated=False` on `RFConfig` also uses unity while still resolving the period. Use `variation=` and `as_of=` on `RFConfig` to pin the calibration view.

Without a CCDB period, supply `period_ns=` on your `RFConfig` using the value for your run. If a flattened file lacks target-center Z, set `target_center_z=` on the same configuration using the target-center value in cm. If a calibrated sample was flattened without `beam_energy_measured`, include `gluex.io.AnalysisTreeStandardField.BeamEnergy` when reading the tree.

For timing plots, `gluex.selection.rf_delay_ns(beam_time, rf_time, beam_z, target_center_z)` returns the same target-corrected delay used to assign buckets. Supply measured times in ns and positions in cm.

## Reuse the selected combinations for scale variations

Use `AccidentalVariations` on the dataset **before** accidental subtraction. It accepts the same `method`, `rf`, `session`, and `cache` options as `subtract_accidentals()`. It selects the combos once and exposes ordinary laddu datasets with the same rows in the same order. Only their weights change.

```python
import gluex
import laddu as ld
from gluex.selection import AccidentalVariations, RFConfig

session = gluex.GlueX()
rf = RFConfig(max_side_bucket=4)
variations = AccidentalVariations(quality_selected, rf=rf, session=session)
energy = ld.scalar("beam_energy_measured")
edges = [8.2, 8.4, 8.6, 8.8]

for sample in (variations.nominal, variations.scale_up, variations.scale_down):
    print(sample.histogram(energy, bin_edges=edges).counts)
```

`scale_up` and `scale_down` move **all** scales together by one standard deviation in the same direction. For a sideband with input weight `w`, the shifted weight is `-w * (factor + sigma * error) / N`. The error is absolute and `N` counts the configured sideband buckets. For example, with six buckets, a scale of 1.20 ± 0.06 and a unit input weight, the nominal weight is −0.20. Raising the scale gives −0.21 and lowering it gives −0.19. Prompt weights stay unchanged.

### Vary one calibration source

Each entry in `variations.sources` is an `RFScaleSource` for one CCDB assignment and one measured energy region used by a surviving sideband. The regions are `RFScaleRegion.TAGH_LOW` (at or below the low edge), `RFScaleRegion.TAGM` (above the low edge through the high edge), and `RFScaleRegion.TAGH_HIGH` (above the high edge). See `variations.provenance.runs` for the mapping from runs to assignments.

Given your laddu `model` and accepted MC dataset `accmc`, repeat the same fit for each source. `shift(source)` defaults to +1σ and always starts from the nominal scale.

```python
def fit(sample):
    term = ld.NLL(model, data=sample, accepted_mc=accmc)
    return ld.Likelihood([term]).fit()


central = fit(variations.nominal)
fits = {}
for source in variations.sources:
    print(source.assignment_id, source.region.name, source.factor, source.error)
    fits[source] = (
        fit(variations.shift(source, sigma=1.0)),
        fit(variations.shift(source, sigma=-1.0)),
    )
```

For example, shifting a TAGM source moves the TAGM sidebands of every run sharing that assignment. Both TAGH regions and runs with a different assignment keep their nominal weights, even if the constants happen to agree. Choose how to combine the fit shifts according to the correlations in your analysis.

Calibrated variations require a scale assignment for every run and finite, nonnegative errors for all three regions. The ordinary `subtract_accidentals()` call still permits a unity fallback. Setting `calibrated=False` on `RFConfig` gives identical weights in all views and an empty `sources` tuple.

### Reuse a selection in fits and bootstraps

Construction scans the input once to resolve calibrations and select combos across batch boundaries. The views share the selected row indices and refer back to the original dataset. Keep its contents and row order stable. Reading a histogram can traverse that input again. Both APIs pass `cache="fastest"` through to laddu by default, so a prepared likelihood can reuse data that fit in memory. Use `cache="streaming"` to stream evaluations or `cache="resident"` to require in-memory evaluation.

For paired bootstrap fits, call `sample.bootstrap(seed=seed)` on each view with the same seed. The shifted weight is already part of the dataset when laddu applies the shared source-entry multiplier. A resampled event with multiplicity zero stays at zero in every variation.

## Count events and weights

Cut flow counts distinct exact source-entry keys and surviving combos in each stage. It uses `run_number` and `source_file` in the key when present. If you combine several files from the same run, assign each file a distinct exact integer `source_file` column before combining them, since source entries are numbered within a tree. This same key determines which output combos share a laddu bootstrap multiplier.

The weight totals use effective combo weights. `sumw` is the signed total and `sumw2` is the sum of squared combo weights. A variance calculation that first sums weights within each source entry is a different quantity.

Set `log_y=True` for base-10 axes. On a log plot, zero and negative values appear as colored labels at the bottom of their panel. [Cut-flow plots](plotting.md#cut-flow)
