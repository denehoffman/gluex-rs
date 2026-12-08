# Cut flow and RF accidental subtraction

Apply reaction cuts to a flattened Analysis Tree with laddu, then pass the selected dataset to `gluex.selection.subtract_accidentals()`. Pass the result and earlier datasets to the cut-flow plot in selection order. [Reading an Analysis Tree](format-io.md#gluex-analysis-trees)

```python
import gluex
import matplotlib.pyplot as plt

weighted, rf_report = gluex.selection.subtract_accidentals(
    quality_selected,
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

The default sidebands are `-4, -3, -2, 2, 3, 4`. Match the configured coverage to your tree production. Use `max_side_bucket=` for the outer limit and `skip_buckets=` for signed indices to exclude. An empty tuple includes the adjacent peaks. For example, the following configuration uses `-3, -2, 2`.

```python
rf = gluex.selection.RFConfig(max_side_bucket=3, skip_buckets=(-1, 1, 3))
weighted = gluex.selection.subtract_accidentals(quality_selected, rf=rf)
```

For each combo, subtract the measured RF time and the beam-to-target Z correction from the measured beam time. Divide that delay by the run's bunch period and take `floor(delay / period + 0.5)` to get the signed bucket. Prompt weights are unchanged. Multiply each included sideband weight by `-scale / len(rf.side_buckets)`. The denominator counts configured buckets, including those with zero surviving combos. [Hall D timing and scale conventions](https://github.com/JeffersonLab/gluex_root_analysis/blob/master/libraries/DSelector/DAnalysisUtilities.cc#L615-L780)

## Resolve RF calibrations

Pass an existing `session=gluex.GlueX(ccdb=...)` or set `CCDB_CONNECTION`. The period comes from `/PHOTON_BEAM/RF/beam_period`. The scale comes from `/ANALYSIS/accidental_scaling_factor` and uses the measured beam energy to choose the low TAGH, TAGM, or high TAGH region. A missing scale assignment uses unity. `RFConfig(calibrated=False)` also uses unity while still resolving the period. Use `variation=` and `as_of=` on `RFConfig` to pin the calibration view.

Without a CCDB period, supply `RFConfig(period_ns=...)` using the value for your run. If a flattened file lacks target-center Z, set `target_center_z=` on the same configuration using the target-center value in cm. If a calibrated sample was flattened without `beam_energy_measured`, include `gluex.io.AnalysisTreeStandardField.BeamEnergy` when reading the tree.

## Count events and weights

Cut flow counts distinct exact source-entry keys and surviving combos in each stage. It uses `run_number` and `source_file` in the key when present. If you combine several files from the same run, assign each file a distinct exact integer `source_file` column before combining them, since source entries are numbered within a tree. This same key determines which output combos share a laddu bootstrap multiplier.

The weight totals use effective combo weights. `sumw` is the signed total and `sumw2` is the sum of squared combo weights. A variance calculation that first sums weights within each source entry is a different quantity.

Set `log_y=True` for base-10 axes. On a log plot, zero and negative values appear as colored labels at the bottom of their panel. [Cut-flow plots](plotting.md#cut-flow)
