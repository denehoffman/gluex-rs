# Standalone event generation

Generation consumes a versioned JSON manifest, validates it against the shipped schema, compiles the requested channel, and writes HDDM transactionally.

## Inspect and validate the format

```console
gluex gen schema --output generation.schema.json
gluex gen check examples/generation/piplus-neutron.json --json
```

Unknown fields and invalid particle/channel relationships are rejected before event generation.

## Generate events

```console
gluex gen run examples/generation/piplus-neutron.json \
  --events 10000 \
  --run-number 90000 \
  --seed 42 \
  --output events.hddm \
  --report events.report.json
```

The seed is deterministic. If `--output` is omitted, the manifest name is reused with an `.hddm` suffix. Existing output or report files require `--force`.

For model-free channels, the generator uses a certified rejection bound. Model-backed channels may estimate a bound from pilot proposals. The JSON report records the bound, proposal counts, updates, and proof metadata; keep it with the generated sample.

Use `--max-weight` only when you intentionally override automatic envelope construction. If a manual envelope is exceeded, generation grows it and emits a warning rather than silently biasing the sample.

## Plan events by run

Pass a luminosity query to `gluex.generation.RunPlan` to use calibrated tagged flux for each run. The first and last histogram edges define the photon-energy window in GeV. Include the intermediate edges you want for each run's beam spectrum.

```python
import gluex

gx = gluex.connect(rcdb="rcdb.sqlite", ccdb="ccdb.sqlite")
runs = gx.runs.select([50685, 50697]).collect()
flux = gx.luminosity(
    runs,
    reconstruction=gluex.RunPeriod("2018-08").rest(2),
    edges=[8.2, 8.3, 8.4, 8.5, 8.6, 8.7, 8.8],
)
plan = gluex.generation.RunPlan(flux, events=100_000, seed=42)

for run in plan.runs:
    print(run.run_number, run.events, run.seed, run.beam_spectrum.counts)
```

An integer `events` distributes the total in proportion to the integrated tagged flux. The planner rounds each share down, then assigns the remaining events to the largest fractional shares, breaking ties by ascending run number. Runs assigned zero events remain visible in `plan.runs`. Each run's seed depends on the master seed and the run number, so reordering or selecting a subset of the runs preserves their seeds.

Pass a dictionary with a count for every run used by the query to choose the allocation yourself. A count of zero keeps the run visible in the plan. Each run still uses its own beam spectrum.

```python
plan = gluex.generation.RunPlan(flux, events={50685: 60_000, 50697: 40_000}, seed=42)
```

If you already have calibrated tagged-flux histograms, pass a `dict[int, gluex.Histogram]` in place of the query. All histograms must cover the same photon-energy window. A query-backed plan retains its calibration `provenance` and run `report`. Each run entry shows `flux_source_run` so you can identify any explicit fallback. Building a plan only prepares the inputs for generation.
