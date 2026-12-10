# Standalone event generation

Generation consumes a versioned JSON manifest, validates it against the shipped schema, compiles the requested channel, and writes HDDM transactionally.

The writer uses the Hall D simulation schema and bindings generated with
hddm-rs 0.3. It writes the plain HDDM stream for use with simulation tools.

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

If you already have calibrated tagged-flux histograms, pass a `dict[int, gluex.Histogram]` in place of the query. All histograms must cover the same photon-energy window. A query-backed plan retains its calibration `provenance` and run `report`. Each run entry shows `flux_source_run` so you can identify any explicit fallback.

## Generate HDDM files from a plan

Pass the same `GenerationConfig` you would use for a single run. Each file uses the plan's run number, event count, and seed. The plan's beam spectrum sets the energy support and proposal density. laddu corrects for that density during unweighting, so the accepted events follow the configured model and phase space over the supported energies. [Single-file generation](#generate-events)

```python
outputs = plan.run(config, output_dir="mc")
for run_number, output in outputs.items():
    print(run_number, output.path, output.report["produced"])
```

The output directory is created if needed. Each positive allocation produces one `run_<number>.hddm` file. Destinations are checked before generation starts. Pass `force=True` to replace existing files. Each file is published atomically. If a run fails, previously completed files remain available and an existing destination for the failed run is preserved.

## Check the extraction with a toy acceptance

Run the example from the repository root. [Example source](../examples/run_generation_closure.rs)

```console
cargo run --example run_generation_closure
```

The example injects a cross section of 50 pb for two simulated runs with exposures of 40 and 60 pb⁻¹. The run plan generates 2,000 and 3,000 pseudo-data events, respectively. An independent MC plan generates 10,000 events per run. Both plans write HDDM files in a temporary directory.

The example reads the files back and accepts each event with a probability that rises linearly from 15% at 8.2 GeV to 65% at 8.8 GeV. The two runs populate different energy bins, so they have different efficiencies. The extraction estimates each efficiency from the independent MC. It uses laddu's absolute-rate cross section with the analytic fit for a constant intensity, then combines the runs using their exposures.

The example propagates counting uncertainties from the pseudo-data selection and the MC efficiencies. It prints the recovered cross section and exits with an error if it differs from the injected value by more than four standard deviations.
