# Event file I/O

The Python readers return `laddu.Dataset` objects. The FSRoot and Pawian writers accept datasets, including selected or reweighted views, and return laddu's `WriteResult` with output paths and event counts. AmpTools currently has a reader only.

```python
import gluex

data = gluex.io.read_pawian(
    "events.dat", particles=3, weights=True, polarization=True,
)
result = gluex.io.write_fsroot(data, "events.root", particles=3)
print(result.paths, result.events)
```

For repeated conversions, construct a reusable laddu format specification. These specifications also work with `laddu.io.convert` and `Dataset.write_to`:

```python
import laddu

pawian = gluex.io.pawian_format(particles=3, weights=True)
fsroot = gluex.io.fsroot_format(particles=3, prefix="kin_")
result = laddu.io.convert(
    "events.dat", "events.root", reader=pawian, writer=fsroot,
)
data = fsroot.read("events.root", cache="streaming")
data.write_to(gluex.io.pawian_sink("copy.dat", particles=3, weights=True))
```

`gluex.io.amptools_format(particles=3, pol_in_beam=True)` provides a reusable AmpTools reader. This option decodes beam `px` and `py` using the Zlm polarization convention. Normal mode preserves beam momentum.

FSRoot and AmpTools use ROOT trees named `nt` and `kin` by default. FSRoot momentum and weight branches must be `Double_t`; native AmpTools momentum branches must be `Float_t`. Pawian has explicit options for event weights, polarization, momentum order, and GeV or MeV units. Its input reader infers a z-axis photon beam and stationary proton target and checks momentum balance. Polarization angles are radians.

## GlueX Analysis Trees

Install `gluex-rs[root-io]` to enable the uproot-backed reader. The reader works without CERN ROOT or PyROOT. Inspect the tree to see its branches, particle slots, and available measured and fitted four-vectors. Then declare the four-vectors you want in the output.

```python
import gluex
import laddu

tree = gluex.io.inspect_tree("analysis.root")
schema = gluex.io.AnalysisTreeSchema(
    p4s={
        "beam": tree.beam.measured,
        "recoil": tree.particles["Proton"].fitted,
    },
)
data = gluex.io.read_analysis_tree("analysis.root", schema=schema)
data.write_to(laddu.ParquetSink("analysis.parquet"))
```

If a file contains multiple TTrees, pass `tree=` to select one. The reader loads projected branches in blocks of tree entries and streams one row per stored combination, in tree-entry and combination order. It uses each combination's indices to look up shared measured vectors. Each row carries exact integer `run_number`, `event_number`, `source_entry`, `combo_index`, and `beam_index` columns. The zero-based source entry identifies the parent event within the input file and tree.

The schema includes available standard fields by default, including fit χ² and NDF, measured RF and beam timing, measured beam position, and target-center Z. Inspect `tree.available_standard_fields` to see what the file supplies. Pass an explicit list of `AnalysisTreeStandardField` values to `standard_fields=` to select a subset.

## Distributed I/O with MPI

Install an MPI implementation and its development headers, then add the optional laddu MPI backend to the same Python environment as gluex-rs. The [package metadata](../pyproject.toml) lists the supported laddu versions. [laddu MPI installation](https://github.com/denehoffman/laddu/blob/v0.31.0/docs/installation.md#mpi-installation)

```sh
uv add "laddu[mpi]"
```

Save this example as `convert_events.py` beside a weighted Pawian file named `events.dat` with three final-state particles per event. Every rank uses the same execution configuration.

```python
import gluex
import laddu

execution = laddu.Execution("cpu", mpi=True, partitioning="contiguous")
pawian = gluex.io.pawian_format(particles=3, weights=True)
data = pawian.read("events.dat", cache="streaming", execution=execution)
result = pawian.write(data, "output.dat", execution=execution, output="auto")
if execution.rank == 0:
    print(result.paths, result.events)
```

```sh
mpiexec -n 2 python convert_events.py
```

`output="auto"` writes one file per rank. With `output="single"`, rank zero receives a stream of batches and writes one file. The gluex-rs readers use laddu's generic row or contiguous partitioning, which scans the input on each rank. AmpTools and FSRoot sources load a complete file per traversal, and the FSRoot sink buffers rows until it writes the ROOT file.
