# Event file I/O

The Python readers return `laddu.Dataset` objects. The AmpTools, FSRoot, and PAWIAN writers accept datasets, including selected or reweighted views, and return laddu's `WriteResult` with output paths and event counts.

```python
import gluex

data = gluex.io.read_pawian(
    "events.dat", particles=3, weights=True, polarization=True,
)
result = gluex.io.write_fsroot(data, "events.root")
print(result.paths, result.events)
```

For repeated conversions, construct a reusable laddu format specification. These specifications also work with `laddu.io.convert` and `Dataset.write_to`:

```python
import laddu

pawian = gluex.io.pawian_format(particles=3, weights=True)
fsroot = gluex.io.fsroot_format(prefix="K")
result = laddu.io.convert(
    "events.dat", "events.root", reader=pawian, writer=fsroot,
)
data = fsroot.read("events.root", cache="streaming")
data.write_to(gluex.io.pawian_sink("copy.dat", weights=True))
```

FSRoot and AmpTools use ROOT trees named `nt` and `kin` by default. AmpTools momentum and weight branches must be `Float_t`. Both readers infer particle counts from the file.

### ROOT compatibility

Rust and Python use froot for all ROOT input and output. No extra Python
packages are required for ROOT files. The test suite includes FSRoot and
AmpTools trees from ROOT 6.40 with `TStreamerInfo` version 10.

Starting with froot 0.1.1, the reader accepts both terminal offsets found
in counted-array baskets. The last slot can be zero or the end of the
basket data (`fLast`). This includes older AmpTools files written by the
Python writer. Other terminal offsets are rejected.

### Batches and output files

FSRoot and AmpTools readers assemble batches of up to 4,096 events and honor smaller `chunk_size=` values passed to `data.batches()`. Use `cache="streaming"` to consume batches directly. Each branch used by the reader must agree with the tree's entry count. AmpTools also checks each final-state array against `NumFinalState` for the same entry. An absent default weight branch gives every event unit weight. Errors identify the file, tree, branch, and affected zero-based entry when known.

The AmpTools, FSRoot, PAWIAN, and HDDM sinks write to temporary files beside their destinations and publish each file atomically after finalization. On failure or cancellation, the sink discards the temporary file and leaves the destination as it was.

## PAWIAN events

PAWIAN text uses whitespace between fields. One event can span several lines,
and one line can contain multiple events. Give `read_pawian()` and
`pawian_format()` the number of particles or their names in file order so
they can determine where each event ends.

```python
data = gluex.io.read_pawian("events.dat", particles=3, weights=True)
gluex.io.write_pawian(data, "copy.dat", weights=True)
```

With `particles=3`, the reader labels the particles `final_1`, `final_2`
and `final_3`. A reusable format also checks the inferred count when writing.
Use `final_state_names=` to label the input and select the output columns
in a specific order. If you supply both options, their counts must agree.

```python
fmt = gluex.io.pawian_format(
    final_state_names=["proton", "k_short_1", "k_short_2"],
    weights=True,
    polarization=True,
)
events = fmt.read("polarized.dat", cache="streaming")
fmt.write(events, "selected.dat")
```

`write_pawian()` and `pawian_sink()` no longer take `particles=`. They use
consecutive `final_1`, `final_2`, … columns in numeric order or a single
named particle. The beam and target are excluded. For multiple custom
columns or a dataset that includes reconstructed parents, specify
`final_state_names=` to choose the particles and their order.

| `weights` | Reading | Writing |
| --- | --- | --- |
| Omitted or `None` | Assume no weight field | Omit weights only if every weight equals 1. A non-unit weight raises an error. |
| `True` | Read a leading weight per event | Write one leading weight per event, including signed weights. |
| `False` | Assume no weight field | Explicitly discard finite weights. |

The reader and writer check that weights and selected momentum components
are finite. The writer checks weights even when discarding them and checks
momentum after unit conversion. Errors identify the file, zero-based event
index, and field. A failed write leaves the previous file intact.

With `polarization=True`, the polarization fraction and angle in radians
follow the optional weight. The default four-vector order is
`order="px_py_pz_e"` in `unit="GeV"`. You can also select
`order="e_px_py_pz"` and `unit="MeV"`. The reader checks momentum balance
and reconstructs a photon along positive Z and a stationary proton target.

Use `cache="streaming"` and pass `chunk_size=` to `data.batches()` to
consume up to 4,096 events at a time. An incomplete or malformed event
raises when the reader reaches its batch.

## FSRoot events

`gluex.io.read_fsroot()` looks for the beam (`PB`) and complete numbered
four-vectors (`P1`, `P2`, …) in the selected tree. It uses branch names,
so even an empty tree describes its final state. The default laddu columns
are `beam`, `target`, `final_1`, `final_2`, and so on. The reader supplies a
stationary proton target.

```python
data = gluex.io.read_fsroot("events.root")
gluex.io.write_fsroot(data, "copy.root")
```

Use `prefix="K"` for a set of branches such as `KEnP1`, `KPxP1`, `KPyP1`
and `KPzP1`. The prefix also applies to the beam. Other prefixes and
daughter labels such as `P3a` and `P3b` do not add numbered particles.
Missing components, gaps in the numbering and duplicate input branches
used by the reader raise errors.

```python
fmt = gluex.io.fsroot_format(
    final_state_names=["proton", "pi0"],
    prefix="K",
    weight_branch="sWeight",
)
data = fmt.read("weighted.root")
fmt.write(data, "selected.root")
```

This labels `P1` as `proton` and `P2` as `pi0`. When reading, the list
must cover every numbered particle. When writing, it selects and orders
the columns to export. Without a list, the writer uses consecutive
`final_1`, `final_2`, … columns in numeric order or a single named particle.
Specify the list when the choice is ambiguous. The FSRoot functions no
longer take `particles=`.

By default the reader uses `weight` if present and unit weights otherwise.
An explicit `weight_branch=` must exist, even when set to `"weight"`.
The writer uses the same name and defaults to `weight`. Choose a name
distinct from the momentum branches. The prefix never applies to weights.

The reader accepts scalar `Float_t` and `Double_t` branches in the same tree.
The writer uses `Double_t` for all momentum components and weights.
[FSRoot tree conventions](https://github.com/remitche66/FSRoot/blob/8ade73a557abcdeb8a8b3507ab445819c0158e16/Documentation/FSRoot.tex#L127-L139)
describe doubles as the usual precision. Use expressions such as `MASS2(1,2)`
in FSRoot to compute squared invariant masses from the stored four-vectors.

The FSRoot writer processes one batch at a time. Set `chunk_size=` on
`write_fsroot()` or `fsroot_sink()` to control the batch size.

## AmpTools events

`read_amptools()` takes the particle count from the first event's
`NumFinalState` and checks it on every subsequent event, including across
batches. The columns are `beam`, `target`, `final_1`, `final_2`, and so on.
Supply `final_state_names=` in reaction order to label the slots or to read
an empty tree. The AmpTools functions no longer take `particles=`.

```python
data = gluex.io.read_amptools("data.root")
weighted = gluex.io.read_amptools("weighted.root", weight_branch="sWeight")
gluex.io.write_amptools(weighted, "standard.root")
```

By default the reader uses `Weight` if present and unit weights otherwise.
An explicit `weight_branch=` must name a separate, existing `Float_t`
branch. This also applies to `weight_branch="Weight"`. For a reusable
format, use `gluex.io.amptools_format(input_weight_branch="sWeight")`.
This setting only affects reads. The writer always stores the selected
signed weights in `Weight`.

The writer recognizes consecutive
`final_1`, `final_2`, … columns in numeric order or a single named particle.
If several custom columns are present, specify which ones to include in
reaction order. This avoids accidentally writing reconstructed parents.

```python
names = ["recoil", "k_plus", "k_minus"]
kaons = gluex.io.read_amptools("kaons.root", final_state_names=names)
result = gluex.io.write_amptools(kaons, "events.root", final_state_names=names)
```

`gluex.io.amptools_format()` works as both `reader=` and `writer=` in
`laddu.io.convert()`. Use `tree=` to change the tree name and pass
`chunk_size=` to the conversion to control the number of events per batch.
The writer stores beam and final-state four-vectors and weights as `Float_t`.
The four final-state arrays share the `Int_t` count branch `NumFinalState`.
[GlueX AmpTools writer](https://github.com/JeffersonLab/halld_sim/blob/5ffd9a1ded7c787160b452d02b1cdd33c69a3785/src/libraries/AMPTOOLS_DATAIO/ROOTDataWriter.cc#L24-L34)

For a single-reaction AmpTools config, use
`config.reaction().event_format()`. For a simultaneous fit, use
`config.reaction("EtaPi0").event_format()` with the desired reaction name.
The format follows the particle count and order in the `reaction` directive
and assigns the column names used by the translated model.
[AmpTools config guide](amptools.md)

By default, the reader and writer treat all beam components as physical momentum. With `pol_in_beam=True`, the writer uses the dataset's `polarization_fraction` and `polarization_angle` columns to store `P cos(φ)` and `P sin(φ)` in `Px_Beam` and `Py_Beam` for the AmpTools `Zlm` convention. Reading with that option decodes the polarization and reconstructs a photon beam along positive Z using the stored energy.

## GlueX Analysis Trees

If you have the ReactionFilter config, build a schema from the reaction and the inspected tree. The dataset and `reaction.to_laddu()` use the same particle names. [ReactionFilter guide](channels.md)

```python
import gluex
import laddu

reaction = gluex.channels.Reaction(path="launch.conf", reaction=1)
tree = gluex.io.inspect_tree("analysis.root")
schema = gluex.io.AnalysisTreeSchema(reaction=reaction, tree=tree)
data = gluex.io.read_analysis_tree("analysis.root", schema=schema)
data.write_to(laddu.ParquetSink("analysis.parquet"))
```

The factory checks particle positions, species, and parent links against the tree metadata. It projects the beam and detected final particles, using fitted four-vectors by default. Pass `kinematics=gluex.io.AnalysisTreeKinematics.Measured` for measured four-vectors. Every projected slot must supply the chosen source. You can reuse the schema across files from the same reaction. The reader resolves the branches against each file's metadata.

### Selecting combinations while reading

Pass `cuts=` to keep only combinations that satisfy every requested cut.
Omit it to read all combinations. The reader skips decoding the remaining
particle vectors for entries where no combination passes.

```python
cuts = gluex.io.AnalysisTreeCuts(
    max_chi2_ndf=50.0,
    fitted_beam_energy=(8.2, 8.8),
)
data = gluex.io.read_analysis_tree("analysis.root", schema=schema, cuts=cuts)
data.write_to(laddu.ParquetSink("selected.parquet"))
```

You can also request either cut on its own. Supply at least one when
constructing `AnalysisTreeCuts`.

```python
quality = gluex.io.AnalysisTreeCuts(max_chi2_ndf=20.0)
energy = gluex.io.AnalysisTreeCuts(fitted_beam_energy=(8.2, 8.8))
```

| Keyword | Selection |
| --- | --- |
| `max_chi2_ndf` | Require positive `NDF_KinFit`, nonnegative `ChiSq_KinFit` and a finite χ²/NDF strictly below the limit. |
| `fitted_beam_energy` | Require the energy of `ComboBeam__P4_KinFit` in the given interval in GeV, including both endpoints. |

Each cut reads its own inputs even if the schema omits them. The schema
still controls the output. For instance, the energy cut uses the fitted
beam even when you project only the measured beam.

Surviving combinations keep their original order, `source_entry`,
`combo_index` and `beam_index`. If only combo 2 of an event passes, its
output row still has `combo_index=2` and points to the same shared beam
and particle measurements. If several combinations pass, all survive.
You can apply [hybrid accidental subtraction](selection.md) afterwards.

### Explicit projections

Use an explicit schema for trees without reaction metadata or to mix measured and fitted four-vectors in one projection. Inspect the tree to see which fields it supplies.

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

If a file contains multiple TTrees, pass `tree=` to select one. The reader loads projected branches in blocks of tree entries and streams one row per selected combination in the original tree-entry and combination order. It uses each combination's indices to look up shared measured vectors. Each row carries exact integer `run_number`, `event_number`, `source_entry`, `combo_index`, and `beam_index` columns. The zero-based source entry identifies the parent event within the input file and tree.

The schema includes available standard fields by default, including fit χ² and NDF, measured RF and beam timing, measured beam position and energy, and target-center Z. The `BeamEnergy` field gives `beam_energy_measured` even if the schema uses a fitted beam four-vector. Inspect `tree.available_standard_fields` to see what the file supplies. Pass an explicit list of `AnalysisTreeStandardField` values to `standard_fields=` to select a subset. [Accidental subtraction](selection.md)

### Positions and scalar measurements

The read-only `AnalysisTreeInspection` returned by `inspect_tree` lists the
available `branches` and `particles`. Pass it as `tree=` to a reaction schema
to check the topology. For files with multiple trees, use
`inspect_tree(path, tree=name)` and pass `tree=tree.name` to the reader.

Use `x4s` for space-time positions and `scalars` for individual measurements.
Both work with a reaction or with explicit `p4s`. This example writes one
row per combination, including the measured proton vertex and its CDC energy loss.

```python
import gluex
import laddu

path = "analysis.root"
tree = gluex.io.inspect_tree(path)
schema = gluex.io.AnalysisTreeSchema(
    reaction=gluex.channels.Reaction("1_14__16_16_14"),
    tree=tree,
    x4s={
        "primary": tree.beam.fitted_x4,
        "decay": tree.particles["DecayingKShort1"].x4,
        "proton_vertex": tree.particles["Proton"].measured_x4,
    },
    scalars={
        "sigma": "DecayingKShort1__PathLengthSigma",
        "proton_dedx": gluex.io.AnalysisTreeScalar(
            "ChargedHypo__dEdx_CDC", index_branch="Proton__ChargedIndex"
        ),
    },
)
data = gluex.io.read_analysis_tree(path, schema=schema)
data.write_to(laddu.ParquetSink("flat.parquet"))
```

The particle properties select the corresponding tree branches.

| Property | Source | Availability check |
| --- | --- | --- |
| `fitted_x4` | The fitted `__X4_KinFit` for this combination | `has_fitted_x4` |
| `measured_x4` | The particle's `__X4_Measured`, using its beam, charged or neutral index when shared | `has_measured_x4` |
| `x4` | The particle's `__X4`, such as a decay vertex | `has_x4` |

Requesting an unavailable position raises an error. For other branch names,
use `gluex.io.AnalysisTreeX4(branch, index_branch=...)` directly. Each position
becomes four scalar columns in the tree's original units. For example,
`decay` gives `decay_t`, `decay_x`, `decay_y` and `decay_z`. Only momenta
appear in `data.p4_names()`.

A branch name in `scalars` reads the value at the combination index.
`AnalysisTreeScalar` can use a different index for a shared measurement.
If two combinations both have `Proton__ChargedIndex = 4`, both rows get
`ChargedHypo__dEdx_CDC[4]`, even when their `sigma` values differ.

When ROOT declares a count branch, the reader checks it before streaming.
Direct fields and index branches must use `NumCombos`. For a standard
`__BeamIndex`, `__ChargedIndex` or `__NeutralIndex`, the shared values must
use `NumBeam`, `NumChargedHypos` or `NumNeutralHypos`, respectively.
The reader checks array lengths and index bounds while reading, including
for object arrays without a declared count branch.

Choose scalar names that survive a laddu Parquet round trip. The schema
reserves `weight`, existing fields, and the component names of projected
momenta, such as `beam_px`. It also rejects a complete group like
`other_e`, `other_px`, `other_py`, `other_pz` because laddu would read it as a
four-momentum. An individual `other_px` is fine when there is no `other`
momentum.

## GlueX Thrown Trees

Use the same ReactionFilter reaction to select generated four-vectors.

```python
schema = gluex.io.ThrownTreeSchema(reaction=reaction)
generated = gluex.io.read_thrown_tree("thrown.root", schema=schema)
```

The factory selects the stored beam and the reaction's known products, including stored decay parents and particles marked as missing in the Analysis Tree. It skips the stationary target and the unspecified inclusive system `m0`. Direct production products require no stored parent. Daughters require the corresponding parent slot, even when the tree lists the daughter first. Use an explicit schema when the generator or tree writer omits an intermediate particle in the reaction.

### Select one decay in a mixed sample

`exclusive=True` requires the complete stored reaction, including each parent's direct daughters. For example, the default decay of each short-lived neutral kaon in this reaction is π⁺π⁻.

```python
reaction = gluex.channels.Reaction("1_14__16_16_14")
thrown_schema = gluex.io.ThrownTreeSchema(
    reaction=reaction,
    exclusive=True,
    project=["beam", "k_short_1", "k_short_2", "proton"],
)
generated = gluex.io.read_thrown_tree("thrown.root", schema=thrown_schema)
```

Here both kaons must have their own charged pair. A neutral decay, wrong parent, missing particle or extra particle excludes the entire event. Bad array lengths and invalid parent indices remain errors. Exclusive selection requires a fully specified reaction without an inclusive `m0` slot. The default remains strict projection, which reports missing or ambiguous matches.

`project` chooses the four-vectors to return in order. The reader still checks the complete topology. Omit it for all slots or use `project=[]` to read just the identifiers and weights. The original zero-based `source_entry` can have gaps after filtering.

For an explicit schema, `p4.beam()` selects the stored beam four-vector and `p4.particle()` selects a species using `gluex.Particle`.

### Select a decay product with `parent=`

Use `parent=` to put daughters of a particular stored parent into named output columns. A native Thrown Tree stores `Thrown__ParentIndex` alongside `Thrown__PID` and `Thrown__P4`. A parent index points to another entry in the same event's thrown-particle array. A value of `-1` means the tree has no stored parent link for that particle, which includes parents omitted by the writer. [GlueX Thrown Tree format](https://halldweb.jlab.org/wiki/index.php/Analysis_TTreeFormat#Thrown_Products)

In a `K_S K_S` event, use the key of another schema slot as `parent=` to bind each `π⁺` to its own kaon. The reader resolves those links during conversion. The output carries the selected four-vectors under the names you gave them. The raw parent indices and decay graph are omitted from the laddu dataset and Parquet output.

```python
import gluex
import laddu

p4 = gluex.io.ThrownTreeP4
schema = gluex.io.ThrownTreeSchema(
    p4s={
        "beam": p4.beam(),
        "recoil": p4.particle(gluex.Particle.Proton),
        "ks_first": p4.particle(gluex.Particle.KShort),
        "ks_second": p4.particle(gluex.Particle.KShort),
        "pi_plus_from_first": p4.particle(gluex.Particle.PiPlus, parent="ks_first"),
        "pi_plus_from_second": p4.particle(gluex.Particle.PiPlus, parent="ks_second"),
    },
)
data = gluex.io.read_thrown_tree("thrown.root", schema=schema)
data.write_to(laddu.ParquetSink("thrown.parquet"))
```

The two kaon slots require exactly two `K_S` matches and receive them in each event's stored particle order. The labels distinguish two interchangeable slots. Their assignment can swap if the writer changes the particle order. Each pion slot follows its selected kaon even if the pion and kaon appear far apart in the array.

If you declare one slot and two particles match it, the reader reports an ambiguity. Declare both slots for interchangeable particles, or use `parent=` when a stored decay link distinguishes the particle you want. Apply kinematic selections to the named columns after reading.

The reader streams one row per event and preserves `run_number`, `event_number`, and zero-based `source_entry` as exact integers. It uses `MCWeight` when present and unit weights otherwise. As with Analysis Trees, omit `tree=` when the file contains a single `TTree`. Use `inspect_tree(path).has_thrown_kinematics` to check for the event-local particle branches.

## Link accepted and thrown MC

Pass the Analysis Tree and Thrown Tree schemas to `read_linked_mc()` to get two datasets, accepted first. By default, matching uses `(run_number, event_number)` and requires those keys to be unique within each input.

```python
import gluex

accepted, thrown = gluex.io.read_linked_mc(
    accepted="accepted.root",
    thrown="thrown.root",
    accepted_schema=accepted_schema,
    thrown_schema=thrown_schema,
)
```

Each accepted combination has a `uint64` column named `generated_source_entry`. Its value is the matching row's `source_entry` in the selected Thrown Tree. Multiple combinations from the same accepted entry share that value. Both datasets retain their own `source_entry`. By default every generated event is returned. With an exclusive thrown schema, the reader first resolves links against the full generated tree. It then drops every accepted combination linked to a rejected entry, even if another generated event shares the same event number. Generated events with no accepted combinations remain available when they satisfy the reaction.

If a production merged subfiles with overlapping event numbers, pass `match_by=gluex.io.MCMatch.by_truth_kinematics()`. That compares the stored thrown products among candidates with the same run and event numbers. It matches four-vectors by PDG ID and allows identical particles to appear in different orders. Per component, the tolerance is `1e-5` GeV plus `1e-6` times the magnitude of the generated component. Matching uses the embedded truth independently of the four-vectors you choose for output.

Matching runs before either dataset is returned and raises an error if an accepted entry has no unique generated parent. The output datasets then stream normally. Pass `accepted_tree=` or `thrown_tree=` for inputs with multiple TTrees.

## Distributed I/O with MPI

Install an MPI implementation and its development headers, then add the optional laddu MPI backend to the same Python environment as gluex-rs. The [package metadata](../pyproject.toml) lists the supported laddu versions. [laddu MPI installation](https://github.com/denehoffman/laddu/blob/v0.35.2/docs/installation.md#mpi-installation)

```sh
uv add "laddu[mpi]"
```

Save this example as `convert_events.py` beside a weighted PAWIAN file named `events.dat` with three final-state particles per event. Every rank uses the same execution configuration.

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

`output="auto"` writes one file per rank. If a rank fails, files already completed by other ranks may remain. With `output="single"`, rank zero receives a stream of batches and writes one file. The gluex-rs readers use laddu's generic partitioning, which scans the input on each rank.
