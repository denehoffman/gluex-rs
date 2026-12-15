# Production dataset paths

Use `gluex.datasets.Production` to find merged Analysis Tree files on a local
or mounted filesystem. Give it the root above the `RunPeriod-YYYY-MM`
directories, the run period, and the analysis production version.

```python
import gluex
from gluex.datasets import Production

production = Production(
    root="/cache/halld",
    period=gluex.RunPeriod("2017-01"),
    version=72,
)
paths = production.data(stem="tree_ksks__B4_M16", runs=[30280, 30279])
```

The result is a list of `pathlib.Path` objects in ascending run order, with
one file per distinct run. In this example the first file is
`/cache/halld/RunPeriod-2017-01/analysis/ver72/tree_ksks__B4_M16/merged/tree_ksks__B4_M16_030279.root`.
Spell the published stem exactly, including its flag order. Leave the run
suffix and `.root` extension out of `stem=`. The version here selects the
`analysis/ver##` directory. Choose the REST reconstruction separately when
querying calibrations. [Hall D Data Management Plan](https://sci-software.jlab.org/data-management-plans/Data_Management_Plan_Hall-D.pdf#page=2)

Omit `runs=` to discover all files named `<stem>_<six-digit run>.root` in the
merged directory. A missing directory or an absent requested file raises
`FileNotFoundError` with the path. An existing directory with no matching
files returns an empty list when discovering files.

Pass an individual result to `gluex.io.inspect_tree(paths[0])` or
`gluex.io.read_analysis_tree(paths[0], schema=schema)`. The reader's `tree=`
selects a TTree inside that file. [Tree I/O guide](format-io.md#gluex-analysis-trees)

## Accepted and thrown simulation

For productions using the per-run `flat_MC` layout, give the campaign tag
and select the MC version when building the production.

```python
simulation = Production(root="/cache/halld", period=gluex.RunPeriod("2017-01"), version=2)
accepted = simulation.accepted_mc(stem="tree_ksks__B4_M16", tag="phasespace", runs=[31057])
thrown = simulation.thrown_mc(tag="phasespace", runs=[31057])
```

The accepted paths are under `flat_MC/ver02/trees/<stem>_<tag>/` and the thrown
paths under `flat_MC/ver02/thrown/`. Supply the published tag exactly. Use
these methods independently if you only need one sample.

### Pair files by run

Use `linked_mc` when you need both samples. It returns a list of
`(accepted_path, thrown_path)` tuples in ascending run order. Each
distinct run appears once. Without `runs=` the two samples must cover
the same runs. For example, if the accepted files cover 31057 and 31058
and the thrown files cover 31057 and 31059, the lookup raises
`FileNotFoundError` listing the missing accepted run 31059 and missing
thrown run 31058. Pairing two independently sorted lists would silently
combine different runs.

Pass `runs=[31057]` to require only that run. With your accepted and thrown
schemas, read the events in each file pair as follows.

```python
pairs = simulation.linked_mc(stem="tree_ksks__B4_M16", tag="phasespace", runs=[31057])
for accepted_path, thrown_path in pairs:
    acc, gen = gluex.io.read_linked_mc(
        accepted=accepted_path,
        thrown=thrown_path,
        accepted_schema=accepted_schema,
        thrown_schema=thrown_schema,
    )
```

`linked_mc` checks filenames without opening the trees. The reader
matches events and preserves combination identities. For productions
that reuse event numbers within a run, pass
`match_by=gluex.io.MCMatch.by_truth_kinematics()` to `read_linked_mc`.
[Linked MC guide](format-io.md#link-accepted-and-thrown-mc)

## Rucio analysis inventory

Use the published Rucio reaction directory name to construct a dataset DID.
A configured JLab Rucio client can list the files in that dataset.

```python
from gluex.rucio import AnalysisDataset

dataset = AnalysisDataset(period=gluex.RunPeriod("2019-11"), version=1, reaction="omegapi_prime")
print(dataset.did)
files = dataset.files(client)
```

The example DID is `ana:/RunPeriod-2019-11/analysis/ver01/omegapi_prime/merged`.
`files` contains file DIDs, which retain their catalog names. Use your Rucio
client or site tools to resolve replicas and stage the files.
[GlueX Rucio namespace](https://pages.jlab.org/physdiv/jlab-rucio/jlab-rucio-doc/userdocs/namespace/)
