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
