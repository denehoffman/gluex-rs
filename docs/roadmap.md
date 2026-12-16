# gluex-rs feature and maintenance roadmap

These are proposals for review. The gluex-rs findings are based on source inspection at `5cb8245`. The Python examples are API sketches.

I’d start with the high-impact I/O and luminosity fixes and a small ReactionFilter channel parser. Dataset inventories, the plotting style, and PDG lookups can be useful on their own. A shared `K_S K_S` case can then exercise channel construction, PWA models, AmpTools import, and angular moments.

## Feature candidates

Use public names that describe the operation and take the reaction or topology as input. Record the first supported topologies as implementation scope. Report unsupported cases at the operation that needs them.

### 1. Construct laddu channels from GlueX ReactionFilter syntax

**Implemented parser and channel builder.** Select a reaction by its numeric label, expand decays, retain its optional name, source text and flags, and build a native laddu analysis channel. The Analysis and Thrown Tree schema factories reuse the resolved particle names. [ReactionFilter guide](channels.md)

Treat “GlueX channel syntax” here as the numeric ReactionFilter input used by `halld_recon`. A production string uses `beam_target__products`, and a decay string uses `parent__daughters`. Config files wrap these in `ReactionN` and `ReactionN:DecayK`, with optional `:Flags` and `:Name` entries. The values are GlueX `Particle_t` IDs, so `1` is a photon, `14` is a proton, and `16` is a `K_S`. Add a checked reverse lookup using the numeric table behind `Particle.to_geant3()`. [GlueX ReactionFilter documentation](https://halldweb.jlab.org/wiki/index.php/ReactionFilter), [halld_recon parser and examples](https://github.com/JeffersonLab/halld_recon/blob/master/src/plugins/Analysis/ReactionFilter/DReaction_factory_ReactionFilter.cc#L7-L38), [gluex-rs particle codes](../src/core/particles.rs#L151)

**Approved constructor and selection.** Use `gluex.channels.Reaction` to construct a typed reaction from a config path, a bare production string, or multiline config text. The numeric `reaction` selector refers to the `ReactionN` label in the config. With `reaction=None`, select the sole reaction automatically. For a config with several reactions, require `reaction=` and list the available reaction numbers and names in the error.

**Approved input signature.** Use `Reaction(text: str | None = None, *, path: str | Path | None = None, reaction: int | None = None)`. Require exactly one of `text` and `path`. A positional string is reaction text, and `path=` accepts a string or a `Path`. Raise `TypeError` if both inputs are supplied or both are omitted.

Start with GlueX photoproduction. Preserve the source, ordered particle slots, decays, and flags, and lower the topology to a `laddu.Channel` with stable labels for repeated particles. Resolve raw and fitted four-vector columns separately against an optional dataset or tree schema. Reuse laddu’s channel graph to represent decays with more than two daughters. The existing `GenerationConfig.to_channel` also configures a beam source and production proposal for generation. Those inputs would still come from an explicit generation configuration. [gluex-rs generation builder](../src/generation/config.rs#L452)

**Approved decay expansion.** Automatically apply the defaults from a pinned, supported `halld_recon` revision. Retain the authored input and distinguish explicit decay steps from defaults in the resolved topology. Verify nested and repeated species against the actual parser. The wiki describes one explicit decay per species, while the inspected parser consumes matching explicit decay rows as it walks the graph. [Decay expansion in halld_recon](https://github.com/JeffersonLab/halld_recon/blob/master/src/plugins/Analysis/ReactionFilter/DReaction_factory_ReactionFilter.cc#L233-L253)

**Agreed naming direction.** Derive the same analysis slot names for the laddu channel and both schema factories. Reserve `beam` and `target` for those roles. Derive other base names from the supported particle catalogue and number repeated species in resolved reaction order across production and decay steps. The proposed spelling uses snake case and suffixes such as `k_short_1` and `k_short_2`. If a suffix would collide with a particle base name, use the reserved double underscore separator, for example `helium__3` for the third helium slot. Keep topology position on each slot and use the tree's `PositionToNameMap` to bind ROOT fields when available. Validate unique names across the full supported catalogue and stable order for repeated and nested decays. [gluex-rs particle names](../src/core/particles.rs#L419), [ROOT branch naming and positions](https://github.com/JeffersonLab/halld_recon/blob/master/src/libraries/ANALYSIS/DEventWriterROOT.cc#L348-L471)

**Approved target convention.** The typical GlueX analysis target is a stationary proton. Bind its four-vector as a constant so the channel can infer a different edge using four-momentum conservation. If the reaction names another target, use that species and its mass for the at-rest four-vector. Allow the caller to supply target kinematics for special cases.

**Approved missing and inclusive particle handling.** Preserve `m` markers and distinguish a known missing species from `m0`, an inclusive system of unknown composition. An explicit four-vector binding takes precedence. Otherwise, use laddu's inference when a vertex has one four-vector to solve and the other momenta are known or can be resolved through the channel. Represent `m0` as one edge with no assigned mass. It can provide a missing-mass-squared expression, such as `channel.s("missing")`, when its momentum is resolvable. Report the edge and vertex when the momenta are unresolved or ambiguous. Treat fit flags such as `M16` as metadata about the reconstruction. [ReactionFilter missing-particle syntax](https://halldweb.jlab.org/wiki/index.php/ReactionFilter#Reaction_Definition), [laddu channel momentum inference](https://docs.rs/crate/laddu-physics/0.30.0/source/src/channel/resolution.rs)

Offer tree metadata as a later input for matching named slots to actual branches. ROOT tree basenames such as `ksks__B4_M16` can be aliases or generated names. For reliable topology, resolve the name through the launch configuration or use the available `DReaction` metadata. The tree’s decay map can omit intermediate steps. Validate the proposal on a simple two-body reaction, a nested or three-body decay, and the repeated `K_S` channel before using it to drive PWA or tree ingestion. [Analysis Tree reaction metadata](https://halldweb.jlab.org/wiki/index.php/Analysis_TTreeFormat#TTree_Format:_DReaction_Info)

### 2. Production dataset paths and inventories

**Implemented merged data lookup.** `Production.data()` discovers local per-run files or checks explicit run numbers and returns the paths in run order. The local `K_S K_S` inventory follows the same naming convention in 2017-01 ver72, 2018-01 ver22, 2018-08 ver19, and 2019-11 ver04. [Dataset guide](datasets.md), [Hall D Data Management Plan](https://sci-software.jlab.org/data-management-plans/Data_Management_Plan_Hall-D.pdf#page=2)

**Approved entry point and scope.** Use `gluex.datasets.Production(root=..., period=..., version=...)` to capture the storage root, `RunPeriod`, and analysis production version. Start with `production.data(stem=..., runs=...)` for files on a local or mounted filesystem. The production `ver##` is independent of the REST reconstruction version. Track Rucio integration separately.

**Approved dataset identifier.** Use the exact production stem, such as `tree_ksks__B4_M16`, without a run suffix or `.root` extension. Preserve the published flag order as part of that stem. The reader's `tree=` argument separately selects a `TTree` within a ROOT file. A later ReactionFilter helper, such as `reaction.stem_name`, could supply a known stem when the launch naming information is available.

**Approved return and layout.** `production.data()` returns a list of paths in deterministic run order. An explicit request raises an error if the requested dataset path or any requested run is missing. Omit `runs=` to discover the run files present. The first version resolves the canonical data layout with one merged file per run. Split layouts and richer inventories are later candidates.

The local `K_S K_S` inventory gives three examples to test. The patterns below use placeholders for the recorded `name`, `flags`, `tag`, and `run`.

| Sample | Observed pattern |
| --- | --- |
| Data | `RunPeriod-YYYY-MM/analysis/ver##/tree_<name>__<flags>/merged/tree_<name>__<flags>_<run>.root` |
| Accepted MC | `RunPeriod-YYYY-MM/flat_MC/ver##/trees/tree_<name>__<flags>_<tag>/tree_<name>__<flags>_<tag>_<run>.root` |
| Generated MC | `RunPeriod-YYYY-MM/flat_MC/ver##/thrown/tree_thrown_<tag>_<run>.root` |

**Implemented MC and Rucio discovery.** `Production.accepted_mc()` and
`Production.thrown_mc()` resolve the per-run `flat_MC` layout with an explicit
campaign tag. `Production.linked_mc()` pairs these files by run, reports
missing counterparts, and returns accepted paths first. `read_linked_mc()`
handles event matching within each pair. Other layouts need independent
production examples.
`gluex.rucio.AnalysisDataset` constructs the published analysis DID offline.
`files()` lists file DIDs, including merged names without a run suffix.
`download(directory)` uses the Rucio download client and checks local paths
against the catalog before returning them in file DID order. Both calls use
the configured client by default and accept `client=` for reuse. Tape recall
and replication rules remain separate site operations.
[Dataset guide](datasets.md), [GlueX Rucio namespace](https://pages.jlab.org/physdiv/jlab-rucio/jlab-rucio-doc/userdocs/namespace/)

### 3. Read Analysis Trees and Thrown Trees into laddu

**Required independence from CERN ROOT.** Building, installing, and using gluex-rs must work without CERN ROOT or PyROOT, including direct conversion of native GlueX Analysis and Thrown Trees to laddu and Parquet. CERN ROOT may be used externally to generate test fixtures or cross-check their contents. Exercise the shipped readers in an environment with neither CERN ROOT nor PyROOT installed.

**Approved Python entry points.** Add `gluex.io.read_analysis_tree(path, *, schema, tree=None, cuts=None)` and `gluex.io.read_thrown_tree(path, *, schema, tree=None)`, both returning a `laddu.Dataset`. Add a shared `gluex.io.inspect_tree(path)` for tree names, entry counts, branches, particle slots, and available kinematics. Inspect the file directory to find the tree. Standard production files contain one `TTree`, so callers can omit `tree`. When selection is ambiguous, list the candidate names and ask for `tree=`. Pass `reaction=` to either schema constructor to use a typed ReactionFilter reaction, or review a schema suggestion from `inspect_tree()` before passing it to a reader.

**Approved row shapes.** Flatten Analysis Trees to one row per combination, keeping all combinations by default. Optional `AnalysisTreeCuts` select combinations by a strict upper limit on χ²/NDF, an inclusive fitted beam energy interval in GeV, or both. Each retained combination must pass every requested cut. [Combination cuts](format-io.md#selecting-combinations-while-reading) Keep exact integer run and event numbers, source-entry identity, the original combination index, and the beam index. Apply any best-combination selection as a separate operation. Flatten Thrown Trees to one row per generated event once truth particles can be mapped to fixed output slots.

**First Analysis Tree reader.** `inspect_tree()` and `read_analysis_tree()` use uproot through the optional `root-io` extra. The reader projects only the required branches and decodes blocks of up to 1,024 tree entries before delivering laddu batches. With PyROOT absent, the native run 31057 fixture produced 36,222 Parquet combo rows from 22,079 tree entries. Every projected four-vector, standard field, and identifier matched the reference output, including measured beam and charged-track vectors reached through combination indices. Checked-in synthetic fixtures verify exact event numbers above 2⁵³, tree selection, and invalid combination indices without requiring ROOT for tests. [Usage](format-io.md#gluex-analysis-trees)

**Implemented reaction-derived schemas.** `AnalysisTreeSchema(reaction=reaction, tree=tree)` projects the beam and detected final particles after checking positions, PDG IDs, and decay parents. It defaults to fitted four-vectors and keeps the standard Analysis Tree fields. `ThrownTreeSchema(reaction=reaction)` uses PDG IDs and stored parent links. Both schemas use the reaction's slot names. The generated Analysis Tree schema exported all 36,222 combinations from run 31057 to Parquet with PyROOT absent. [Usage](format-io.md#gluex-analysis-trees)

**Approved Analysis Tree schema.** `AnalysisTreeSchema` maps output names to fields from the inspected tree. Each four-vector field identifies its particle slot and measured or fitted source. A projection can carry both sources under distinct output names. The schema also supports other fields, and the reader retains the standard identifiers. In this example, `tree` is the selected tree from `inspect_tree()`.

```python
import gluex
import laddu

schema = gluex.io.AnalysisTreeSchema(
    p4s={
        "beam": tree.beam.measured,
        "recoil": tree.particles["Proton"].fitted,
    },
)
data = gluex.io.read_analysis_tree("data.root", schema=schema)
data.write_to(laddu.ParquetSink("data.parquet"))
```

**Approved optional MC linking.** `read_linked_mc()` takes `accepted_schema=` and `thrown_schema=` and returns two datasets, accepted first and thrown second. Each accepted combination carries its generated parent's source-entry identity. Preserve the original source-entry identities in both datasets. The default `MCMatch.by_event_number()` verifies `(run number, event number)` is unique at the source-entry level. Some productions merge subfiles that each start numbering events at 1. For those inputs, pass `MCMatch.by_truth_kinematics()` explicitly to compare embedded generator truth among the candidates. The typed constructors provide a place for future matching options. [Existing `K_S K_S` truth matching](https://github.com/denehoffman/gluex-ksks-analysis/blob/fe10f69/src/gluex_ksks/mc_linkage.py#L19)

```python
acc, gen = gluex.io.read_linked_mc(
    accepted="accepted.root",
    thrown="thrown.root",
    accepted_schema=acc_schema,
    thrown_schema=gen_schema,
    match_by=gluex.io.MCMatch.by_truth_kinematics(),
)
```

**First MC linking implementation.** Both match policies scan ROOT source entries eagerly, then use the existing readers to stream output. Each accepted combo carries `generated_source_entry`, which refers to `source_entry` in the thrown dataset. Truth matching compares the full stored product list by PDG ID and four-vector. It accommodates reordered identical particles and rejects ambiguous or reused generated parents. [Usage](format-io.md#link-accepted-and-thrown-mc)

**Approved Thrown Tree schema.** Use a `ThrownTreeSchema` with named output slots and typed particle selectors. For otherwise identical selectors, assign the matching particles in stored array order to the slots in schema order and require exactly the declared number of matches. Treat those slots as interchangeable. Use stored parent links or an explicit physics selection when the analysis needs to distinguish particles. Native Thrown Trees store an event-local particle list and parent indices, so validate the declared or suggested topology against the input. [GlueX thrown tree format](https://halldweb.jlab.org/wiki/index.php/Analysis_TTreeFormat#Thrown_Products)

**First Thrown Tree reader.** `read_thrown_tree()` uses the same uproot backend as the Analysis Tree reader. `ThrownTreeP4.beam()` selects the stored beam four-vector and `ThrownTreeP4.particle()` matches a `gluex.Particle` by PDG ID. A selector can name another slot as its parent. Each row retains the run, event, source entry, and any stored MC weight. The first reader takes an explicit schema. [Usage](format-io.md#gluex-thrown-trees)

**Approved standard fields.** Use one library-defined default set for Analysis Tree schemas generated from a reaction or suggested by inspection. Start with raw fit χ² and NDF, measured RF and beam timing and position, and target-center Z where available. Callers can inspect or change the set on the schema. The production ROOT format stores target-center Z in `TTree` user info under `MiscInfoMap`. [GlueX tree metadata](https://halldweb.jlab.org/wiki/index.php/Analysis_TTreeFormat#TTree_Format:_DReaction_Info)

**Backend and packaging follow-up.** The private uproot `TMap` reader decoded all six maps from run 31057 and recovered `Target__CenterZ = 65.124` cm. Validate the reader on a second native production. oxyroot 0.1.25 rejects the fixture's `TBranchObject`. [ROOT TMap streamer](https://root.cern.ch/doc/master/TMap_8cxx_source.html#l00360), [uproot custom classes](https://uproot.readthedocs.io/en/stable/uproot.reading.open.html)

**Native froot evaluation.** On froot `cfb5e65`, a ROOT 6.40.04 mixed AmpTools skim preserved the shared `Int_t` counter, `Float_t` arrays, scalars and weights on independent readback. A scalar FSRoot skim also passed. Run 31057 and the checked-in Analysis Tree, Thrown Tree, and native AmpTools fixtures were rejected at the file header. Probes past the header check encountered unsupported metadata versions in the older native Analysis Tree, native AmpTools, and FSRoot outputs. In a 6.40.04 test tree, `TMap` contents were unavailable and one split `TLorentzVector` clone layout failed to decode. A replacement needs the production container and branch layouts, the exact Analysis Tree user-info maps, and a native writer that declares independent scalars and counted branches together from descriptors. Compile checks confirmed that neither the file reader nor the path writer implements `Send`. A worker owning the froot handles could exchange owned batches with laddu's I/O traits.

**Approved validation rules.** Missing required projection data raises an error with file and tree and, where applicable, entry and slot. Inspection reports unavailable optional standard fields, and a read omits such a field consistently across its inputs. Preserve stored fit diagnostics without applying a fit-quality cut during import. GlueX normally keeps converged fits, and its writer records `NDF_KinFit=0` if a combo without fit results is retained. A linked read requires one generated parent per accepted event and reports representative missing or ambiguous links as errors. Generated events without an accepted match stay in the thrown output. [GlueX ReactionFilter fit settings](https://halldweb.jlab.org/wiki/index.php/ReactionFilter#Kinematic_Fitter), [halld_recon combo writer](https://github.com/JeffersonLab/halld_recon/blob/master/src/libraries/ANALYSIS/DEventWriterROOT.cc#L2149-L2182)

Choose exact standard-field selection syntax alongside the first schema implementation. Use small native GlueX fixtures to check branch availability and the distinction between combo-indexed objects and shared objects reached through per-combo indices. [GlueX Analysis TTree format](https://halldweb.jlab.org/wiki/index.php/Analysis_TTreeFormat), [Domain language](../CONTEXT.md), [`K_S K_S` reader](https://github.com/denehoffman/gluex-ksks-analysis/blob/fe10f69/src/gluex_ksks/ingest.py)

### 4. `gluex.pwa` model builders

**Implemented binned and mass-dependent models.** `gluex.pwa.two_pseudoscalar_photoproduction()` returns a native laddu model for polarized two-pseudoscalar photoproduction. It accepts the production daughters directly or through a single produced parent, supports both approved frames, and uses wave tags for projections. Optional `dynamics={wave: expression}` multiplies each wave's complex coefficient before interference. With laddu 0.35, `wave.tag` selects the wave and `wave.tag & resonance` selects a tagged line shape within it. [PWA guide](pwa.md)

The first implementation uses `γp → K_S K_S p` as the worked channel. A distinguishable pair such as `π⁰η` exercises different symmetry rules. Give future builders names that describe their production and decay scope.

**Approved return type.** Return a `laddu.Model` directly. Use laddu's model tags for wave projections. The frame, coherent sums, normalization, and phase anchors belong to the builder conventions. Decide how to expose those conventions separately if a workflow needs them for review or export.

**Approved wave API.** Build from a caller-selected sequence of `gluex.pwa.TwoPseudoscalarWave(l=..., m=..., reflectivity=...)` values. Use `laddu.L` for orbital angular momentum, `laddu.M` for its projection, and `laddu.Parity.POSITIVE` or `laddu.Parity.NEGATIVE` for the Python reflectivity sign. For two pseudoscalars the coupled daughter spin is zero and `J=l`. A caller with a `laddu.PartialWave` can pass `partial_wave.l`, and a caller with a `laddu.AllowedPartialWave` can pass `allowed_wave.wave.l`. Callers can build a list with a comprehension.

**Approved selection-rule ownership.** Use laddu's `SelectionRules` and `RuleSet` for wave discovery. An expanded scan without a known parent belongs in laddu. gluex-rs builds models from the selected production waves using GlueX conventions. Use the polarized `K_S K_S` analysis and comparison fixtures to check identical-particle exchange, wave labels, and intensity normalization. [laddu quantum rules](https://github.com/denehoffman/laddu/blob/main/docs/tutorials/quantum-rules.md), [`K_S K_S` amplitude implementation](https://github.com/denehoffman/gluex-ksks-analysis/blob/fe10f69/src/gluex_ksks/amplitudes.py)

**Approved builder scope.** Support both helicity and Gottfried–Jackson through typed `gluex.pwa.Frame` choices. Use the specified producing beam, recoil, and daughters to define the frames consistently. The binned model has one mass-independent complex coefficient per selected wave. The optional per-wave dynamics use the same angular basis.

**Decay argument naming.** Use `daughters=` for the outgoing particles of a decay vertex. Keep it a sequence so the same operation can accept multibody decays as support expands. The first model implementation validates the two-pseudoscalar case.

**Approved frame default.** Use `Frame.HELICITY` when `frame=` is omitted. Callers can select `Frame.GOTTFRIED_JACKSON` explicitly.

**Approved coefficient convention.** Fix one reference phase in each populated reflectivity sector and one reference magnitude across the model. This leaves the relative strength of the sectors free. Choose the references deterministically and let callers select a different reference. Return relative intensities by default. For extended fits, accept an optional caller-supplied positive laddu `intensity_scale=` expression that multiplies the final intensity once. This overall scale is separate from per-wave mass dependence. [`K_S K_S` reference coefficients](https://github.com/denehoffman/gluex-ksks-analysis/blob/fe10f69/src/gluex_ksks/amplitudes.py#L158), [laddu likelihood conventions](https://github.com/denehoffman/laddu/blob/main/docs/tutorials/likelihoods.md)

### 5. Angular moments through momentous

**Implemented two-body adapter.** `gluex.moments.event_sample()` shares the PWA frame expressions, preserves signed row weights, and groups linked accepted MC by its generated parent. Install the `moments` extra on Python 3.12 or newer. [Angular moments guide](moments.md)

**Approved adapter boundary.** Add an optional `gluex.moments.event_sample()` that takes a `laddu.Dataset` and returns a native `momentous.EventSample`. Share the GlueX frame and linear-polarization expressions with the PWA builder and preserve the dataset's stored weights. Use `daughters=` for the decay products. The first angular adapter follows the two-body moment conventions. Callers use momentous directly for the basis, acceptance, coordinate response, MC uncertainty model, and extraction result. Select mass and momentum-transfer bins on the input datasets before creating samples.

**Approved grouping default.** Use recognized GlueX source-entry identity to group reconstructed combinations. For linked accepted MC, use the generated-parent identity that its rows share with the thrown dataset. Use the thrown dataset's own source-entry identity for generated MC. Accept explicit `events=` for alternate groupings and require it when the expected provenance is unavailable. Ordinary `(run_number, event_number)` alone can be ambiguous for merged MC. Choosing shared IDs and choosing truth or reconstructed coordinates are separate decisions when constructing a `momentous.Acceptance`.

**Validation.** Polarized toys check both frames, daughter order, the production-plane angle, signed weights, and grouped accepted hypotheses. Compare the linked response, extracted moments, and covariance with momentous 0.2 and 0.3 on laddu 0.35. [Angular moments guide](moments.md), [GlueX moment analysis reference](https://halldweb.jlab.org/doc-public/DocDB/ShowDocument?docid=6124)

### 6. AmpTools configuration import

**Implemented first importer.** `gluex.amptools.AmpToolsConfig(path).to_laddu()` translates expanded fit directives and common GlueX factors. Use `config.reaction()` for a single reaction or `config.reaction(name)` to select one by its expanded name. `config.reactions` keeps all reactions in declaration order with their source locations and dataset declarations. [AmpTools configuration guide](amptools.md)

**Approved entry point.** `gluex.amptools.AmpToolsConfig(path)` returns an inspectable config with source locations, reaction and coherent-sum declarations, amplitude factors, and dataset roles. `config.to_laddu()` returns an ordered mapping from reaction names to `laddu.Model` objects, including for a single reaction. `config.to_laddu(reaction=...)` returns that specific model. Use consistent parameter names for coefficient ties across the models. Callers compose their likelihood in laddu with the datasets and normalization appropriate to each reaction.

**Agreed first-draft scope.** Cover the typical model-building keywords and multiple common amplitude classes in the first draft. Use `Zlm` as one validation fixture. Port amplitude factors to laddu expressions, starting with the event-dependent calculations that AmpTools caches as user variables. Retain parameter dependencies in the expressions and let laddu manage evaluation and caching.

**Approved coverage criterion.** Choose amplitude ports by the complete reference configs they enable from `halld_sim` and representative analyses. The sampled analysis templates use `BreitWigner` and `ThreePiAngles`. The simulation examples and the comparison fixture also suggest `Zlm`, `Ylm`, `TwoPSAngles`, `TwoPSHelicity`, `TwoPiAngles`, `Vec_ps_refl`, and `BreitWigner3body`. Add common composition and line-shape factors as supported configs require them. Include `include`, `define`, `loop`, `reaction`, `sum`, `amplitude`, `parameter`, `initialize`, `constrain`, `scale`, and `permute` in the proposed keyword coverage. Preserve reader declarations (`data`, `bkgnd`, `genmc`, `accmc`) and `normintfile` metadata. Emit source-located errors for model directives or amplitude classes the converter cannot honor. [AmpTools parser](https://github.com/mashephe/AmpTools/blob/master/AmpTools/IUAmpTools/ConfigFileParser.cc), [parser test config](https://github.com/mashephe/AmpTools/blob/master/UnitTests/parserTest.cfg), [halld_sim amplitude catalogue](https://github.com/JeffersonLab/halld_sim/tree/master/src/libraries/AMPTOOLS_AMPS)

**Model semantics to preserve.** Multiply factors attached to the same amplitude within each permutation, then apply AmpTools' permutation sum and normalization. Within each coherent sum, multiply each complex production coefficient by its own `scale` value and its amplitude expression. Add those complex terms before squaring. Add the resulting intensities across sums. `constrain` shares the underlying coefficient across amplitudes and reactions, with each amplitude retaining its own scale and sum. Preserve initialization semantics and resolve loop expansion before translating the models. [AmpTools amplitude evaluation](https://github.com/mashephe/AmpTools/blob/master/AmpTools/IUAmpTools/AmplitudeManager.cc#L541-L585), [scaled production coefficient](https://github.com/mashephe/AmpTools/blob/master/AmpTools/IUAmpTools/AmpToolsInterface.cc#L718-L727)

**Validation.** Compare raw intensities on identical events and parameters, then check accepted and generated integrals and the combined objective. Include interference, permutations, shared coefficients with different scales, and an expanded multi-reaction fixture. Account for event weighting and event-count normalization when comparing against the public AmpTools intensity reporting API. Use existing laddu amplitude expressions where numerical agreement holds. [Polarized GlueX conventions in AmpTools](https://halldweb.jlab.org/doc-public/DocDB/ShowDocument?docid=4094), [existing event I/O](format-io.md)

### 7. PAWIAN configuration generator (deferred)

Defer config generation, starting parameters, and local and distributed launch
scripts beyond 0.4.0. Revisit the Python API after working through native
PAWIAN fits that exercise reflectivity, decay dynamics, and parameters shared
across channels. [PAWIAN event I/O](format-io.md#pawian-events) remains available through
`gluex.io`.

### 8. AmpTools event I/O

**Implemented.** The Python writer and reusable laddu format stream native `kin` trees by batch, preserving the requested final-state order and signed weights. Output files are published atomically. The optional `root-io` extra provides uproot and Awkward. [Writing AmpTools events](format-io.md#amptools-events)

**Approved API.** Infer the final-state count from `NumFinalState` and check it on every row. Use ordered `final_state_names` for empty input or ambiguous output, or take the layout from `config.reaction().event_format()`. Select a required `Float_t` input weight with `weight_branch=` on `read_amptools()` or `input_weight_branch=` on a format. Always write weights to `Weight`. Preserve physical beam momentum by default and use `pol_in_beam=True` for eventwise `Zlm` polarization.

**Verified counted-array workaround.** oxyroot 0.1.25 leaves writing a variable-length leaf count unimplemented. An uproot `mktree()` writer can group the four final-state `float32` arrays as one jagged record, with a single counter named `NumFinalState` and the native branch names. A scratch file written in two batches passed ROOT 6.40's check that all four `Float_t` leaves point to the same `Int_t` counter. The Hall D `ROOTDataReader` compiled against ROOT 6.40 read both rows with the expected beam, ordered final-state vectors, and signed weights. The installed gluex-rs reader also loaded both rows and their weights in separate default and streaming reads. Use this layout as the reference for the Python writer. [oxyroot leaf writer](https://docs.rs/crate/oxyroot/0.1.25/source/src/rtree/leaf.rs), [uproot TTree writer](https://uproot.readthedocs.io/en/latest/uproot.writing.writable.WritableTree.html)

**Approved first backend.** Use uproot and Awkward as optional dependencies for the Python writer. Revisit a native Rust writer when the in-development Rust ROOT I/O crate can emit the verified layout.

### 9. Standardized Barlow comparisons

**Implemented.** `gluex.systematics.barlow()` reports the shift and diagnostic status for one comparison. Choose paired bootstrap draws, joint covariance, or the classic difference of variances through `BarlowUncertainty`. [Barlow comparison guide](systematics.md)

**Approved API.** Use one `gluex.systematics.barlow(nominal, variation, *, uncertainty=...)` function and one result type for a nominal/variation pair. Callers choose the uncertainty calculation through a typed `BarlowUncertainty`. For paired bootstrap fits, `BarlowUncertainty.from_paired_draws()` matches valid fits by draw ID and uses the sample standard deviation of the paired differences. With a supplied joint covariance, use `Var(variation − nominal) = Var(variation) + Var(nominal) − 2 Cov(nominal, variation)`. Make the classic difference-of-variances calculation an explicit choice for cases where the smaller variance represents the covariance.

**Approved diagnostic scope.** Report the signed shift `variation − nominal`, the uncertainty of that shift, the absolute standardized shift, method, status, and matched draw count where applicable. Distinguish identical estimates with zero uncertainty from a nonzero shift with zero uncertainty, and report insufficient valid pairs explicitly. The caller sets any cutoff and decides whether to adopt the shift into a systematic uncertainty budget. A later batch API could align bins by key and return a table for review plots and covariance assembly. [Barlow’s paper](https://arxiv.org/abs/hep-ex/0207026), [`K_S K_S` comparison code](https://github.com/denehoffman/gluex-ksks-analysis/blob/fe10f69/src/gluex_ksks/cross_sections.py#L435)

### 10. Model selection and regularization

**Worked example implemented.** The kaon-pair example scans laddu's lasso and ridge penalties, applies a wave-level activity threshold, and validates separate unpenalized refits on independent pseudo-data. The table shows validation scores, AIC and BIC side by side. `--criterion` only sorts the rows. The user can name one refit with `--test-waves` to evaluate it on a third sample. [Regularization guide](regularization.md)

**Fit-result API in laddu.** Read `fit.aic` and `fit.bic` as properties. Use the same observations and likelihood convention when ranking fits. Signed weights and other pseudo-likelihoods need an explicit statistical policy before reporting standard criteria.

**Approved first regularization deliverable.** Write a GlueX worked example using laddu’s existing `LassoPenalty` and `RidgePenalty`. Scan strengths, record the seed, convergence, and unpenalized objective at each solution, and keep combinations from the same physical event together in any held-out split. Use a reference magnitude for shape-only fits. When selecting waves, define activity at the wave level, and score a separate unpenalized refit of the selected model. Use the example to identify which parts warrant generalization. [laddu likelihoods](https://github.com/denehoffman/laddu/blob/main/docs/tutorials/likelihoods.md), [Guegan et al., *Model selection for amplitude analysis*](https://arxiv.org/abs/1505.05133)

### 11. Diagnostic plots

**Implemented.** The Matplotlib helpers plot kinematic-fit quality and reaction-based mass combinations with common data and accepted MC bins. The figures show invalid rows and range overflows, and each mass panel identifies how its range was chosen. [Diagnostic plotting guide](plotting.md)

**Approved direct plotting API.** `gluex.plotting.plot_kinfit_quality(data, mc=..., cut=...)` reads χ² and NDF from the standard Analysis Tree schema fields. Plot one count per valid combo by default, use common bins for data and accepted MC, and make event weighting and normalization opt-in. Draw the optional cut as a reference line without filtering the input. Report invalid rows, including zero NDF. Fit-projection goodness of fit is a separate calculation. Callers can compute raw histograms independently when needed. [`K_S K_S` input branches](https://github.com/denehoffman/gluex-ksks-analysis/blob/fe10f69/src/gluex_ksks/ingest.py)

**Approved mass combinations.** `gluex.plotting.plot_mass_combinations(data, reaction)` enumerates all subsets of two or more final-state leaves in a deterministic order, including the full set. Repeated species stay distinct by named slot. Use `particles=` to choose a different pool, including reconstructed parents, and `sizes=` to restrict the subset sizes. Reject a pool containing both a parent and a descendant to prevent double-counting. [GlueX FSRoot analysis examples](https://halldweb1.jlab.org/wiki/index.php/FSRoot)

**Approved mass ranges.** Use nominal kinematic bounds where meaningful. The lower bound is the sum of the selected masses. For a photon on a stationary proton, the upper bound is `√(mₚ² + 2mₚ Eγ,max) − Σm_complement`, including the recoil in the complement when it is outside the subset. Infer `Eγ,max` from the largest valid beam energy across the supplied samples or take an explicit `beam_energy_max=`. Where the topology cannot supply meaningful bounds, use a shared observed range and identify it as such. Allow manual mass limits and report underflow and overflow.

### 12. GlueX Matplotlib style

**Implemented.** Use `plt.style.context("gluex.plotting.gluex")` to apply the style and `gluex.plotting.add_preliminary_logo(ax)` to place the logo explicitly. Both are packaged with the Python wheel and work without CERN ROOT. [Plotting guide](plotting.md#gluex-style-and-preliminary-logo)

**Approved style entry point.** Ship an opt-in `.mplstyle` and use Matplotlib’s native style API, illustrated with `plt.style.context("gluex.plotting.gluex")`. Port the collaboration ROOT style’s 4:3 canvas, margins, lettering, histogram conventions, and Viridis palette. Compare a histogram and a 2D plot with the ROOT reference, including tick precision. Add a per-axis formatter if the comparison reveals a meaningful gap. [GlueX figure style guidelines](https://halldweb.jlab.org/wiki/index.php/Guidance_for_Presentations#Figure_Style_Guidelines), [Matplotlib style API](https://matplotlib.org/stable/api/style_api.html)

**Approved opt-in logo helper.** Provide an explicit method to place the official GlueX Preliminary artwork inside a plot at a legible size. Choose a sensible inset position automatically and allow the caller to adjust it if the logo overlaps data or a legend. Use a transparent background by default and offer a white backing for contrast. Verify access to a suitable official asset for packaging. The sketch uses `gluex.plotting.add_preliminary_logo(ax, white_background=True)` for the white-backed variant. [GlueX guidance on Preliminary figures](https://halldweb.jlab.org/wiki/index.php/Guidance_for_Presentations#Figure_Style_Guidelines)

### 13. Cut flow, weight accounting, and accidental subtraction

**Implemented.** `gluex.plotting.plot_cut_flow()` plots ordered selection stages directly from their datasets, and `gluex.selection.subtract_accidentals()` returns a laddu dataset with hybrid or sideband weights. Analysis Tree reads supply the measured beam energy when available for RF calibration. [Selection guide](selection.md)

**Cut-flow API.** `gluex.plotting.plot_cut_flow()` takes an ordered sequence of `(label, dataset)` stages after the caller applies their cuts and weights. The panels show the distinct source-entry count, combo count, signed `sumw`, and `sumw2` computed as the sum of squared combo weights. Preserve source-entry identities for downstream grouped resampling. Treat any event-grouped variance calculation as a separate diagnostic.

**Approved accidental-subtraction API.** One opt-in `gluex.selection.subtract_accidentals()` operation returns a weighted dataset. Default to `AccidentalMethod.HYBRID`, which ranks by the lowest valid χ²/NDF and breaks ties by original combo index. `AccidentalMethod.SIDEBAND` applies the same RF weighting to all eligible combos without ranking. The caller chooses the reaction cuts and their order. Apply accidental factors multiplicatively to the input weights.

**Scale uncertainties.** `gluex.selection.AccidentalVariations` shares one combo selection across nominal and shifted laddu datasets. Shift all scales together or one CCDB assignment and detector region at a time. Runs using the same assignment share that region's variation. Both selection APIs expose laddu's default `cache="fastest"` policy. [Scale variations](selection.md#reuse-the-selected-combinations-for-scale-variations)

**Hybrid grouping verified against the format.** Group by `(source entry, beam index, relative RF bucket)`. The reconstruction chooses an RF bunch for each final-state combo before pairing it with beam candidates from a window around that bunch. The writer stores the RF time per combo and indexes shared measured beam objects independently of RF. This allows a beam index to have different relative buckets across combos. The read-only scan of `tree_ksks__B4_M16_031057.root` found zero split buckets among 29,535 event/beam groups, 5,479 of which had multiple combos, across 22,079 entries and 36,222 combos. Keep the bucket in the key for the format's wider cases. [Final-state RF selection and beam matching](https://halldweb.jlab.org/doxygen/halld_recon/_d_source_comboer_8cc_source.html#l01826), [combo RF assignment](https://halldweb.jlab.org/doxygen/halld_recon/_d_particle_combo_creator_8cc_source.html#l00152), [ROOT writer](https://github.com/JeffersonLab/halld_recon/blob/master/src/libraries/ANALYSIS/DEventWriterROOT.cc#L2149-L2207)

**Approved RF options.** Use the measured beam spacetime, measured combo RF time, target-center correction, and the run's bunch period. Skip buckets `−1` and `+1` by default. Require `rf=RFConfig(max_side_bucket=...)` for both selection APIs. Choose the outer bucket on each side explicitly within the production coverage. Use `skip_buckets=` to exclude signed bucket indices. Use factor `+1` for the prompt bucket and `−scale/N` for an included sideband bucket, with `N` the number of configured sideband buckets. Prefer the run- and beam-energy-dependent CCDB scale when available, with an explicit uncalibrated option. Record the selected buckets, period, and calibration source or unity fallback in the result's provenance. [GlueX RF timing and scale calculations](https://github.com/JeffersonLab/gluex_root_analysis/blob/master/libraries/DSelector/DAnalysisUtilities.cc#L664-L713), [existing `K_S K_S` implementation](https://github.com/denehoffman/gluex-ksks-analysis/blob/main/src/gluex_ksks/preparation/__init__.py#L213)

### 14. PDG branching fractions and properties through pdg-rs

**Implemented.** The read-only snapshot handle returns exact summary or Listings quantities and can save and resolve individual measurement references. [PDG guide](pdg.md)

**Approved quantity lookup.** Resolve exact PDG quantity identifiers pinned to an edition year using the official `PDGID/YYYY` syntax. The Python sketch uses `source.quantity("S012.1/2025")`. Open a local snapshot once and reuse it for lookups. Use `download=True` to populate a missing file at the explicit path, configured path, or default cache location. Return the identifier, edition, snapshot release, units, central value and uncertainty where defined, and the value kind, including fitted values, averages, limits, and ratios. Use pdg-rs to find identifiers and inspect related quantities. Preserve the deterministic generation constants until the generation API gains an explicit PDG input. [PDG Identifier syntax](https://pdgapi.lbl.gov/doc/pdgidentifiers.html), [pdg-rs](https://github.com/denehoffman/pdg-rs)

**Approved pinned measurements.** Enumerate measurements attached to an exact edition-qualified quantity. Save a measurement with `measurement.to_json()` and restore it with `PdgMeasurement.from_json(text)`. Store the value, snapshot identity, PDG quantity, both row identifiers, citation details, value-column label, and Listings comment. Pass `source=` to verify the pin and retrieve the value from the matching snapshot. Measurement row keys are local to a database snapshot, and a single publication can supply multiple values. [PDG database schema](https://pdgapi.lbl.gov/doc/schema.html), [PDG measurement API](https://pdgapi.lbl.gov/doc/pdg.measurement.html)

Use `K_S → π⁺π⁻` as the first end-to-end check. For two `K_S` decays, the visible fraction is `B²` and its propagated uncertainty uses one shared `B`. Cross sections corrected with the same branching fraction share a normalization uncertainty. [pdg-rs](https://github.com/denehoffman/pdg-rs), [official PDG data releases](https://pdg.lbl.gov/2026/api/index.html), [`K_S` listing](https://pdg.lbl.gov/2026/listings/rpp2026-list-K-zero-S.pdf), [`K_S K_S` constants](https://github.com/denehoffman/gluex-ksks-analysis/blob/fe10f69/src/gluex_ksks/constants.py#L48)

### 15. Run and calibration coverage report (deferred)

Keep as a backlog candidate. Given a `RunSet` and named calibration paths, a report could show assignment changes, missing runs, polarization settings, and resolved REST contexts. A later comparison could show changes across selections or snapshots. The existing query and provenance interfaces provide the inputs. [Run queries](runs.md), [calibration queries](calibrations.md)

### 16. Cross-section assembly with covariance

**Implemented adapters and worked example.** The PDG and luminosity adapters feed the native laddu cross-section API. A toy example checks the mass-bin normalization and shared branching uncertainty against a hand calculation. [Cross-section guide](cross-sections.md)

**Approved first deliverable.** Add thin adapters from the GlueX luminosity result to `laddu.Luminosity` and from pinned, numerical PDG values to `laddu.Estimate`. Integrate luminosity over an explicit photon-energy window aligned to the computed bins and preserve its units and provenance. Use laddu’s native absolute-rate `CrossSection`, projection, and combination APIs for the calculation. Validate the adapters in a worked example against one known `K_S K_S` bin, including the bin-width and unit conventions. [Luminosity workflow](luminosity.md), [laddu cross sections](https://github.com/denehoffman/laddu/blob/main/docs/tutorials/cross-sections.md)

**Approved covariance scope.** Propagate shared factors when their provenance identifies the same measurement, including a single `B` squared for two identical `K_S` decays. Bins corrected with that same `B` share its normalization uncertainty. The luminosity adapter propagates shared uncertainties across bins within one query. Correlations between separate luminosity results are explicit and caller-supplied in the first version.

**Possible later extension.** Infer correlations between separate luminosity results from shared target-density assignments and reused fallback flux inputs. Validate the luminosity uncertainty conventions and verify a differential cross-section example before making that behavior automatic.

### 17. Run-aware event generation and closure

**Implemented run planning.** `gluex.generation.RunPlan` takes a luminosity query or per-run tagged-flux histograms and records each spectrum, count, seed, and available provenance. [Generation guide](generation.md#plan-events-by-run)

**Implemented HDDM execution.** `RunPlan.run()` uses each run's stored beam-energy proposal and writes one HDDM file per positive allocation through the standalone generator. It returns file paths and reports keyed by run number. [Generation guide](generation.md#generate-hddm-files-from-a-plan)

**Implemented toy closure.** The example reads back generated HDDM files, applies an energy-dependent acceptance, and checks the extracted cross section against the injected value using a four-standard-deviation tolerance. [Closure example](generation.md#check-the-extraction-with-a-toy-acceptance)

**Approved run plan.** Build an inspectable plan from calibrated per-run tagged flux in the requested photon-energy window. Record each run’s event count, beam-energy spectrum, reproducible seed, and flux provenance. Use the existing single-run generator to write one HDDM file per run. [Generation](generation.md), [luminosity workflow](luminosity.md)

**Approved event allocation.** By default, apportion the requested total in proportion to the integrated tagged flux in the selected window, with deterministic rounding that preserves the total. Allow explicit per-run counts. Each run uses its own beam-energy spectrum in both cases.

**Validation.** Check the run allocation and the sampled beam proposals against the input flux. Add a small closure example that generates a sample, applies a known toy acceptance, and verifies that the extraction recovers the input observable.

### Proposed Python modules

These are public namespaces for discussion. Existing event formats and generation already have Python entry points. The optional Matplotlib and momentous integrations can be Python layers on top of those APIs. [Current Python exports](../src/python/mod.rs)

| Python namespace | Change | Responsibility |
| --- | --- | --- |
| `gluex.channels` | New | ReactionFilter specs, particle-slot labels, validation, and lowering to `laddu.Channel`. A Rust module would own the parser and topology conversion. |
| `gluex.datasets` | Extend | Local production paths and inventories for data, accepted MC, and thrown MC. |
| `gluex.rucio` | New | List GlueX analysis DIDs and download local files with the optional Rucio client. |
| `gluex.io` | Extend | Analysis Tree and Thrown Tree inspection and readers, plus an AmpTools writer. |
| `gluex.pwa` | Extend | GlueX model builders with optional per-wave dynamics. Use laddu for penalties and fit criteria. |
| `gluex.moments` | New | Optional adapter from datasets and GlueX conventions to momentous. |
| `gluex.amptools` | New | Import AmpTools configurations and convert supported models to laddu. Use `gluex.io` for event files. |
| `gluex.systematics` | New | Barlow comparisons and reusable systematic-variation results. |
| `gluex.plotting` | New | Cut flow, other one-call diagnostic plots, and the opt-in Matplotlib style. |
| `gluex.selection` | New | GlueX combination selection and RF accidental subtraction. |
| `gluex.pdg` | New | Exact edition-qualified PDG quantities and snapshot-pinned measurement references through pdg-rs. |
| `gx.workflows` | Extend | Expose the laddu luminosity adapter on the existing workflow result. Run and calibration coverage is deferred. |
| `gluex.generation` | Extend | Inspectable flux-based run plans, single-run HDDM outputs, and a closure example. |

### Python sketches

The names and return shapes below are proposed. The examples assume that the caller has chosen their storage root and created or loaded the indicated datasets and fit results.

**Parse a reaction, resolve inputs, and build a model.** The numeric reaction in this example is illustrative. The slot names show one possible convention that a real-tree fixture would need to validate.

```python
import gluex
import laddu as ld

reaction = gluex.channels.Reaction(
    """
    Reaction1 1_14__16_16_14
    Reaction1:Flags B4_M16
    """
)
channel = reaction.to_laddu()  # laddu.Channel

production = gluex.datasets.Production(
    root=production_root,
    period=gluex.RunPeriod("2017-01"),
    version=72,
)
paths = production.data(stem="tree_ksks__B4_M16", runs=[30279])
tree = gluex.io.inspect_tree(paths[0])
schema = gluex.io.AnalysisTreeSchema(reaction=reaction, tree=tree)
data = gluex.io.read_analysis_tree(paths[0], schema=schema)
model = gluex.pwa.two_pseudoscalar_photoproduction(
    channel,
    daughters=("k_short_1", "k_short_2"),
    recoil="proton",
    waves=[
        gluex.pwa.TwoPseudoscalarWave(l=ld.L(0), m=ld.M(0), reflectivity=ld.Parity.POSITIVE),
        gluex.pwa.TwoPseudoscalarWave(l=ld.L(2), m=ld.M(0), reflectivity=ld.Parity.POSITIVE),
    ],
)
```

**Extract moments and check a fit variation.** The MC samples in this sketch use truth coordinates. `nominal` and `variation` each carry a central estimate and valid bootstrap fits keyed by draw ID.

```python
import momentous as mo

data_sample = gluex.moments.event_sample(
    data,
    channel,
    daughters=("k_short_1", "k_short_2"),
    recoil="proton",
)
acceptance = mo.Acceptance(
    gen_truth_sample,
    acc_truth_sample,
    basis=moment_basis,
)
moments = acceptance.extract(data_sample)
comparison = gluex.systematics.barlow(
    nominal,
    variation,
    uncertainty=gluex.systematics.BarlowUncertainty.from_paired_draws(
        nominal_draws, variation_draws,
    ),
)
```

**Score a model after its unpenalized refit.** Read the information criteria from the laddu fit result.

```python
aic = unpenalized_fit.aic
bic = unpenalized_fit.bic
```

**Inspect and convert a legacy AmpTools config.**

```python
config = gluex.amptools.AmpToolsConfig(amptools_path)
models = config.to_laddu()
```

**Retrieve a pinned branching fraction and an individual measurement.** Find the PDG identifier with pdg-rs. The related Listings quantity `S012R1/2025` carries the individual measurement.

```python
source = gluex.pdg.open(pdg_snapshot)
br = source.quantity("S012.1/2025")
measurement, = source.measurements("S012R1/2025")
saved = measurement.to_json()
measurement = gluex.pdg.PdgMeasurement.from_json(saved, source=source)
```

**Connect GlueX normalization to a laddu fit.** The energy window matches the fitted sample and aligns with the luminosity bins. The two identical decays reuse the same branching-fraction estimate.

```python
exposure = lumi.to_laddu(energy_range=(8.2, 8.8))
decay = br.to_laddu()
visible = likelihood.cross_section(term_name, generated_mc, exposure, fit.values)
parent = ld.CrossSection.combine([(visible, decay * decay)])
```

**Make quick diagnostic plots.** Apply the GlueX style within the plot context.

```python
import matplotlib.pyplot as plt

with plt.style.context("gluex.plotting.gluex"):
    ax = gluex.plotting.plot_kinfit_quality(data, mc=acc, cut=5.0)
    gluex.plotting.plot_mass_combinations(
        data, reaction, particles=("k_short_1", "k_short_2", "proton"), sizes=(2,),
    )
```

**Mark a preliminary figure explicitly.** The logo background is transparent by default.

```python
gluex.plotting.add_preliminary_logo(ax)
```

**Apply hybrid accidental subtraction and plot the cut flow.** The RF configuration selects up to three buckets on each side and additionally skips bucket `+3`.

```python
weighted = gluex.selection.subtract_accidentals(
    quality_selected,
    rf=gluex.selection.RFConfig(max_side_bucket=3, skip_buckets=(-1, 1, 3)),
)
with plt.style.context("gluex.plotting.gluex"):
    figure = gluex.plotting.plot_cut_flow([
        ("input", data),
        ("kinfit", quality_selected),
        ("hybrid RF", weighted),
    ])
```

**Plan and generate a multi-run sample.** The input flux spectra already cover the requested photon-energy window.

```python
plan = gluex.generation.RunPlan(per_run_flux, events=100_000, seed=42)
for run in plan.runs:
    print(run.run_number, run.events, run.seed)
outputs = plan.run(config, output_dir=output_dir)
```

## Fix candidates by impact and difficulty

**Impact** reflects the likely consequence if the triggering input occurs. High can affect scientific results, crash a read, or damage output. Medium affects compatibility, scaling, or handling of invalid inputs. Low covers documentation.

**Difficulty** describes the likely validation scope. Small is a localized change with a focused check. Medium needs format fixtures or a workflow contract check. Large needs backend changes or agreement on a scientific procedure. Ratings are provisional.

### High impact

| Difficulty | Area | Finding from source inspection | Proposed check and fix |
| --- | --- | --- | --- |
| Medium | `gluex.io` | **A failed write could expose a partial destination.** | **Implemented.** The FSRoot, Pawian, and HDDM sinks stage each file beside its destination and publish it after successful finalization. Late errors preserve existing destinations and leave new destinations absent. The guarantee applies per file, including distributed rank outputs. Standalone HDDM generation still requires `--force` to replace an existing file. [Event I/O guide](format-io.md) |
| Medium | `gluex.io` | **FSRoot could silently drop particles or substitute a wrong weight.** | **Implemented.** Infer all consecutive numbered four-vectors per tree. Require explicit weight branches and reject collisions and duplicate branch names. Read scalar `Float_t` and `Double_t` branches and write `Double_t`. [FSRoot events](format-io.md#fsroot-events) |
| Medium | `gluex.io` | **oxyroot 0.1.25 rejects some files written by ROOT 6.40.** | **Implemented for Python with `root-io`.** Both FSRoot and AmpTools use uproot for schema inspection, entry counts and batch reads. A native ROOT 6.40 fixture covers mixed scalar precision, signed weights, a short branch and counted arrays. Rust and Python without the extra retain oxyroot's version 9 limit for `TStreamerInfo`. [ROOT 6.40 files](format-io.md#reading-fsroot-and-amptools-files-written-by-root-640) |
| Large | `gluex.io` | **ROOT readers assumed equal branch lengths and loaded entire branches.** | **Implemented.** The AmpTools and FSRoot readers stream branches in lockstep and check declared and decoded lengths against the tree count. AmpTools validates each final-state array against `NumFinalState`, including zero. Malformed inputs report the file, tree, branch, counts, and first affected entry where known. Files with an absent weight branch use unit weights. [Event I/O guide](format-io.md) |
| Medium | `gluex.lumi` | **Luminosity paired tagger rows by position.** Equal row counts could conceal mismatched IDs. | **Implemented.** Resolve per-run overrides before joining TAGM `column` or TAGH `counter`. Cache the flux, uncertainty, and energy range for each matched channel. Duplicate and unmatched IDs produce a calibration error. Tests cover permutations of all four tables, detector totals, and uncertainties in quadrature. [Luminosity guide](luminosity.md), [Reference comparison](#tagger-flux-reference-comparison) |
| Medium | `gx.workflows` and `gluex.lumi` | **A polarized luminosity request could substitute for an ineligible run.** | **Implemented.** Exclude known noncoherent runs and record the reason under every missing-data policy. Report absent polarization metadata separately or raise under strict and fallback policies. A polarized fallback requires a known coherent beam for both runs. Tests cover mixed selections and empty histograms when every selected run is noncoherent. On the local snapshot, selecting runs 50685 and 50697 produces the coherent-only result for run 50697. [Luminosity guide](luminosity.md#polarized-runs) |
| Large | `gx.workflows` and `gluex.lumi` | **Aggregate luminosity treated shared uncertainties as independent.** Runs can share CCDB target-density assignments, and several missing runs can reuse the same fallback flux histogram. | **Implemented.** Sum counting shifts for each source run, including its use as a fallback or as a selected run. Sum density shifts for each CCDB assignment across runs and, in `result.to_laddu(energy_range=...)`, across the selected energy bins. Add independent terms in quadrature. Tests cover repeated fallback use, shared assignments across bins, and distinct assignments. [Luminosity guide](luminosity.md#luminosity-uncertainties) |

### Medium impact

| Difficulty | Area | Finding from source inspection | Proposed check and fix |
| --- | --- | --- | --- |
| Small | `gluex.io` | **PAWIAN output could drop weights or contain nonfinite fields.** | **Implemented.** Require an explicit choice to write or discard non-unit weights. Check finite weights and four-vector components on input and output, including after unit conversion. Infer the output order from the dataset or use explicit names. [PAWIAN event I/O](format-io.md#pawian-events) |
| Medium | `gluex.io` | **Pawian reads the whole file even when asked for small batches.** The previous reader materialized the tokens and all events before yielding a batch. | **Implemented.** Decode one source batch at a time from a buffered file. Tests cover bounded reads on a long line, records that span lines, signed weights, and deferred errors. Streaming and conversion use the existing Python entry points. [Event I/O guide](format-io.md) |
| Medium | `gluex.io` | **FSRoot export required two final-state vectors to calculate `s23`.** | **Implemented.** Remove the precomputed `s12` and `s23` branches and support final states with one or more particles. Python round-trip tests check the branch schema for one- and two-particle final states. [Event I/O guide](format-io.md) |
| Large | `gluex.io` | **The FSRoot sink buffered the full dataset.** | **Implemented.** The native writer hands one batch at a time to oxyroot and publishes each file atomically after finalization. Regression tests exercise disk writes before finalization, row order and branch values, and cleanup after cancellation and writer errors. [Event I/O guide](format-io.md) |

### Low impact

| Difficulty | Area | Finding from source inspection | Proposed check and fix |
| --- | --- | --- | --- |
| Small | I/O documentation | **The I/O guide named laddu 0.28.** MPI is still available through the optional `laddu[mpi]` extra, which selects the matching `laddu-mpi` package. | **Completed with the laddu 0.31 update.** The guide documents MPI setup and uses `mpi=True` in the example. Verified the documented Pawian workflow on two MPICH ranks with laddu 0.31.0. Four input events, including a negative weight, produced two files with `output="auto"` and one file with `output="single"`. [I/O guide](format-io.md#distributed-io-with-mpi), [Python dependency](../pyproject.toml#L25) |

### Tagger flux reference comparison

Ran the pinned `plot_flux_ccdb.py` calculation with ROOT 6.40 and the same local CCDB payloads and RCDB converter values passed to gluex-rs for run 31057 and for runs 30279 and 31057 together. The comparison supplied the library’s resolved calibration contexts to the script’s database adapters. It tested the ordinary midpoint histogram over 8.2–8.8 GeV in 60 bins. [Pinned reference script](https://github.com/JeffersonLab/hd_utilities/blob/77f8fdae7732336c96993abc4ee5126930fdaaca/psflux/plot_flux_ccdb.py)

- **Combined tagged flux agrees for ordered tables.** Bin contents and errors matched exactly for run 31057 and to floating-point roundoff for both runs together. Single-run luminosity agreed up to the script’s rounded Avogadro constant.
- **Row order mattered in the original comparison.** The pinned script uses `zip()` for both detectors and silently truncates an unmatched tail. The Rust implementation tested at the time required equal row counts and paired rows by position. The inspected default-variation assignments in the local snapshot had complete, consistently ordered IDs. In a controlled test, reversing only the TAGM flux rows for run 31057 changed the pinned script’s integrated combined flux by 3.52%. Joining on `column` restored the original histogram exactly. The gluex-rs channel-ID join reproduces all flux and luminosity bins for run 31057 in the local snapshot. [Reference TAGM and TAGH loops](https://github.com/JeffersonLab/hd_utilities/blob/77f8fdae7732336c96993abc4ee5126930fdaaca/psflux/plot_flux_ccdb.py#L431-L513)
- **The pinned script mixes detectors in its energy histograms.** It copies the running combined bin content and error into `tagmE_flux` and `taghE_flux`. For run 31057, the pinned script reported about 1.049 billion TAGH photons in the test window. Both gluex-rs and the corrected script report zero. Their detector-specific fills use each detector’s current channel contribution. Use the combined tagged-flux histogram for the normalization check. [Reference histogram updates](https://github.com/JeffersonLab/hd_utilities/blob/77f8fdae7732336c96993abc4ee5126930fdaaca/psflux/plot_flux_ccdb.py#L455-L513), [Rust detector fills](../src/lumi.rs#L748)
- **The pinned script applies the last run’s density to the summed flux.** gluex-rs converts flux to luminosity per run. For a real mixed-density check with runs 30279 and 40856, the pinned script gave 0.308809730 pb⁻¹ and the corrected script gave 0.309474967 pb⁻¹, matching the sum of the two runs processed separately. With one shared density assignment, the central values agree. The current workflow propagates the shared density error by CCDB assignment. [Reference density calculation](https://github.com/JeffersonLab/hd_utilities/blob/77f8fdae7732336c96993abc4ee5126930fdaaca/psflux/plot_flux_ccdb.py#L515-L547), [Rust per-run conversion](../src/lumi.rs#L768), [Luminosity guide](luminosity.md#luminosity-uncertainties)
- **The Phase-I comparison isolates the density effect.** With the calibration cutoff fixed at 2025-12-15 23:59:59 and 60 bins over 8.2–8.8 GeV, all 338 approved 2017-01 runs used 71.53 mg/cm³, and all 542 approved 2018-01 runs and 496 approved 2018-08 runs used 70.92 mg/cm³. Each period’s central value agreed before and after. Pooling all 1,376 runs in one invocation gave 124.721509 pb⁻¹ from the pinned script and 124.907427 pb⁻¹ from the corrected script. The corrected spectrum agrees bin by bin with the sum of the three periods computed separately.
- **Calibration selection affects comparisons.** The reference script uses analysis-launch-dependent energy contexts and separate endpoint-correction switches for TAGM and TAGH. gluex-rs uses the selected REST context and its recorded period override. The reference script also defaults missing or invalid livetime to unity, while gluex-rs uses its missing-input policy. Keep assignment selection and luminosity covariance decisions independent of the tagger-ID fix. [Reference calibration selection](https://github.com/JeffersonLab/hd_utilities/blob/77f8fdae7732336c96993abc4ee5126930fdaaca/psflux/plot_flux_ccdb.py#L55-L143), [Rust calibration selection](../src/lumi.rs#L387)
