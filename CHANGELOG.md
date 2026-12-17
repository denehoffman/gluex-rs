# Changelog

## [0.5.1](https://github.com/denehoffman/gluex-rs/compare/gluex-rs-v0.5.0...gluex-rs-v0.5.1) (2026-12-17)


### Bug Fixes

* **ccdb:** Avoid scanning unrelated calibration assignments ([#37](https://github.com/denehoffman/gluex-rs/issues/37)) ([747fea2](https://github.com/denehoffman/gluex-rs/commit/747fea2b66cde56f10365a3435a31039c0264e4a))

## [0.5.0](https://github.com/denehoffman/gluex-rs/compare/gluex-rs-v0.4.1...gluex-rs-v0.5.0) (2026-12-17)


### ⚠ BREAKING CHANGES

* **io:** ROOT support is included in the standard installation. Remove root-io from requested Python extras and use laddu 0.35.2 or later in the 0.35 series.

### Features

* **io:** Use froot for ROOT files and filter exclusive decays ([856b4ee](https://github.com/denehoffman/gluex-rs/commit/856b4eeff1a1381136bfb6f36267cbc337aba2e7))

## [0.4.1](https://github.com/denehoffman/gluex-rs/compare/gluex-rs-v0.4.0...gluex-rs-v0.4.1) (2026-12-16)


### Bug Fixes

* **ci:** Restore aarch64 manylinux wheels for ring ([11bd8d3](https://github.com/denehoffman/gluex-rs/commit/11bd8d374917f2c81ccf4623dab3993ad5897814))

## [0.4.0](https://github.com/denehoffman/gluex-rs/compare/gluex-rs-v0.3.3...gluex-rs-v0.4.0) (2026-12-16)


### ⚠ BREAKING CHANGES

* **deps:** require laddu 0.35 for native wave tags
* **selection:** supply rf=RFConfig(max_side_bucket=...) when subtracting accidentals to specify the RF window for the production.
* **examples:** In the regularization example, --criterion only sorts the refits. Use --test-waves to request a test score. JSON output now attaches test_nll to the requested refit and omits the selected record.
* **pawian:** Remove particles= from write_pawian and pawian_sink. Use final_state_names for explicit ordering and set weights=True to preserve non-unit weights or weights=False to discard them. PawianSink::new now takes a path and accepts with_final_state.
* **fsroot:** Remove particles= from the Python FSRoot API. Use final_state_names to label input slots or choose output order. FsRootSource::new and FsRootSink::new take a path and support with_final_state_names.
* **amptools:** Drop particles= from the Python AmpTools APIs. Pass final_state_names for empty trees or ambiguous output. AmpToolsSource::new now takes only a path and accepts ordered slots through with_final_state_names.
* **pawian:** defer configuration generation and launch scripts
* **deps:** update laddu to 0.34.0
* **deps:** Rust callers sharing laddu types must use laddu 0.33. The Python package now requires laddu 0.33.
* **generation:** Rust callers using gluex-rs particle conversions with hddm must use hddm 0.3.
* **io:** FSRoot exports omit the s12 and s23 branches. Compute invariant masses from the stored four-vectors.

### Features

* **amptools:** Import configuration files as laddu models ([c4fd3c5](https://github.com/denehoffman/gluex-rs/commit/c4fd3c5429e662a19d65e8c05774be018a72cc72))
* **amptools:** Infer final states and select input weights ([df47a42](https://github.com/denehoffman/gluex-rs/commit/df47a42617a8e51d28af96dc6c0b3782bacb7843))
* **amptools:** Write native event trees from laddu datasets ([a02438d](https://github.com/denehoffman/gluex-rs/commit/a02438da5bd8cc3efeb1016426c1a246723d6405))
* **channels:** Build laddu channels from ReactionFilter configs ([85ce078](https://github.com/denehoffman/gluex-rs/commit/85ce078f689758a48c71eceb3d4359b721cfd439))
* **datasets:** Pair accepted and thrown MC files by run ([d3d5363](https://github.com/denehoffman/gluex-rs/commit/d3d53638ee81ddc9f1ba1d3eff7585ef956fa879))
* **datasets:** Resolve merged production data paths ([8c8b8bd](https://github.com/denehoffman/gluex-rs/commit/8c8b8bd716c37565802af85bf5b6203053e83850))
* **examples:** Let users choose which wave set to test ([179360b](https://github.com/denehoffman/gluex-rs/commit/179360b834faa6b5bb8c4d6b26f7e8f2ef54ea47))
* Expand GlueX analysis and external fit workflows ([8954c23](https://github.com/denehoffman/gluex-rs/commit/8954c23919ef4d71e488e99c9bf4787293a0b1f3))
* **fsroot:** Infer particle slots and validate weight branches ([9066db3](https://github.com/denehoffman/gluex-rs/commit/9066db390e7b829f80c9d7b66646558d668fa9ec))
* **generation:** Migrate the HDDM writer to hddm-rs 0.3 ([5b9cffa](https://github.com/denehoffman/gluex-rs/commit/5b9cffaf92425f600148f02ed564bce8e302ad31))
* **generation:** Plan run allocations from tagged flux ([203d6ea](https://github.com/denehoffman/gluex-rs/commit/203d6ea7626cac9f947be06bb77023e71d10eb14))
* **generation:** Write per-run HDDM files from a run plan ([59ee7b5](https://github.com/denehoffman/gluex-rs/commit/59ee7b505bf0bb13342eda458f4af18da13980fe))
* **io:** Construct tree schemas from ReactionFilter reactions ([06d8748](https://github.com/denehoffman/gluex-rs/commit/06d87481c176f584e1020de2cf9cc601bd37c28b))
* **io:** Link accepted and thrown MC entries ([cc67fe2](https://github.com/denehoffman/gluex-rs/commit/cc67fe2791f6a184c53c2d5da0d56c603df323ae))
* **io:** Project positions and indexed scalars from Analysis Trees ([31781da](https://github.com/denehoffman/gluex-rs/commit/31781dabe5a4040cf45d65504e6422491114d894))
* **io:** Read native Analysis Trees without CERN ROOT ([b9f04c4](https://github.com/denehoffman/gluex-rs/commit/b9f04c46d55519e72b9f6e1cbecf814485e3b80d))
* **io:** Read native GlueX Thrown Trees ([fb156a0](https://github.com/denehoffman/gluex-rs/commit/fb156a0588cb8c1c54161d5c03a52e57746c4e13))
* **io:** Select Analysis Tree combinations before flattening ([5f77441](https://github.com/denehoffman/gluex-rs/commit/5f774416ff762b9c9bdbc78ebdcd733abc61304d))
* **moments:** Adapt GlueX datasets for momentous extraction ([69bff44](https://github.com/denehoffman/gluex-rs/commit/69bff442b7752acedb22992b3beacbbfea3e6065))
* **pawian:** Infer output particles and guard against weight loss ([c22a670](https://github.com/denehoffman/gluex-rs/commit/c22a670861b4b1c9453420fb04889e6e26f3f732))
* **pdg:** Add edition-pinned quantity and measurement lookups ([3f617cf](https://github.com/denehoffman/gluex-rs/commit/3f617cf6296740022a5afe8af2f11496fefa131b))
* **pdg:** Convert pinned values to laddu estimates ([858fea3](https://github.com/denehoffman/gluex-rs/commit/858fea33a53411c8787606e18519a00b25cebd5e))
* **plotting:** Add GlueX Matplotlib style and Preliminary logo ([3677ad7](https://github.com/denehoffman/gluex-rs/commit/3677ad7fbb22006c4655c0766e81bfeaff8a19f7))
* **plotting:** Add kinematic-fit and invariant-mass diagnostics ([4116f20](https://github.com/denehoffman/gluex-rs/commit/4116f20051a926bce1f1cae96380efe4b32928b7))
* **pwa:** Build polarized two-pseudoscalar photoproduction models ([2aaf1b6](https://github.com/denehoffman/gluex-rs/commit/2aaf1b64e614230f3eec60d0c05f44dbcb8800da))
* **pwa:** Expose native laddu wave tags for resonance projections ([b492760](https://github.com/denehoffman/gluex-rs/commit/b4927605787d327fd8af9e0c2840e1a140d8c00b))
* **rucio:** List and download analysis datasets with a configured client ([7f8e892](https://github.com/denehoffman/gluex-rs/commit/7f8e892f5ff75caf6b03c2255c407b51382771fb))
* **selection:** Add hybrid RF subtraction and cut-flow plots ([ad541c1](https://github.com/denehoffman/gluex-rs/commit/ad541c1276185c25702230890359ffe9e71bc527))
* **selection:** Vary accidental scales by CCDB assignment and region ([672c7e4](https://github.com/denehoffman/gluex-rs/commit/672c7e49e76a4216a39713eab5c0b11c0580c19b))
* **systematics:** Compare systematic variations with the Barlow diagnostic ([4ae3c50](https://github.com/denehoffman/gluex-rs/commit/4ae3c504aaba80c2566fdfcfc15bed8d745772df))


### Bug Fixes

* **io:** Drop FSRoot invariant branches and support single-particle final states ([f892822](https://github.com/denehoffman/gluex-rs/commit/f892822da5b41528c608a3afe0a86fa376402ffb))
* **io:** Publish Pawian and HDDM outputs atomically ([cacd00e](https://github.com/denehoffman/gluex-rs/commit/cacd00e3cc4ef20ae9b0c7bd58c64106bccee96b))
* **io:** Read ROOT 6.40 FSRoot and AmpTools trees with uproot ([c2e3fc6](https://github.com/denehoffman/gluex-rs/commit/c2e3fc637acc5df88d2041be6fdb85dd0eefa155))
* **io:** Reject nonfinite Pawian weights and momenta ([74ba6f9](https://github.com/denehoffman/gluex-rs/commit/74ba6f9185dbd4501602aaa0127a4e7f249ddbf4))
* **io:** Stream FSRoot sink batches ([ddf59ce](https://github.com/denehoffman/gluex-rs/commit/ddf59ceca2ab07b03c1f3fddea0a21cda1026d14))
* **io:** Stream Pawian event batches ([b30facb](https://github.com/denehoffman/gluex-rs/commit/b30facbd5caf009da72342759d30b06c9ca2fe0c))
* **io:** Validate ROOT branch lengths while streaming ([99f2c21](https://github.com/denehoffman/gluex-rs/commit/99f2c2186012bc01313a3c8552ca1fd8bca5352e))
* **lumi:** Exclude noncoherent runs from polarized fallback ([a26c04f](https://github.com/denehoffman/gluex-rs/commit/a26c04fbfcb5f0ce40a4a7df898ac30929bcfe28))
* **lumi:** Match tagger calibration rows by channel ID ([1f07df1](https://github.com/denehoffman/gluex-rs/commit/1f07df15d8f5225e32edd322b137394b8dd27c04))
* **lumi:** Propagate correlated luminosity uncertainties ([98c5e38](https://github.com/denehoffman/gluex-rs/commit/98c5e38bc2d4c74b353253763edc661dca713668))
* **pdg:** Accept charge signs in edition-pinned identifiers ([51eb7cd](https://github.com/denehoffman/gluex-rs/commit/51eb7cd5a8224e0d785f6b47754b42bc25126c82))


### Miscellaneous Chores

* **deps:** Require laddu 0.35 for native wave tags ([b9dc1ed](https://github.com/denehoffman/gluex-rs/commit/b9dc1ed2a83dedb981744d6c1550195fd48c2fa7))
* **deps:** Update laddu to 0.33.0 ([8ee856f](https://github.com/denehoffman/gluex-rs/commit/8ee856ffc8cccef58151f0c9bf1969b8ba0087b4))
* **deps:** Update laddu to 0.34.0 ([80daf3b](https://github.com/denehoffman/gluex-rs/commit/80daf3b9e74be3adaf86853371640ce87f28e692))
* **pawian:** Defer configuration generation and launch scripts ([59a915a](https://github.com/denehoffman/gluex-rs/commit/59a915a13e963ca46ae72be7f5b1a0df741146a5))

## [0.3.3](https://github.com/denehoffman/gluex-rs/compare/gluex-rs-v0.3.2...gluex-rs-v0.3.3) (2026-12-05)


### Bug Fixes

* **ci:** Update Ruff and Ty checks ([53346dc](https://github.com/denehoffman/gluex-rs/commit/53346dc0c8e861a6c784eec00bd0a406eaf5c510))
* **luminosity:** Preserve shared target-density uncertainty ([c17f4fa](https://github.com/denehoffman/gluex-rs/commit/c17f4fa0f3fb4951f6e3358b25b40b6eec368c5c))
* **luminosity:** Shorten workflow collection ([41abac5](https://github.com/denehoffman/gluex-rs/commit/41abac5829326fc259dc17a6d3d8ba773ac2ba9a))

## [0.3.2](https://github.com/denehoffman/gluex-rs/compare/gluex-rs-v0.3.1...gluex-rs-v0.3.2) (2026-11-08)


### Bug Fixes

* **deps:** Adopt laddu 0.30.1 ([544f7a6](https://github.com/denehoffman/gluex-rs/commit/544f7a688acc27997edb11ece4fe9470548c1792))
* **release:** Refresh Cargo.lock for 0.3.1 ([5cb8245](https://github.com/denehoffman/gluex-rs/commit/5cb82454b5643aea7caf50d048826172fb24cdd1))

## [0.3.1](https://github.com/denehoffman/gluex-rs/compare/gluex-rs-v0.3.0...gluex-rs-v0.3.1) (2026-11-08)


### Bug Fixes

* Remove release candidate laddu version ([0e79289](https://github.com/denehoffman/gluex-rs/commit/0e792891ac32249302fdcfb31a2d276e9222aaa3))

## [0.3.0](https://github.com/denehoffman/gluex-rs/compare/gluex-rs-v0.2.1...gluex-rs-v0.3.0) (2026-10-20)


### ⚠ BREAKING CHANGES

* **io:** rename the AmpTools polarization option to pol_in_beam and update the laddu dependency to 0.28.

### Features

* **io:** Add AmpTools FSRoot and Pawian dataset I/O ([3c128fd](https://github.com/denehoffman/gluex-rs/commit/3c128fdbc4c733fa727758d8984d53ac380a23be))
* **io:** Use laddu format adapters for external I/O ([81410fd](https://github.com/denehoffman/gluex-rs/commit/81410fd89b17ebe6033b2c7dacddee49cb898c08))


### Bug Fixes

* **io:** Read native AmpTools float arrays ([3f610fa](https://github.com/denehoffman/gluex-rs/commit/3f610fad22b09ca69a0f9c2e2155f2806e02150c))
* Remove extra approved_production function that was only used for tests ([5644226](https://github.com/denehoffman/gluex-rs/commit/5644226bc620bd666adaa84a2ae2453c466c5b13))

## [0.2.1](https://github.com/denehoffman/gluex-rs/compare/gluex-rs-v0.2.0...gluex-rs-v0.2.1) (2026-09-12)


### Features

* Update all dependencies to latest versions ([5a8a3d4](https://github.com/denehoffman/gluex-rs/commit/5a8a3d4a75fc708f29e751ed9b2ed6265490aae3))

## [0.2.0](https://github.com/denehoffman/gluex-rs/compare/gluex-rs-v0.1.7...gluex-rs-v0.2.0) (2026-09-12)


### ⚠ BREAKING CHANGES

* deepen run and calibration queries
* resolve coherent peak from CCDB
* **database:** unify calibrated run selection
* **database:** complete unified API frontier
* **database:** complete unified database API acceptance
* **database:** replace the path-owning luminosity calculator and context with GlueX workflows.
* **database:** add projections history and refresh
* **database:** RunProvenance no longer implements PartialEq or Eq because it now retains explicit predicate expressions.

### Features

* Add independently configured GlueX database sessions ([5b2df1b](https://github.com/denehoffman/gluex-rs/commit/5b2df1b00ead7c6b795def45079fcfe85ce5d7c8))
* Add read-only raw queries and recorded run selections ([f8658ff](https://github.com/denehoffman/gluex-rs/commit/f8658ff89344bdc91983a6c6fdcdc0bebdce2e85))
* **database:** Add projections history and refresh ([6758324](https://github.com/denehoffman/gluex-rs/commit/675832453d7cf0166f5359b228467c2f06d66e71))
* **database:** Add typed predicates and calibration queries ([3f4f07d](https://github.com/denehoffman/gluex-rs/commit/3f4f07d2e84f0ec1ec147b5554302dd7e7159885))
* **database:** Add workload and execution foundations ([557c8f3](https://github.com/denehoffman/gluex-rs/commit/557c8f39c22a8e7232872ae89a2f7d56bcfeaace))
* **database:** Complete execution and provenance frontier ([6307473](https://github.com/denehoffman/gluex-rs/commit/6307473f9e446bf86c71f3fc09fe75c621a9cea2))
* **database:** Complete read execution APIs ([59e659b](https://github.com/denehoffman/gluex-rs/commit/59e659b121f5045fe4f6c2e251762d7e9e886e5d))
* **database:** Complete unified API frontier ([ed06b75](https://github.com/denehoffman/gluex-rs/commit/ed06b75ae128377b90e37ad6259e5389045d4c45))
* **database:** Complete unified query and luminosity workflows ([3973420](https://github.com/denehoffman/gluex-rs/commit/3973420581b2baa7c5e6da7587355223f744381e))
* **database:** Unify calibrated run selection ([22b1c64](https://github.com/denehoffman/gluex-rs/commit/22b1c644d0dd43141886ae85ced7f9836ce2aae8))
* Deepen run and calibration queries ([d9623a4](https://github.com/denehoffman/gluex-rs/commit/d9623a4b4e1213f65ca2532efbe6f46f4f094f83))
* Improve REST metadata and Python imports ([69406f0](https://github.com/denehoffman/gluex-rs/commit/69406f02d9d76674d98e72b63393eddd7dad65e9))
* **python:** Refine database query and stub APIs ([b49fb60](https://github.com/denehoffman/gluex-rs/commit/b49fb60e2dd22b231b736cbb9d72ae8941c014da))
* Resolve coherent peak from CCDB ([b896191](https://github.com/denehoffman/gluex-rs/commit/b896191f33a5498eca5f91a3202f2d15aa650705))


### Bug Fixes

* **database:** Complete unified database API acceptance ([cafcea8](https://github.com/denehoffman/gluex-rs/commit/cafcea824ce6a571c07a6b6628c2c3160a4453ea))
* **luminosity:** Apply calibrated endpoint scaling ([83a8284](https://github.com/denehoffman/gluex-rs/commit/83a828470ba9eeb29f558f73a24122fb31af4c7c))

## [0.1.7](https://github.com/denehoffman/gluex-rs/compare/gluex-rs-v0.1.0...gluex-rs-v0.1.7) (2026-08-19)


### ⚠ BREAKING CHANGES

* unify workspace into one crate
* move CLI ownership to gluex facade
* consolidate Python bindings into gluex package
* audit facade APIs for unified bindings
* align REST/timestamp APIs across crates and Python bindings
* **gluex-lumi:** introduce Context/Luminosity API and update CLI

### Features

* Add argument for skipping runs in gluex-lumi ([f45cf5e](https://github.com/denehoffman/gluex-rs/commit/f45cf5ee513a729834ab18d1cdf0f1da17dbac0a))
* Add batched writing with proper event numbers ([1782f89](https://github.com/denehoffman/gluex-rs/commit/1782f895cebdc18e9abc9a7bbb80263a62af4684))
* Add convenience methods for creating and filling histograms ([22b162e](https://github.com/denehoffman/gluex-rs/commit/22b162eb7e89be5c3caee7b15eac2a1ffed23380))
* Add convenience methods for Data and improve access performance ([614e151](https://github.com/denehoffman/gluex-rs/commit/614e1515431c0e087f4ffed03f239eb58ff17975))
* Add fetch method which incorporates REST version timestamps and run period selection ([ef0a6eb](https://github.com/denehoffman/gluex-rs/commit/ef0a6eb25acb77d743f790c5923bf940198a5470))
* Add generate-import-lib feature to PyO3 to enable pypy builds on windows x64 ([0ce3c68](https://github.com/denehoffman/gluex-rs/commit/0ce3c68dcb5a29d6b0b25fc3b3ffee8bdbb2f323))
* Add gluex hddm generation example ([fbddaca](https://github.com/denehoffman/gluex-rs/commit/fbddacab3871f20adf7b8ccf791f393827769669))
* Add gluex mc generation crate ([08095f4](https://github.com/denehoffman/gluex-rs/commit/08095f455728ac84b7a0e630da582ddd5c4e9f02))
* Add prelude, use CCDBResult alias, and add column_types to RowView and column iterators ([8d2c96a](https://github.com/denehoffman/gluex-rs/commit/8d2c96af1592ce844a6b99a29cb12199eeee9814))
* Add python interface, rename Database to CCDB, and add a lot of helpers/alternate methods. rename subdir(s) to dir(s) ([09508a5](https://github.com/denehoffman/gluex-rs/commit/09508a5c356b224371bf429583f87d496b838b1a))
* Add run period arguments to fetch and fix aliases type hinting ([91e128b](https://github.com/denehoffman/gluex-rs/commit/91e128b059c385f3d6f2e7951ae1107144b141e1))
* Add run_range and contains methods to RunPeriod ([b949014](https://github.com/denehoffman/gluex-rs/commit/b9490143127543ade2a9d240a0ff614c05656863))
* Align REST/timestamp APIs across crates and Python bindings ([ce01c18](https://github.com/denehoffman/gluex-rs/commit/ce01c1835c8761c374c29db580e9805dd97c7f56))
* Cache queries and variations, and ensure the temp database for run number requests is in-memory ([0e10661](https://github.com/denehoffman/gluex-rs/commit/0e1066117ffeb28923bb83dd27f2799430085906))
* Consolidate Python bindings into gluex package ([414dfc3](https://github.com/denehoffman/gluex-rs/commit/414dfc3fb1ef91e02478da488d8991ffc2c744ab))
* **core:** Add equivalent of particleType.h ([f67ab2e](https://github.com/denehoffman/gluex-rs/commit/f67ab2eaf5dd0b7285aef95c28fdb9f2b6b02474))
* **core:** Add shared path resolver and adopt across crates ([c2c9620](https://github.com/denehoffman/gluex-rs/commit/c2c9620ca0b396acb048fec5c3d595d6e8ef3ac2))
* **detectors.rs:** Add enums for dealing with GlueX detectors ([1e8f2b0](https://github.com/denehoffman/gluex-rs/commit/1e8f2b0cb59d03ab8bb243b3566d54893711ea5c))
* Establish unified Python luminosity package ([ad9dfe5](https://github.com/denehoffman/gluex-rs/commit/ad9dfe538117491574e0d9b63f0d930a9469162e))
* Expose shared core types in unified Python package ([edd9f57](https://github.com/denehoffman/gluex-rs/commit/edd9f57fb0ff2c2f20c3008790e9d265b5c9b8a1))
* First draft of RCDB function, move some constants into gluex-core ([dfda19d](https://github.com/denehoffman/gluex-rs/commit/dfda19d5c7a747562d931f73663d858799bf7c87))
* First full impl of gluex-lumi, but it's slow due to RCDB, and gluex-ccdb-py won't build ([7b07372](https://github.com/denehoffman/gluex-rs/commit/7b07372d9c43537baf51cb71691fabb973bea21f))
* Full lints and precommits plus a Justfile to round it all out ([8e4310d](https://github.com/denehoffman/gluex-rs/commit/8e4310d505b9b31b6037c01452463d66ba38f385))
* **generation:** Add Python-authored standalone event generation ([f1e290e](https://github.com/denehoffman/gluex-rs/commit/f1e290eff358ba51f2739a13430101b41d118b09))
* **generation:** Expose shared Monte Carlo runner to Python ([7c3fdf9](https://github.com/denehoffman/gluex-rs/commit/7c3fdf997ed9d103862cd67c8e221d3420184bd3))
* **gluex-ccdb:** Add CCDB_CONNECTION default constructor and align docs/tests ([025ea46](https://github.com/denehoffman/gluex-rs/commit/025ea46da3edf39419b406628416d2e22dbbd571))
* **gluex-rcdb:** Add RCDB_CONNECTION default constructor and align docs/tests ([00265a3](https://github.com/denehoffman/gluex-rs/commit/00265a39f35ed0674972bbc61702479911b6ca98))
* **histograms.rs:** Add some helper methods to the Histogram class ([ad391c7](https://github.com/denehoffman/gluex-rs/commit/ad391c757e390b7b5bc8160d3e07cf5c631740d3))
* **histograms:** Consolidate histogram errors into a single error type rather than asserts ([8c4ae68](https://github.com/denehoffman/gluex-rs/commit/8c4ae684f572f8422a6555275ff5f284ec0d4614))
* **lumi-py:** Add python bindings and plotting CLI ([3fb3521](https://github.com/denehoffman/gluex-rs/commit/3fb35214a8e190864508f6037dbcd818b2869735))
* Migrate database bindings into unified Python package ([8cb733b](https://github.com/denehoffman/gluex-rs/commit/8cb733b139f902f4c0a0380af5b60f9fecd87607))
* Move CLI ownership to gluex facade ([cf711a6](https://github.com/denehoffman/gluex-rs/commit/cf711a64a895737d61a3b0327965b7db696d6c2c))
* **rcdb:** First draft of RCDB python interface ([a3da761](https://github.com/denehoffman/gluex-rs/commit/a3da761250b62b71221e9f2493f734e172391ed9))
* Release-ready I hope ([aebbf2d](https://github.com/denehoffman/gluex-rs/commit/aebbf2d481f273caaf8987efb55aab72706131a4))
* Restructure crates a bit and add RCDB skeleton crate ([8f1ba69](https://github.com/denehoffman/gluex-rs/commit/8f1ba698b240ac20b2a624d905d8bb820b6a76a6))
* Separate Python crates, add lots of clippy lints, add precommit, and a few other small API changes ([d4de1b6](https://github.com/denehoffman/gluex-rs/commit/d4de1b6a39571d0bc58c769af6514a7c63f49c30))
* Simplify plot argument in Python CLI ([58b8e76](https://github.com/denehoffman/gluex-rs/commit/58b8e76f20e439d79f019d04157b5d348cee16f7))
* Update lumi rest version handling ([15427e5](https://github.com/denehoffman/gluex-rs/commit/15427e523b35966caaecc280f976264f6c16d8a6))
* Update REST version selections, calibration times, and the overall CLI for gluex-lumi to be more informative ([1156773](https://github.com/denehoffman/gluex-rs/commit/1156773210c364ac09f98566a58895ee1b3391b5))


### Bug Fixes

* Add some helper methods to Data/RowView and change accessor function names ([7d9f979](https://github.com/denehoffman/gluex-rs/commit/7d9f979127ed1585bdd310bdb59a7aa17260dfbe))
* Add tests and found flipped column/row arguments in python API ([a8c0460](https://github.com/denehoffman/gluex-rs/commit/a8c046027c6c71a3883cf7a48f9ae3adc025365a))
* Align laddu dependency with generated batch api ([80e0c69](https://github.com/denehoffman/gluex-rs/commit/80e0c696e421c25e943591948723bea6548b8516))
* Bump dependency versions manually since Release-Please doesn't seem to want to ([decf95b](https://github.com/denehoffman/gluex-rs/commit/decf95b259d1d30c0c3d54754e5df858feb8bcbc))
* Bump internal dependencies and allow release-please to bump them in the future ([05faad5](https://github.com/denehoffman/gluex-rs/commit/05faad5afb33cbbe1c081632e2e5d8e5ab529756))
* Bump minimum python version ([1e78225](https://github.com/denehoffman/gluex-rs/commit/1e78225498b69731c9186ecd5bcc30d24fcad166))
* Change cargo layout to hopefully force dependency syncing ([ebb8163](https://github.com/denehoffman/gluex-rs/commit/ebb8163dc40962aea84b88924de0c09e78938d8c))
* Change release-please paths to update dependencies ([fc47fed](https://github.com/denehoffman/gluex-rs/commit/fc47fedecbadd3de3401a57ef9282c019b7fae2a))
* Change timestamp getter names and add comments/descriptions to python ([99c396f](https://github.com/denehoffman/gluex-rs/commit/99c396f74d201ba0e5bff0e26e1bd2752b5bea78))
* Clear ty check ([71a1f0d](https://github.com/denehoffman/gluex-rs/commit/71a1f0d982ceaa48242f8af13fba163918396b11))
* Correct --exclude-runs parsing in CLI ([17776bb](https://github.com/denehoffman/gluex-rs/commit/17776bb7ab3d4c8b1a154582fd5db884728b1c50))
* Correct pytest imports ([b39ab19](https://github.com/denehoffman/gluex-rs/commit/b39ab19284a87f4bd21363b231199f82d78fb602))
* Flatten error types and fix some CI issues ([ff4f71f](https://github.com/denehoffman/gluex-rs/commit/ff4f71fd103bf2741aa36f7205c40d2f5a0c037d))
* **gluex-ccdb-py:** Release gluex-ccdb-py-v0.1.5 ([a0cfa95](https://github.com/denehoffman/gluex-rs/commit/a0cfa95edf2e6e5c43496f9e424783238799c5ec))
* **gluex-ccdb:** Release gluex-ccdb-v0.1.5 ([c7f1245](https://github.com/denehoffman/gluex-rs/commit/c7f124526ee1ccc5cd8b99f8c847e72ed7a42852))
* **gluex-core:** Consolidate error types for gluex-core ([4c69615](https://github.com/denehoffman/gluex-rs/commit/4c6961585f0281ac0dbf2f2cc48b7034dc9842e2))
* **gluex-lumi-py:** Release gluex-lumi-py-v0.1.7 ([c74ab0b](https://github.com/denehoffman/gluex-rs/commit/c74ab0be7254e558bae21149ec025338cfecba6b))
* **gluex-lumi:** Add defaults for bins/min/max in CLI ([4eea103](https://github.com/denehoffman/gluex-rs/commit/4eea1031d4aed2504c9faece60cb4a45bb4549dd))
* **gluex-lumi:** Clippy lints ([123b44a](https://github.com/denehoffman/gluex-rs/commit/123b44ad43401b9e003fb225ec9858d1334a57da))
* **gluex-lumi:** Release gluex-lumi-v0.1.7 ([c61aac8](https://github.com/denehoffman/gluex-rs/commit/c61aac898ed66d068dd13ba7c258c2ae0cedae5a))
* **gluex-rcdb-py:** Release gluex-rcdb-py-v0.1.7 ([6649f15](https://github.com/denehoffman/gluex-rs/commit/6649f15ded268475e8822f303f3319f5802c16de))
* **gluex-rcdb:** Release gluex-rcdb-v0.1.7 ([a4acfb0](https://github.com/denehoffman/gluex-rs/commit/a4acfb026faf8faa6d5b85f4377322a19e5602e8))
* Handle RP2019_11 calibration override ([a330993](https://github.com/denehoffman/gluex-rs/commit/a330993282ee4ce7f3f58bbaae69609c37d1c99a))
* Move fixtures into the proper test folder ([9e9c286](https://github.com/denehoffman/gluex-rs/commit/9e9c2869ddbbfe246414734b07e8015c8fa536d3))
* Update pre-commit and fix tests ([45e087e](https://github.com/denehoffman/gluex-rs/commit/45e087e8e7be4b18694eac74b6fb51024b1c49ab))
* Use laddu's ScalarSource for generation ([8359026](https://github.com/denehoffman/gluex-rs/commit/83590268e3410836d81a510d31a2309b69970544))


### Performance Improvements

* **ccdb:** Speed up column layout reuse and vault parsing ([cc51d3c](https://github.com/denehoffman/gluex-rs/commit/cc51d3c52c6ea21a63e2b6a731b0aa5b22952481))
* **gluex-rcdb:** Benchmark and force run-number index ([a439456](https://github.com/denehoffman/gluex-rs/commit/a43945639bf158c29819eeefe240e0d42df3681f))
* Move temp table creation to database open statement ([e06c6bf](https://github.com/denehoffman/gluex-rs/commit/e06c6bf33ab43c4451db2db0904d0e2371051582))
* Revert from using temp tables to just grabbing all the constant set data when we get assignments ([4c6744c](https://github.com/denehoffman/gluex-rs/commit/4c6744c68a992754b73cfa376b269b11311bcb4b))


### Code Refactoring

* Audit facade APIs for unified bindings ([6ded128](https://github.com/denehoffman/gluex-rs/commit/6ded12890b9f52583a22c243f8cd4aacbdec4ac1))
* **gluex-lumi:** Introduce Context/Luminosity API and update CLI ([396c04f](https://github.com/denehoffman/gluex-rs/commit/396c04f755879de6a627a58481ae8ae492a32eb0))
* Unify workspace into one crate ([3f8e931](https://github.com/denehoffman/gluex-rs/commit/3f8e9316e30f6f18a1649c691672ed2a95d649de))

## Changelog

Release Please maintains this changelog for the unified `gluex-rs` package.
