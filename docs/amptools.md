# Import an AmpTools configuration

`gluex.amptools.AmpToolsConfig(path)` loads and expands a config file. The
object exposes its reactions, coherent sums, amplitude factors, input readers,
and normalization file declarations. Every expanded directive and amplitude
factor records the file and line where it was written.

```python
import gluex

config = gluex.amptools.AmpToolsConfig("fit.cfg")
for reaction in config.reactions:
    print(reaction.name, reaction.particles)
    for reader in reaction.datasets:
        print(reader.keyword, reader.arguments)

reaction = config.reaction("EtaPi0")
event_format = reaction.event_format(pol_in_beam=True)
data = event_format.read("data.root")
model = config.to_laddu(reaction=reaction.name)
```

Use `config.reaction()` when the config declares exactly one reaction.
For simultaneous fits, pass the exact name after loop expansion, as in
`config.reaction("EtaPi0")`. A missing or ambiguous selection raises
`ValueError` and lists the available names. You can inspect a reaction
even if its amplitude classes cannot be translated to laddu.

`config.to_laddu()` still returns a dict of all models in declaration
order, even for a single reaction. Pass `reaction=` for one model.

Models read `beam` at AmpTools index zero and `final_1`, `final_2`, and so on
for particles in config order. Use `reaction.event_format()` to read or write
with those names and the particle count in the reaction declaration.
Pass `pol_in_beam=True` when polarization is encoded in the beam branches.

If one sample uses a different weight branch, select it just for that sample.
The format requires a `Float_t` input branch with the specified name. Writing
always puts the weights in `Weight`. [AmpTools event I/O](format-io.md#amptools-events)

```python
weighted = reaction.event_format(pol_in_beam=True, input_weight_branch="sWeight")
data = weighted.read("weighted.root")
weighted.write(data, "standard.root")
mc = event_format.read("accepted.root")
```

Read data and MC separately and choose the corresponding laddu likelihood
terms. The reader class, arguments, and `normintfile` are available for
inspection. The converter builds the model independently of those files.
For the AmpTools extended likelihood with unit-weight generated MC and no
separate background reader, divide accepted-MC row weights by the number
of generated events before supplying them to `laddu.ExtendedNLL`.
AmpTools also divides each data intensity by
the data row count in the log term by default. This adds a constant to the
objective value for a fixed sample. [AmpTools likelihood](https://github.com/mashephe/AmpTools/blob/master/AmpTools/IUAmpTools/LikelihoodCalculator.cc)
· [AmpTools normalization integrals](https://github.com/mashephe/AmpTools/blob/master/AmpTools/IUAmpTools/NormIntInterface.cc)

## Supported model syntax

Use `include`, `define`, and `loop` to expand declarations. Simultaneous loop
variables expand in lockstep. Includes can be resolved from the current
working directory or relative to the file that includes them.

The converter supports `reaction`, `sum`, `amplitude`, `initialize`,
`constrain`, `scale`, `permute`, and floating, fixed, or bounded
`parameter` declarations. For an amplitude with several factors, it
multiplies the factors for each ordering, then adds those products with
AmpTools' permutation normalization. Each term has its own scale and appears
under its `reaction::sum::amplitude` tag. Terms interfere within each coherent
sum. Constrained terms use the same Cartesian production parameter names,
even across reactions. These names end in `::re` and `::im` as applicable.
AmpTools polar initialization sets the starting Cartesian value.

Supported factor classes include `Uniform`, `ComplexCoeff`, `PhaseOffset`,
`BreitWigner`, `BreitWigner3body`, `Zlm`, `Ylm`, `TwoPSAngles`,
`TwoPSHelicity`, `ThreePiAngles`, `ThreePiAnglesSchilling`,
`TwoPiAngles`, and `Vec_ps_refl`.
Use at least one `[parameter]` with `ComplexCoeff` so AmpTools initializes
the coefficient.
Use numeric constants for fixed polarization angles, in degrees where
expected by AmpTools. The short forms of `Zlm` and `Vec_ps_refl` read
the eventwise polarization columns. The vector factor supports
`omega3pi`, `omegagpi0`, and `nobarrier`. Polarization specified by ROOT
histogram files, Gaussian constraints, and custom likelihood directives
produce source-located errors on conversion.
[AmpTools config parser](https://github.com/mashephe/AmpTools/blob/master/AmpTools/IUAmpTools/ConfigFileParser.cc)
· [GlueX amplitude catalog](https://github.com/JeffersonLab/halld_sim/tree/512830505eda3ee8dff941be389e5560b4f79765/src/libraries/AMPTOOLS_AMPS)
