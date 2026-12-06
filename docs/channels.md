# ReactionFilter channels

Use the GlueX ReactionFilter definition from an analysis launch to name the
particles and decays in a laddu analysis channel.

```python
from gluex.channels import Reaction

reaction = Reaction(
    """
    Reaction1 1_14__14_16_16
    Reaction1:Name ksks
    Reaction1:Flags B4_M16
    """
)
channel = reaction.to_laddu()
print(channel.edge_names)
# ['beam', 'target', 'proton', 'k_short_1', 'k_short_2',
#  'pi_minus_1', 'pi_plus_1', 'pi_minus_2', 'pi_plus_2']
```

For a config on disk, use `Reaction(path="launch.conf", reaction=3)`.
`reaction=3` selects the label `Reaction3`. A config with one reaction can omit
`reaction=`. A positional string can contain an indented multiline config or
a bare production string such as `"1_14__14_8_9"`.

Inspect `reaction.slots` for particle species, names, and zero-based production
or decay positions. `AnalysisTreeSchema(reaction=reaction, tree=tree)` and
`ThrownTreeSchema(reaction=reaction)` use the same names as the channel.
[Tree schemas and Parquet export](format-io.md#gluex-analysis-trees)

In the example above, `reaction.steps` contains the
production followed by the two kaon decays. `step.default_decay` identifies a
decay supplied by the pinned `halld_recon` 5.14.1 convention. Explicit
`ReactionN:DecayK` rows for the same species are consumed in parameter-key
order as ReactionFilter walks the topology. Reconstruction flags are available
as `reaction.flags`. [Pinned ReactionFilter implementation](https://github.com/JeffersonLab/halld_recon/blob/16b97ef46c404d22d6864ddb4fcac53546c2db72/src/plugins/Analysis/ReactionFilter/DReaction_factory_ReactionFilter.cc)

The channel takes the beam and observed final particles from the corresponding
dataset columns. The target is at rest with the mass of the species declared
in the production reaction. To use different column names or a supplied
four-vector, bind the relevant slots explicitly.

```python
channel = reaction.to_laddu(
    bindings={"beam": "beam_measured", "k_short_1": "k_short_1_fitted"},
)
```

Bindings take either a column name or a `laddu.Vec4`. By default, laddu infers
intermediate and missing momenta by conservation. A missing product such as
`m7` retains its particle species. An inclusive `m0` becomes a slot called
`missing` with no assigned species, so `channel.s("missing")` gives its
missing-mass-squared expression when the momentum can be resolved. If the
available momenta leave a step underdetermined, the builder identifies the
vertex and edge in the error.
