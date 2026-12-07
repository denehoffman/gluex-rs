# Polarized partial-wave models

`gluex.pwa.two_pseudoscalar_photoproduction()` builds a native laddu model for mass-binned
photoproduction of two pseudoscalars. Declare the waves and pass the
ordered daughter slots and recoil from the channel.

```python
import gluex
import laddu as ld

reaction = gluex.channels.Reaction("1_14__16_16_14")
s = gluex.pwa.TwoPseudoscalarWave(l=ld.L(0), m=ld.M(0), reflectivity=ld.Parity.POSITIVE)
d = gluex.pwa.TwoPseudoscalarWave(l=ld.L(2), m=ld.M(2), reflectivity=ld.Parity.POSITIVE)
model = gluex.pwa.two_pseudoscalar_photoproduction(
    reaction.to_laddu(),
    daughters=("k_short_1", "k_short_2"),
    recoil="proton",
    waves=[s, d],
)
d_wave = model.projection([d.label])
```

The wave takes orbital angular momentum `l` and its integer projection `m`
with `|m| <= l`. The daughter spins are zero, so their total angular momentum
is `J = l`. If you selected a `laddu.PartialWave`, pass its `.l` to the constructor.
The first daughter sets the decay angles. For identical pseudoscalars the
builder requires even `l`, so exchanging the daughter slots leaves the
intensity invariant. A channel constructed from a ReactionFilter reaction
already carries the particle metadata. Supply identifiable pseudoscalar
metadata on daughter edges when constructing a laddu channel directly. Use
laddu's selection rules to choose candidate waves. [laddu quantum rules](https://github.com/denehoffman/laddu/blob/v0.31.0/docs/tutorials/quantum-rules.md)

The default helicity frame uses the direction opposite the recoil in the
pair rest frame. Pass `frame=gluex.pwa.Frame.GOTTFRIED_JACKSON` to use the
photon direction there. The beam and recoil define the production plane.
The default beam slot is `beam`. [Hall D Zlm implementation](https://github.com/JeffersonLab/halld_sim/blob/master/src/libraries/AMPTOOLS_AMPS/Zlm.cc)

By default the dataset supplies scalar columns `pol_magnitude` from 0 to 1
and `pol_angle` in radians. Set `polarization_magnitude=` and
`polarization_angle=` to use constants or laddu expressions for other
columns. Each reflectivity coherently sums its waves, and the two
reflectivities contribute separate intensities. The normalization follows
the GlueX convention used in the polarized kaon-pair analysis.
[`K_S K_S` reference model](https://github.com/denehoffman/gluex-ksks-analysis/blob/fe10f69/src/gluex_ksks/amplitudes.py)

The model fixes one phase in each reflectivity sector and one magnitude
across the model. The default reference order is positive reflectivity
first, then increasing `l`, `|m|`, and signed `m`. Set `reference=d` to
fix that wave's magnitude to one and its sector phase to zero. The other
sector uses its first wave in the same order. Free coefficients use
magnitude and phase parameters named after the wave tag.

For an extended fit, pass a positive real `intensity_scale=` expression.
It multiplies the complete intensity once. Use a positive parameterization
or fit bounds when the scale varies.

For a shape-only example that scans lasso and ridge penalties and validates an
unpenalized refit, see [Select waves with regularization](regularization.md).
