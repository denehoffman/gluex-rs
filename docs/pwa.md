# Polarized partial-wave models

`gluex.pwa.two_pseudoscalar_photoproduction()` builds a native laddu model for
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
laddu's selection rules to choose candidate waves. [laddu quantum rules](https://github.com/denehoffman/laddu/blob/v0.35.2/docs/tutorials/quantum-rules.md)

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

## Mass-dependent amplitudes

Supply a scalar laddu amplitude expression per wave in `dynamics=`. The
expression can be complex and can depend on event kinematics and fit
parameters. It multiplies the wave coefficient before the coherent sum,
so its phase affects interference. Waves without an entry have unit
dynamics. The same builder can be used for binned and unbinned fits.

```python
# This dataset has explicit p4 columns for the two reconstructed kaons.
mass = (ld.Vec4.event("k_short_1") + ld.Vec4.event("k_short_2")).mass()
pole = 1.27 * 0.18
dynamics = pole / (1.27**2 - mass**2 - ld.complex(0.0, pole))
model = gluex.pwa.two_pseudoscalar_photoproduction(
    reaction.to_laddu(),
    daughters=("k_short_1", "k_short_2"),
    recoil="proton",
    waves=[s, d],
    dynamics={d: dynamics},
)
```

Choose line shapes and fix any redundant scales or phases in their
parameterization. Each wave retains its usual projection label.

## Project a resonance across waves or in one wave

With laddu 0.35, `wave.tag` is a native `laddu.Tag`. The text in
`wave.label` still names the fit parameters. Tag the individual line
shapes before adding them, then pass the sum to `dynamics`. Here both
D waves share the same two line shapes for illustration.

```python
d0 = gluex.pwa.TwoPseudoscalarWave(l=ld.L(2), m=ld.M(0), reflectivity=ld.Parity.POSITIVE)
d2 = d
f = ld.Tag("f2(1270)")
g = ld.Tag("f2(1525)")

k1, k2 = map(ld.Vec4.event, ("k_short_1", "k_short_2"))
s_kk = (k1 + k2).m2()
shared = (
    ld.breit_wigner(s_kk, mass=1.27, width=0.18).tagged(f)
    + ld.breit_wigner(s_kk, mass=1.525, width=0.075).tagged(g)
)
model = gluex.pwa.two_pseudoscalar_photoproduction(
    reaction.to_laddu(bindings={"k_short_1": "k_short_1", "k_short_2": "k_short_2"}),
    daughters=("k_short_1", "k_short_2"),
    recoil="proton",
    waves=[d0, d2],
    reference=d0,
    dynamics={d0: shared, d2: shared},
)

all_d2 = model.projection(d2.tag)
all_f = model.projection(f)
f_in_d2 = model.projection(d2.tag & f)
rest_of_d2 = model.projection(d2.tag & ~f)
```

`d2.tag | f` includes all of D2 and the `f2(1270)` contribution in D0.
The overlap counts once. The list `[d2.label, f.name]` gives the same
union. Use `&` for the intersection. Each reflectivity retains the
interference of its selected contributions. The string form
`model.projection([d2.label])` also selects the complete wave.
[laddu projection tutorial](https://github.com/denehoffman/laddu/blob/v0.35.2/docs/tutorials/tag-projections.md)

### Project a signal with an untagged background

When migrating to laddu 0.35, check any untagged terms you add to a
resonance. They belong to the enclosing wave and drop out when you
select just the resonance. For example, give D2 a signal amplitude of
one and an untagged background amplitude of two.

```python
signal = ld.Tag("signal")
model = gluex.pwa.two_pseudoscalar_photoproduction(
    reaction.to_laddu(),
    daughters=("k_short_1", "k_short_2"),
    recoil="proton",
    waves=[d2],
    dynamics={d2: ld.Expr(1.0).tagged(signal) + 2.0},
)

full_d2 = model.projection(d2.tag)
signal_only = model.projection(d2.tag & signal)
background_only = model.projection(d2.tag & ~signal)
```

Relative to the same D2 wave with unit amplitude, the signal intensity
is 1 and the background intensity is 4. The full wave has intensity
`|1 + 2|² = 9`. The remaining 4 comes from interference. Adding the
two projected intensities loses that interference.

In a model with more contributions, `d2.tag & ~signal` keeps everything
else in D2. Give the background its own tag if you need to isolate it.

For a shape-only example that scans lasso and ridge penalties and validates an
unpenalized refit, see [Select waves with regularization](regularization.md).
