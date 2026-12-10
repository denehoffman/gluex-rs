# Prepare a PAWIAN photoproduction fit

Build the fit in Python from a GlueX reaction, its reconstructed event
columns, and the waves for each produced resonance. The current renderer
targets `gammapReactionApp` with reflectivity production, a proton recoil,
and canonical decays to two pseudoscalars. The resonance name and spin
must agree with the PAWIAN particle table. Wave declarations use
`gluex.pwa.TwoPseudoscalarWave` for the nonflip sector.

```python
from pathlib import Path

import gluex
import laddu as ld
from gluex import pawian

reaction = gluex.channels.Reaction("1_14__16_16_14")
daughters = ("k_short_1", "k_short_2")
s = gluex.pwa.TwoPseudoscalarWave(l=ld.L(0), m=ld.M(0), reflectivity=ld.Parity.POSITIVE)
d = gluex.pwa.TwoPseudoscalarWave(l=ld.L(2), m=ld.M(2), reflectivity=ld.Parity.POSITIVE)
config = pawian.PawianConfig(
    reaction,
    [
        pawian.Production("f0(1500)", daughters=daughters, waves=[s]),
        pawian.Production("f2(1270)", daughters=daughters, waves=[d]),
    ],
    data="data.dat",
    accepted_mc="accepted.dat",
    beam_energy=8.5,
    layout=pawian.EventLayout(polarization=True, data_weights=True),
    mass_range=(1.50, 1.55),
)
job = config.write("fit")
config.write_data(data)
config.write_accepted_mc(accepted_mc)
```

`job` refers to `fit/fit.cfg` and `fit/start.dat`. Use
`config.render(parameter_file="fit/start.dat")` to inspect both as strings
before writing. The explicit event-export methods apply the same layout as
the configuration, and may be omitted when the event files already exist.

The default event order is recoil followed by the first production's
ordered daughters. Supply `EventLayout(final_state=...)` to match an
existing order. The kaon slots above describe reconstructed kaons even
when their charged-pion decays appear in the GlueX reaction. By default
events use `Px Py Pz E` in GeV with unit weights and no polarization
fields. Both files share the polarization and momentum layout, with
separate weight flags. `beam_energy` sets the nominal positive-Z
projectile and the initial state with a stationary proton.
[Event I/O](format-io.md) · [PAWIAN parser arguments](https://panda-wiki.gsi.de/PWA/ParserArguments)

The starting parameters fix the inactive waves, a phase per reflectivity
and one reference magnitude. The channel normalization floats. Edit
`start.dat` for different starting values. PAWIAN limits its input using
`max_data_events` and `mc_to_data_ratio`. Set those to cover the intended
sample sizes.

## Run locally or with workers

An external PAWIAN installation supplies `gammapReactionApp` and its
environment. A script inherits that environment and uses the caller's
working directory for PAWIAN outputs.

```python
job.write_script(Path("fit/run.sh"), name="_local")
job.write_script(Path("fit/server.sh"), pawian.Server(clients=2, port=22222), name="_server")
job.write_script(Path("fit/client.sh"), pawian.Client("fit-host", port=22222), name="_client")
```

For a distributed fit, start the server first and run the client script on
each worker. The server binds on all interfaces. Every worker needs the
declared paths and the same ordered event files because the server sends
entry ranges to the workers. Use `job.command(...)` when a process manager
or scheduler takes a list of arguments directly.

To check the generated parameter names against the installed PAWIAN
dialect, run the native dump from a scratch directory and compare the
result with `start.dat`.

```python
from subprocess import run

check = job.command(pawian.LocalMode.DEFAULT_PARAMETERS, name="_check")
run(check, cwd="fit", check=True)
job.check_parameter_names("fit/defaultparams_check.dat")
```

This exercises the native config parser and parameter declarations. Fit a
small sample before moving to production data, especially when changing
the PAWIAN build or the particle table.
