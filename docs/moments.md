# Angular moments with momentous

Install the optional extra on Python 3.12 or newer. The extra uses momentous
0.2 or 0.3 with laddu 0.35. The base gluex-rs installation also supports Python 3.11.

```sh
pip install "gluex-rs[moments]"
```

`gluex.moments.event_sample()` turns a `laddu.Dataset` into a native
`momentous.EventSample` for a two-body photoproduction final state. Use the same
channel, daughter order, and frame for data, accepted MC, and generated MC.
Select the mass and momentum-transfer bin on each dataset first.

In this example, `data_bin` contains measured or fitted four-vectors,
`accepted_truth_bin` contains truth four-vectors in the accepted row order,
and `generated_bin` contains the corresponding thrown events. The accepted and
generated samples share exact event IDs from [linked MC](format-io.md#link-accepted-and-thrown-mc).

```python
import gluex
import momentous as mo

channel = gluex.channels.Reaction("1_14__16_16_14").to_laddu()


def angular_sample(dataset):
    return gluex.moments.event_sample(
        dataset,
        channel,
        daughters=("k_short_1", "k_short_2"),
        recoil="proton",
    )


data = angular_sample(data_bin)
accepted = angular_sample(accepted_truth_bin)
generated = angular_sample(generated_bin)

acceptance = mo.Acceptance(
    generated=generated,
    accepted=accepted,
    basis=mo.MomentBasis(4, polarized=True),
    statistics=mo.MCStatistics.linked(),
    response_model=mo.ResponseModel.truth(),
)
result = acceptance.extract(data)
print(result.data.moments)
```

Use momentous to choose the basis and specify how to use accepted MC coordinates.
For reconstructed angles with paired truth coordinates, construct both samples
from rows in the same order with the same IDs and use
`mo.ResponseModel.truth_to_reconstruction(truth=accepted_truth)`.
Statistical linkage and the choice of coordinates are independent.
[momentous extraction guide](https://github.com/denehoffman/momentous/blob/v0.2.0/docs/extraction.md)

## Angles and polarization

The first daughter defines the direction in the rest frame of both daughters.
Use the same order for every sample. The default is the helicity frame.
Pass `frame=gluex.pwa.Frame.GOTTFRIED_JACKSON` to use the beam direction for the
polar axis. A channel with an explicit produced parent and a two-daughter decay
works as well. [PWA conventions](pwa.md)

By default, provide event scalars `pol_magnitude` (from 0 to 1) and `pol_angle`
(the lab angle in radians). These can come from your beam calibration. The
adapter rotates the lab angle into the production plane convention. To supply
values another way, pass `polarization_magnitude=` and `polarization_angle=` as
floats or laddu expressions. Use `polarized=False` and an unpolarized
momentous basis when using an unpolarized sample. The adapter preserves all laddu
row weights, including negative subtraction weights in data or accepted MC.

## Event grouping

- Analysis and Thrown Tree datasets use the exact `source_entry` column.
- Linked accepted MC uses `generated_source_entry`, which points to the
  thrown sample's `source_entry`. Multiple accepted combinations for that
  event share the same ID.
- The adapter includes the exact `run_number` in the key when present. Source
  entries are local to a file and tree. If you combine independent trees from
  the same run, pass a grouping that also identifies their respective source
  trees or supplies globally unique event IDs.

Supply `events=` when provenance columns are unavailable or when you need a
custom grouping. It accepts one column name, a tuple of column names, or a
native `mo.EventGrouping`. For a dataset with one row per independent event,
use `events=mo.EventGrouping.independent_rows()`.
