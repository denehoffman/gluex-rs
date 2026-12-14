"""Compare the GlueX adapter to direct momentous inputs and extraction."""

from typing import Any

import gluex
import laddu as ld
import numpy as np
import pytest

mo: Any = pytest.importorskip('momentous')

DAUGHTERS = ('k_short_1', 'k_short_2')
PHOTON = [8.5, 0.0, 0.0, 8.5]
RECOIL = [6.535847455935293, -1.2170889817004857, -0.2467161506977195, 6.347816397810902]
KAON_1 = [1.9527968121130441, 1.2450592118335708, 0.4074625199263618, 1.360000197044653]
KAON_2 = [0.9496278132516665, -0.02797023013308475, -0.16074636922864227, 0.7921834051444483]
ENTRY = 2**63 + 1
IDS = [(31057, ENTRY), (31058, ENTRY), (31057, ENTRY + 1)]


def dataset(rows, weights, *, grouping, polarized=True):
    first, second = (np.array(p4) for p4 in (KAON_1, KAON_2))
    swapped = np.array(rows) == 1
    first, second = np.where(swapped[:, None], second, first), np.where(swapped[:, None], first, second)
    return ld.Dataset.from_arrays(
        p4s={
            'beam': np.repeat([PHOTON], len(rows), axis=0),
            'proton': np.repeat([RECOIL], len(rows), axis=0),
            'pi_minus_1': 0.5 * first,
            'pi_plus_1': 0.5 * first,
            'pi_minus_2': 0.5 * second,
            'pi_plus_2': 0.5 * second,
        },
        scalars={
            'pol_magnitude': np.full(len(rows), 0.55),
            'pol_angle': np.array([0.1, 0.6, 1.2])[rows],
        }
        if polarized
        else {},
        columns={name: np.array(values, dtype=np.uint64) for name, values in grouping.items()},
        weights=np.array(weights),
    )


def reference_sample(rows, weights, frame):
    beam, recoil, first, second = map(np.array, (PHOTON, RECOIL, KAON_1, KAON_2))
    pair = first + second
    velocity = pair[1:] / pair[0]
    gamma = 1.0 / np.sqrt(1.0 - velocity @ velocity)

    def rest_momentum(p4):
        return p4[1:] + gamma * velocity * (gamma / (gamma + 1) * (velocity @ p4[1:]) - p4[0])

    beam_rest = rest_momentum(beam)
    recoil_rest = rest_momentum(recoil)
    z = -recoil_rest if frame == gluex.pwa.Frame.HELICITY else beam_rest.copy()
    z /= np.linalg.norm(z)
    y = np.cross(beam_rest, -recoil_rest)
    y /= np.linalg.norm(y)
    x = np.cross(y, z)
    directions = np.stack([rest_momentum(second if i == 1 else first) for i in rows])
    directions /= np.linalg.norm(directions, axis=1, keepdims=True)

    # With the lab photon along +z the production CM boost leaves its azimuth fixed.
    plane_angle = np.arctan2(-recoil[2], -recoil[1])
    return mo.EventSample(
        costheta=directions @ z,
        phi=np.arctan2(directions @ y, directions @ x),
        polarization=mo.Polarization(magnitude=0.55, angle=np.array([0.1, 0.6, 1.2])[rows] - plane_angle),
        events=mo.EventGrouping.from_ids(IDS[i] for i in rows),
        weights=weights,
    )


def linked_samples(frame):
    channel = gluex.channels.Reaction('1_14__16_16_14').to_laddu()

    def adapt(rows, weights, *, linked=False):
        runs, entries = zip(*(IDS[i] for i in rows), strict=True)
        columns = {'run_number': runs, 'source_entry': entries}
        if linked:
            columns.update(source_entry=range(10, 10 + len(rows)), generated_source_entry=entries)
        ds = dataset(rows, weights, grouping=columns)
        return gluex.moments.event_sample(ds, channel, daughters=DAUGHTERS, recoil='proton', frame=frame)

    gen_rows, gen_weights = [0, 1, 2], [1.0, 1.0, 1.0]
    acc_rows, acc_weights = [0, 0, 1, 2], [0.7, -0.2, 0.8, 0.9]
    data_rows, data_weights = [0, 1, 1, 2], [0.9, 1.2, -0.3, 0.6]
    samples = (adapt(gen_rows, gen_weights), adapt(acc_rows, acc_weights, linked=True), adapt(data_rows, data_weights))
    references = (
        reference_sample(gen_rows, gen_weights, frame),
        reference_sample(acc_rows, acc_weights, frame),
        reference_sample(data_rows, data_weights, frame),
    )
    return samples, references


@pytest.mark.parametrize('frame', [gluex.pwa.Frame.HELICITY, gluex.pwa.Frame.GOTTFRIED_JACKSON])
def test_polarized_linked_samples_match_direct_momentous(frame):
    samples, references = linked_samples(frame)
    for sample, reference in zip(samples, references, strict=True):
        assert isinstance(sample, mo.EventSample)
        assert sample.events.ids == reference.events.ids
        assert sample.n_events == 3
        assert sample.polarization is not None
        np.testing.assert_array_equal(sample.weights, reference.weights)
        np.testing.assert_allclose(sample.costheta, reference.costheta, atol=1e-13)
        np.testing.assert_allclose(sample.phi, reference.phi, atol=1e-13)
        np.testing.assert_allclose(sample.polarization.angle, reference.polarization.angle, atol=1e-13)
        np.testing.assert_allclose(sample.polarization.magnitude, reference.polarization.magnitude)


def test_polarized_linked_extraction_matches_direct_momentous():
    basis = mo.MomentBasis(0, polarized=True)
    (generated, accepted, data), (ref_generated, ref_accepted, ref_data) = linked_samples(gluex.pwa.Frame.HELICITY)
    acceptance = mo.Acceptance(generated, accepted, basis=basis, statistics=mo.MCStatistics.linked())
    direct = mo.Acceptance(ref_generated, ref_accepted, basis=basis, statistics=mo.MCStatistics.linked())
    np.testing.assert_allclose(acceptance.response, direct.response, atol=1e-13)
    result = acceptance.extract(data).data
    expected = direct.extract(ref_data).data
    np.testing.assert_allclose(result.values, expected.values, atol=1e-12)
    np.testing.assert_allclose(result.covariance.matrix, expected.covariance.matrix, atol=1e-12)


def test_explicit_grouping_and_daughter_order():
    channel = gluex.channels.Reaction('1_14__16_16_14').to_laddu()
    ds = dataset([0, 0], [1.0, -0.1], grouping={'run_number': [31057, 31057], 'event_number': [1, 1]}, polarized=False)
    with pytest.raises(ValueError, match='supply events='):
        gluex.moments.event_sample(ds, channel, daughters=DAUGHTERS, recoil='proton', polarized=False)
    sample = gluex.moments.event_sample(
        ds, channel, daughters=DAUGHTERS, recoil='proton', polarized=False, events=('run_number', 'event_number')
    )
    swapped = gluex.moments.event_sample(
        ds,
        channel,
        daughters=DAUGHTERS[::-1],
        recoil='proton',
        polarized=False,
        events=mo.EventGrouping.independent_rows(),
    )
    assert sample.n_events == 1
    assert swapped.n_events == 2
    assert sample.polarization is None
    np.testing.assert_allclose(swapped.costheta, -sample.costheta)
    np.testing.assert_allclose(np.mod(swapped.phi - sample.phi, 2 * np.pi), np.pi)

    constants = gluex.moments.event_sample(
        ds,
        channel,
        daughters=DAUGHTERS,
        recoil='proton',
        events='event_number',
        polarization_magnitude=0.4,
        polarization_angle=0.6,
    )
    expected = reference_sample([1, 1], [1.0, -0.1], gluex.pwa.Frame.HELICITY)
    assert constants.polarization is not None
    assert isinstance(constants.polarization.magnitude, np.ndarray)
    assert isinstance(constants.polarization.angle, np.ndarray)
    np.testing.assert_allclose(constants.polarization.magnitude, 0.4)
    np.testing.assert_allclose(constants.polarization.angle, expected.polarization.angle)
