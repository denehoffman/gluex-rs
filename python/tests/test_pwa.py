"""GlueX PWA conventions and laddu model integration."""

from __future__ import annotations

import math

import gluex
import laddu as ld
import numpy as np
import pytest

DAUGHTERS = ('k_short_1', 'k_short_2')
PHOTON = [8.5, 0.0, 0.0, 8.5]
RECOIL = [6.535847455935293, -1.2170889817004857, -0.2467161506977195, 6.347816397810902]
KAON_1 = [1.9527968121130441, 1.2450592118335708, 0.4074625199263618, 1.360000197044653]
KAON_2 = [0.9496278132516665, -0.02797023013308475, -0.16074636922864227, 0.7921834051444483]
POLARIZATION = 0.35
POLARIZATION_ANGLE = 0.6


def wave(orbital: int, m: int, reflectivity: ld.Parity = ld.Parity.POSITIVE) -> gluex.pwa.TwoPseudoscalarWave:
    return gluex.pwa.TwoPseudoscalarWave(l=ld.L(orbital), m=ld.M(m), reflectivity=reflectivity)


def sample() -> ld.Dataset:
    kaon_1 = np.array([KAON_1])
    kaon_2 = np.array([KAON_2])
    return ld.Dataset.from_arrays(
        p4s={
            'beam': np.array([PHOTON]),
            'proton': np.array([RECOIL]),
            'k_short_1': kaon_1,
            'k_short_2': kaon_2,
            # The reaction-derived channel reconstructs each kaon from its two columns.
            'pi_minus_1': 0.5 * kaon_1,
            'pi_plus_1': 0.5 * kaon_1,
            'pi_minus_2': 0.5 * kaon_2,
            'pi_plus_2': 0.5 * kaon_2,
        },
        scalars={'pol_magnitude': np.array([POLARIZATION]), 'pol_angle': np.array([POLARIZATION_ANGLE])},
    )


def rest_momentum(p4, total):
    """Independent Lorentz boost for the NumPy reference."""
    beta = -total[1:] / total[0]
    beta2 = beta @ beta
    if beta2 == 0:
        return p4[1:]
    gamma = 1 / math.sqrt(1 - beta2)
    return p4[1:] + ((gamma - 1) / beta2 * (beta @ p4[1:]) + gamma * p4[0]) * beta


@pytest.mark.parametrize('frame', [gluex.pwa.Frame.HELICITY, gluex.pwa.Frame.GOTTFRIED_JACKSON])
def test_polarized_intensity_and_exchange_match_reference(frame: gluex.pwa.Frame) -> None:
    channel = gluex.channels.Reaction('1_14__16_16_14').to_laddu()
    s, d = wave(0, 0), wave(2, 2)
    model = gluex.pwa.two_pseudoscalar_photoproduction(
        channel, daughters=DAUGHTERS, recoil='proton', waves=[d, s], frame=frame
    )
    assert isinstance(model, ld.Model)
    assert (s.l, s.m, s.reflectivity, s.label) == (ld.L(0), ld.M(0), ld.Parity.POSITIVE, 'S+0+')
    assert set(model.parameter_names) == {'D+2+_phase', 'D+2+_magnitude'}
    params = {'D+2+_phase': -0.4, 'D+2+_magnitude': 0.65}

    beam, recoil, a, b = map(np.array, [PHOTON, RECOIL, KAON_1, KAON_2])
    total = beam + np.array([gluex.Particle.Proton.particle_mass(), 0.0, 0.0, 0.0])
    beam_cm = rest_momentum(beam, total)
    recoil_cm = rest_momentum(recoil, total)
    y_cm = np.cross(beam_cm, -recoil_cm)
    epsilon = np.array([math.cos(POLARIZATION_ANGLE), math.sin(POLARIZATION_ANGLE), 0.0])
    big_phi = math.atan2(y_cm @ epsilon, beam_cm @ np.cross(epsilon, y_cm) / np.linalg.norm(beam_cm))

    beam_decay = rest_momentum(beam, a + b)
    recoil_decay = rest_momentum(recoil, a + b)
    a_decay = rest_momentum(a, a + b)
    z = -recoil_decay if frame == gluex.pwa.Frame.HELICITY else beam_decay
    z /= np.linalg.norm(z)
    y = np.cross(beam_decay, -recoil_decay)
    y /= np.linalg.norm(y)
    x = np.cross(y, z)
    x_component = a_decay @ x / np.linalg.norm(a_decay)
    y_component = a_decay @ y / np.linalg.norm(a_decay)
    rotation = np.exp(-1j * big_phi)
    z00 = rotation / math.sqrt(4 * math.pi)
    z22 = math.sqrt(15 / (32 * math.pi)) * complex(x_component, y_component) ** 2 * rotation
    coupling = 0.65 * np.exp(-0.4j)
    expected = (1 + POLARIZATION) * abs(z00.real + coupling * z22.real) ** 2 + (1 - POLARIZATION) * abs(
        z00.imag + coupling * z22.imag
    ) ** 2
    np.testing.assert_allclose(model.evaluate(sample(), parameters=params, real=True), [expected], rtol=1e-11)
    swapped = gluex.pwa.two_pseudoscalar_photoproduction(
        channel, daughters=DAUGHTERS[::-1], recoil='proton', waves=[s, d], frame=frame
    )
    np.testing.assert_allclose(swapped.evaluate(sample(), parameters=params, real=True), [expected], rtol=1e-11)
    projected_s = (1 + POLARIZATION) * z00.real**2 + (1 - POLARIZATION) * z00.imag**2
    np.testing.assert_allclose(model.projection([s.label]).evaluate(sample(), real=True), [projected_s], rtol=1e-11)


def test_independent_reflectivities_and_overall_normalization() -> None:
    channel = gluex.channels.Reaction('1_14__16_16_14').to_laddu()
    plus, minus = wave(0, 0), wave(0, 0, ld.Parity.NEGATIVE)
    model = gluex.pwa.two_pseudoscalar_photoproduction(
        channel,
        daughters=DAUGHTERS,
        recoil='proton',
        waves=[plus, minus],
        reference=minus,
        intensity_scale=ld.parameter('intensity_scale', initial=3.0, bounds=(1e-6, None)),
        polarization_magnitude=0.0,
        polarization_angle=0.0,
    )
    assert set(model.parameter_names) == {'S+0+_magnitude', 'intensity_scale'}
    np.testing.assert_allclose(
        model.evaluate(sample(), parameters={'S+0+_magnitude': 0.5, 'intensity_scale': 3.0}, real=True),
        [3.0 * (1.0 + 0.5**2) / (4 * math.pi)],
    )


def test_mass_dependent_dynamics_preserve_coherent_wave_interference() -> None:
    channel = gluex.channels.Reaction('1_14__16_16_14').to_laddu()
    s, d = wave(0, 0), wave(2, 2)
    parent_p4 = np.array(KAON_1) + KAON_2
    mass = np.sqrt(parent_p4[0] ** 2 - parent_p4[1:] @ parent_p4[1:])
    mass_expr = (ld.Vec4.event(DAUGHTERS[0]) + ld.Vec4.event(DAUGHTERS[1])).mass()
    dynamics = gluex.pwa.two_pseudoscalar_photoproduction(
        channel, daughters=DAUGHTERS, recoil='proton', waves=[s, d], reference=s,
        dynamics={d: ld.complex(0, mass_expr)},
    )
    flat = gluex.pwa.two_pseudoscalar_photoproduction(
        channel, daughters=DAUGHTERS, recoil='proton', waves=[s, d], reference=s,
    )
    np.testing.assert_allclose(
        dynamics.evaluate(sample(), parameters={'D+2+_magnitude': 0.3, 'D+2+_phase': -0.5}, real=True),
        flat.evaluate(sample(), parameters={'D+2+_magnitude': 0.3 * mass, 'D+2+_phase': np.pi / 2 - 0.5}, real=True),
        rtol=1e-11,
    )
    with pytest.raises(ValueError, match='requires that wave in the model'):
        gluex.pwa.two_pseudoscalar_photoproduction(
            channel, daughters=DAUGHTERS, recoil='proton', waves=[s, d],
            dynamics={wave(2, 0): mass_expr},
        )


def test_nested_dynamics_tags_are_native_laddu_selections() -> None:
    d0, d2 = wave(2, 0), wave(2, 2)
    assert d2.tag == ld.Tag(d2.label)
    f = ld.Tag('f2(1270)')
    g = ld.Tag('f2(1525)')
    # At the sample mass of 1.5 GeV, the shared line shapes sum to one.
    mass = (ld.Vec4.event(DAUGHTERS[0]) + ld.Vec4.event(DAUGHTERS[1])).mass()
    shared = ld.complex(0, mass / 3).tagged(f) + ld.Expr(1 - 0.5j).tagged(g)
    model = gluex.pwa.two_pseudoscalar_photoproduction(
        gluex.channels.Reaction('1_14__16_16_14').to_laddu(),
        daughters=DAUGHTERS,
        recoil='proton',
        waves=[d0, d2],
        reference=d0,
        dynamics={d0: shared, d2: shared},
    )
    data = sample()
    params = {'D+2+_magnitude': 0.6, 'D+2+_phase': 0.3}
    total = model.evaluate(data, parameters=params, real=True)
    whole = model.projection([d2.label]).evaluate(data, parameters=params, real=True)
    for selection, expected in (
        (d2.tag, whole),
        (f, 0.25 * total),
        (d2.tag & f, 0.25 * whole),
        (d2.tag & ~f, 1.25 * whole),
    ):
        np.testing.assert_allclose(
            model.projection(selection).evaluate(data, parameters=params, real=True), expected, rtol=1e-11
        )
    # The union keeps 0.5i times D0 and all of D2, including their interference.
    rotated = {'D+2+_magnitude': 1.2, 'D+2+_phase': 0.3 - math.pi / 2}
    expected = 0.25 * model.evaluate(data, parameters=rotated, real=True)
    for union in (d2.tag | f, [d2.label, f.name]):
        np.testing.assert_allclose(
            model.projection(union).evaluate(data, parameters=params, real=True), expected, rtol=1e-11
        )


def test_untagged_background_belongs_to_the_wave_and_interferes_with_the_signal() -> None:
    channel = gluex.channels.Reaction('1_14__16_16_14').to_laddu()
    d2 = wave(2, 2)
    signal = ld.Tag('signal')
    data = sample()
    unit = gluex.pwa.two_pseudoscalar_photoproduction(
        channel, daughters=DAUGHTERS, recoil='proton', waves=[d2]
    ).evaluate(data, real=True)
    assert unit[0] > 0
    model = gluex.pwa.two_pseudoscalar_photoproduction(
        channel,
        daughters=DAUGHTERS,
        recoil='proton',
        waves=[d2],
        dynamics={d2: ld.Expr(1.0).tagged(signal) + 2.0},
    )
    np.testing.assert_allclose(model.evaluate(data, real=True), 9 * unit, rtol=1e-11)
    for selection, factor in (
        (d2.tag, 9),
        (signal, 1),
        (d2.tag & signal, 1),
        (d2.tag & ~signal, 4),
    ):
        np.testing.assert_allclose(model.projection(selection).evaluate(data, real=True), factor * unit, rtol=1e-11)


def test_wave_and_channel_validation() -> None:
    with pytest.raises(ValueError, match='integer m'):
        gluex.pwa.TwoPseudoscalarWave(l=ld.L(1), m=ld.M(0.5), reflectivity=ld.Parity.POSITIVE)
    with pytest.raises(ValueError, match='integer m'):
        wave(1, -2)
    channel = gluex.channels.Reaction('1_14__16_16_14').to_laddu()
    with pytest.raises(ValueError, match='identical pseudoscalars require even l'):
        gluex.pwa.two_pseudoscalar_photoproduction(channel, daughters=DAUGHTERS, recoil='proton', waves=[wave(1, 0)])
    with pytest.raises(ValueError, match='intensity_scale'):
        gluex.pwa.two_pseudoscalar_photoproduction(
            channel, daughters=DAUGHTERS, recoil='proton', waves=[wave(0, 0)], intensity_scale=-1
        )

    distinguishable = gluex.channels.Reaction('1_14__7_17_14').to_laddu()
    model = gluex.pwa.two_pseudoscalar_photoproduction(
        distinguishable, daughters=('pi0', 'eta'), recoil='proton', waves=[wave(1, 0)]
    )
    assert isinstance(model, ld.Model)


def test_explicit_decay_vertex_matches_direct_production() -> None:
    direct = gluex.channels.Reaction('1_14__16_16_14').to_laddu()
    target = ld.Vec4(gluex.Particle.Proton.particle_mass(), 0, 0, 0)
    explicit = ld.Channel(
        'gamma p',
        edges=[
            ld.Edge('beam', p4='beam'),
            ld.Edge('target', p4=target),
            ld.Edge('proton', p4='proton'),
            ld.Edge('pair'),
            *(ld.Edge(name, p4=name, particle=ld.particles.K_SHORT) for name in DAUGHTERS),
        ],
        vertices=[
            ld.Vertex('photoproduction', incoming=['beam', 'target'], outgoing=['pair', 'proton']),
            ld.Vertex('pair_decay', incoming=['pair'], outgoing=DAUGHTERS),
        ],
    )
    waves = [wave(0, 0), wave(2, 2)]
    params = {'D+2+_phase': 0.2, 'D+2+_magnitude': 0.7}
    expected = gluex.pwa.two_pseudoscalar_photoproduction(direct, daughters=DAUGHTERS, recoil='proton', waves=waves)
    actual = gluex.pwa.two_pseudoscalar_photoproduction(explicit, daughters=DAUGHTERS, recoil='proton', waves=waves)
    np.testing.assert_allclose(
        actual.evaluate(sample(), parameters=params, real=True),
        expected.evaluate(sample(), parameters=params, real=True),
    )
