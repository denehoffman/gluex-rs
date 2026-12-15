"""Compare translated AmpTools models to independent event-level formulas."""

from pathlib import Path

import laddu as ld
import numpy as np
import pytest
from gluex.amptools import AmpToolsConfig

BEAM = np.array([8.5, 0.0, 0.0, 8.5])
RECOIL = np.array([6.535847455935293, -1.2170889817004857, -0.2467161506977195, 6.347816397810902])
FIRST = np.array([1.9527968121130441, 1.2450592118335708, 0.4074625199263618, 1.360000197044653])
SECOND = np.array([0.9496278132516665, -0.02797023013308475, -0.16074636922864227, 0.7921834051444483])


def config_file(tmp_path: Path, text: str) -> Path:
    path = tmp_path / 'model.cfg'
    path.write_text(text, encoding='utf-8')
    return path


def dataset(rows, weights) -> ld.Dataset:
    first, second = zip(*rows, strict=True)
    return ld.Dataset.from_arrays(
        p4s={
            'beam': np.repeat([BEAM], len(rows), axis=0),
            'final_1': np.repeat([RECOIL], len(rows), axis=0),
            'final_2': np.array(first),
            'final_3': np.array(second),
        },
        scalars={
            'polarization_angle': np.full(len(rows), np.pi / 6),
            'polarization_fraction': np.full(len(rows), 0.4),
        },
        weights=np.array(weights),
    )


def unit(vector):
    return vector / np.linalg.norm(vector)


def test_reaction_lookup_requires_a_unique_selection(tmp_path: Path) -> None:
    config = AmpToolsConfig(config_file(tmp_path, 'fit example\n'))
    assert config.reactions == []
    with pytest.raises(ValueError, match='config contains no reactions'):
        config.reaction()

    config = AmpToolsConfig(config_file(tmp_path, 'reaction first beam proton\n'))
    with pytest.raises(ValueError, match=r'unknown reaction "other".*first'):
        config.reaction('other')

    config = AmpToolsConfig(config_file(tmp_path, 'loop R second first\nreaction R beam proton\n'))
    assert [reaction.name for reaction in config.reactions] == ['second', 'first']
    assert config.reaction(name='first').name == 'first'
    with pytest.raises(ValueError, match=r'multiple reactions.*second, first'):
        config.reaction()
    with pytest.raises(ValueError, match=r'unknown reaction.*second, first') as error:
        config.reaction('First')
    with pytest.raises(ValueError) as model_error:
        config.to_laddu(reaction='First')
    assert str(model_error.value) == str(error.value)


def test_config_reaction_event_format_round_trips_in_model_order(tmp_path: Path) -> None:
    config = AmpToolsConfig(config_file(tmp_path, 'reaction pippim beam proton pi+ pi-\n'))
    reaction = config.reaction()
    assert reaction.name == 'pippim'
    assert config.reaction('pippim').particles == reaction.particles
    event_format = reaction.event_format(tree='events', pol_in_beam=True)
    events = dataset([(FIRST, SECOND)], [1.2])
    path = tmp_path / 'events.root'
    assert event_format.write(events, path).events == 1
    restored = event_format.read(path)
    assert restored.p4_names() == ['beam', 'target', 'final_1', 'final_2', 'final_3']
    with restored.batches() as batches:
        batch = next(iter(batches))
        np.testing.assert_allclose(batch.p4s['final_2'], [FIRST], rtol=1e-6)
        np.testing.assert_allclose(batch.p4s['final_3'], [SECOND], rtol=1e-6)
        np.testing.assert_allclose(batch.scalars['polarization_fraction'], [0.4], rtol=1e-6)


def boost_to_rest(vector, parent):
    velocity = parent[1:] / parent[0]
    gamma = 1 / np.sqrt(1 - velocity @ velocity)
    return vector[1:] + gamma * velocity * (gamma / (gamma + 1) * (velocity @ vector[1:]) - vector[0])


def harmonics(first, second):
    parent = first + second
    z = -unit(boost_to_rest(RECOIL, parent))
    y = unit(np.cross(BEAM[1:], -RECOIL[1:]))
    x = np.cross(y, z)
    daughter = boost_to_rest(first, parent)
    local = unit(np.array([daughter @ x, daughter @ y, daughter @ z]))
    y11 = -np.sqrt(3 / (8 * np.pi)) * (local[0] + 1j * local[1])
    direction = np.array([np.cos(np.pi / 6), np.sin(np.pi / 6), 0.0])
    big_phi = np.arctan2(direction @ y, unit(BEAM[1:]) @ np.cross(direction, y))
    z11 = np.sqrt(1.4) * (y11 * np.exp(-1j * big_phi)).real
    return y11, z11


def test_expanded_reactions_tie_coefficients_and_keep_scales(tmp_path: Path) -> None:
    included = tmp_path / 'amplitudes.cfg'
    included.write_text(
        'amplitude REA::coh::signal Zlm 1 1 1 1 POL\n'
        'amplitude REA::coh::signal PhaseOffset [phase]\n'
        'amplitude REA::coh::offset ComplexCoeff [offset] 0 ReIm\n'
        'amplitude REA::inc::constant Uniform\n',
        encoding='utf-8',
    )
    path = config_file(
        tmp_path,
        """fit compare
define DEG 30
define POL DEG 0.4
loop REA period_a period_b
loop FILE first.root second.root
reaction REA beam proton pi+ pi-
sum REA coh inc
data REA ROOTDataReader FILE
accmc REA ROOTDataReader accepted.root
genmc REA ROOTDataReader thrown.root
bkgnd period_b ROOTDataReader background.root
normintfile REA norms.ni input
parameter phase 0.3 fixed
parameter offset 1 fixed
parameter exposure 2 bounded 0.5 4
include amplitudes.cfg
constrain period_a::coh::signal period_b::coh::signal
initialize period_a::coh::signal cartesian 0.7 0.1
initialize period_b::coh::signal polar 0.9 0.2
initialize REA::coh::offset cartesian 1 0 fixed
initialize REA::inc::constant cartesian 0.4 0 real fixed
scale period_a::coh::signal [exposure]
scale period_b::coh::signal 0.5
""",
    )
    config = AmpToolsConfig(str(path))
    assert config.fit == 'compare'
    first, second = config.reactions
    assert first.particles == ['beam', 'proton', 'pi+', 'pi-']
    assert first.datasets[0].arguments == ['period_a', 'ROOTDataReader', 'first.root']
    assert second.datasets[0].arguments == ['period_b', 'ROOTDataReader', 'second.root']
    assert second.datasets[-1].keyword == 'bkgnd'
    assert second.normintfile is not None
    assert second.normintfile.arguments == ['period_b', 'norms.ni', 'input']
    signal = first.sums[0].amplitudes[0]
    assert [factor.class_name for factor in signal.factors] == ['Zlm', 'PhaseOffset']
    assert signal.factors[0].location.path == included
    assert signal.factors[0].location.line == 1

    models = config.to_laddu()
    assert isinstance(models, dict)
    assert list(models) == ['period_a', 'period_b']
    single = config.to_laddu(reaction='period_b')
    assert isinstance(single, ld.Model)
    assert set(single.parameter_names) == {'period_a::coh::signal::re', 'period_a::coh::signal::im'}
    coefficient = 0.9 * np.exp(0.2j)
    observed_rows = [(FIRST, SECOND), (SECOND, FIRST), (1.1 * FIRST, SECOND)]
    accepted_rows = [(FIRST, SECOND), (SECOND, FIRST)]
    generated_rows = [*accepted_rows, (1.15 * FIRST, 1.1 * SECOND)]
    data = dataset(observed_rows, [1.2, -0.1, 1.0])
    accepted = dataset(accepted_rows, [0.7, 1.3])
    generated = dataset(generated_rows, [1.0, 1.0, 1.0])

    def reference(rows, scale):
        angular = np.array([harmonics(*row)[1] for row in rows])
        return np.abs(1 + scale * coefficient * np.exp(0.3j) * angular) ** 2 + 0.4**2

    likelihood = ld.Likelihood(
        [ld.NLL(model, data=data, accepted_mc=accepted, name=name) for name, model in models.items()]
    )
    generated_exposure = np.sum(generated.weights())
    normalized_accepted = dataset(accepted_rows, np.asarray(accepted.weights()) / generated_exposure)
    extended = ld.Likelihood(
        [ld.ExtendedNLL(model, data=data, accepted_mc=normalized_accepted, name=name) for name, model in models.items()]
    )
    parameters = {
        'period_a::coh::signal::re': float(coefficient.real),
        'period_a::coh::signal::im': float(coefficient.imag),
        'exposure': 2.3,
    }
    expected_nll = 0.0
    amptools_nll = 0.0
    weights = np.asarray(data.weights())
    for (name, model), scale in zip(models.items(), (2.3, 0.5), strict=True):
        selected = {parameter: parameters[parameter] for parameter in model.parameter_names}
        expected_data = reference(observed_rows, scale)
        np.testing.assert_allclose(model.evaluate(data, parameters=selected, real=True), expected_data, rtol=1e-12)
        integrals = likelihood.intensity_integrals(name, generated_mc=generated)
        expected_acc = accepted.weights() @ reference(accepted_rows, scale)
        assert integrals.accepted_integral(selected) == pytest.approx(expected_acc)
        assert integrals.generated_integral(selected) == pytest.approx(
            generated.weights() @ reference(generated_rows, scale)
        )
        expected_nll += 2 * (-weights @ np.log(expected_data) + weights.sum() * np.log(expected_acc))
        amptools_nll += 2 * (expected_acc / generated_exposure - weights @ np.log(expected_data / len(data)))
    assert likelihood.value(parameters) == pytest.approx(expected_nll)
    # AmpTools divides each data intensity by its sample size. This shifts the
    # objective by a parameter-independent constant relative to laddu.
    assert extended.value(parameters) + 2 * len(models) * weights.sum() * np.log(len(data)) == pytest.approx(
        amptools_nll
    )


@pytest.mark.parametrize('particles', ['pi pi', 'pi+ pi-'])
def test_factors_are_multiplied_before_permuting(tmp_path: Path, particles: str) -> None:
    config = AmpToolsConfig(
        config_file(
            tmp_path,
            f"""reaction r beam recoil {particles}
sum r s
amplitude r::s::a Zlm 1 1 1 1
amplitude r::s::a Ylm 1 1 1
permute r::s::a 0 1 3 2
permute r::s::a 0 1 3 2
initialize r::s::a cartesian 1 0 fixed
""",
        )
    )
    model = config.to_laddu(reaction='r')
    assert isinstance(model, ld.Model)
    product = [complex_y * z for complex_y, z in [harmonics(FIRST, SECOND), harmonics(SECOND, FIRST)]]
    expected = abs(sum(product) / np.sqrt(2)) ** 2
    rows = dataset([(FIRST, SECOND)], [1.0])
    np.testing.assert_allclose(model.evaluate(rows, real=True), [expected], rtol=1e-12)


def test_relativistic_breit_wigner_preserves_parameter_dependence(tmp_path: Path) -> None:
    config = AmpToolsConfig(
        config_file(
            tmp_path,
            """reaction r beam recoil kaon+ kaon-
sum r s
parameter pole 1.4
amplitude r::s::a BreitWigner [pole] 0.15 1 2 3
initialize r::s::a cartesian 1 0 fixed
""",
        )
    )
    model = config.to_laddu(reaction='r')
    assert isinstance(model, ld.Model)
    data = dataset([(FIRST, SECOND)], [1.0])

    def mass(p4):
        return np.sqrt(p4[0] ** 2 - p4[1:] @ p4[1:])

    def q(parent):
        m1, m2 = mass(FIRST), mass(SECOND)
        return np.sqrt(abs((parent**2 - (m1 + m2) ** 2) * (parent**2 - (m1 - m2) ** 2))) / (2 * parent)

    def barrier(momentum):
        z = (momentum / 0.1973) ** 2
        return np.sqrt(2 * z / (1 + z))

    measured = mass(FIRST + SECOND)
    for pole in (1.4, 1.7):
        running_width = 0.15 * pole / measured * q(measured) / q(pole) * (barrier(q(measured)) / barrier(q(pole))) ** 2
        amplitude = (
            barrier(q(measured)) * np.sqrt(pole * 0.15 / 3.1416) / (pole**2 - measured**2 - 1j * pole * running_width)
        )
        np.testing.assert_allclose(model.evaluate(data, parameters={'pole': pole}, real=True), [abs(amplitude) ** 2])


def test_three_pi_angles_follow_the_boost_and_isospin_for_each_ordering(tmp_path: Path) -> None:
    config = AmpToolsConfig(
        config_file(
            tmp_path,
            """reaction r beam recoil pi+ pi- pi+
sum r s
amplitude r::s::a ThreePiAngles 0 0.4 1 1 1 0 1 1 1 -1 1
initialize r::s::a cartesian 1 0 fixed
""",
        )
    )
    model = config.to_laddu(reaction='r')
    assert isinstance(model, ld.Model)
    third = np.array([0.75, -0.16, 0.24, 0.40])
    data = ld.Dataset.from_arrays(
        p4s={
            'beam': np.array([BEAM]),
            'final_1': np.array([RECOIL]),
            'final_2': np.array([FIRST]),
            'final_3': np.array([SECOND]),
            'final_4': np.array([third]),
        },
        scalars={},
    )
    parent = FIRST + SECOND + third
    z = -unit(boost_to_rest(RECOIL, parent))
    y = unit(np.cross(boost_to_rest(BEAM, parent), z))
    x = np.cross(y, z)
    alpha = np.arctan2(RECOIL[2], RECOIL[1])

    def amplitude(pion):
        isobar = pion + SECOND
        decay = boost_to_rest(pion, isobar)
        y11 = -np.sqrt(3 / (8 * np.pi)) * (decay @ x + 1j * (decay @ y))
        y1_minus1 = -y11.conjugate()
        # L=0 leaves just the two photon helicities. The two isospin
        # Clebsch-Gordan coefficients have product -1/2.
        return -0.5 * 1.4 / 4 * (y11 + np.exp(2j * alpha) * y1_minus1) / np.sqrt(4 * np.pi)

    expected = abs((amplitude(FIRST) + amplitude(third)) / np.sqrt(2)) ** 2
    np.testing.assert_allclose(model.evaluate(data, real=True), [expected], rtol=1e-12)


def test_vector_pseudoscalar_imaginary_part_keeps_its_phase(tmp_path: Path) -> None:
    config = AmpToolsConfig(
        config_file(
            tmp_path,
            """reaction r beam recoil bachelor kaon+ kaon-
sum r s
amplitude r::s::a Vec_ps_refl 0 0 1 -1 -1 polAngle=30 polFraction=0.4 nobarrier
initialize r::s::a cartesian 1 0 fixed
amplitude r::s::flat Uniform
initialize r::s::flat cartesian 1 0 fixed
""",
        )
    )
    model = config.to_laddu(reaction='r')
    assert isinstance(model, ld.Model)
    bachelor = np.array([0.75, -0.16, 0.24, 0.40])
    data = ld.Dataset.from_arrays(
        p4s={
            'beam': np.array([BEAM]),
            'final_1': np.array([RECOIL]),
            'final_2': np.array([bachelor]),
            'final_3': np.array([FIRST]),
            'final_4': np.array([SECOND]),
        },
        scalars={},
    )

    def boost(particle, parent):
        velocity = parent[1:] / parent[0]
        energy = (particle[0] - velocity @ particle[1:]) / np.sqrt(1 - velocity @ velocity)
        return np.array([energy, *boost_to_rest(particle, parent)])

    cm = BEAM + np.array([0.938, 0.0, 0.0, 0.0])
    resonance_cm = boost(bachelor + FIRST + SECOND, cm)
    vector_rest = boost(boost(FIRST + SECOND, cm), resonance_cm)
    daughter_rest = boost(boost(boost(FIRST, cm), resonance_cm), vector_rest)
    vector_cosine = unit(vector_rest[1:]) @ unit(daughter_rest[1:])
    normal = unit(np.cross(boost(BEAM, cm)[1:], resonance_cm[1:]))
    epsilon = np.array([np.cos(np.pi / 6), np.sin(np.pi / 6), 0.0])
    big_phi = np.arctan2(normal @ epsilon, unit(BEAM[1:]) @ np.cross(epsilon, normal))
    # J=0 only admits helicity zero. The spin coupling is -1/sqrt(3).
    rotated = -vector_cosine / np.sqrt(3) * np.exp(-1j * big_phi)
    expected = abs(1 + 1j * np.sqrt(0.6) * rotated.imag) ** 2
    np.testing.assert_allclose(model.evaluate(data, real=True), [expected], rtol=1e-12)


def test_source_located_errors(tmp_path: Path) -> None:
    path = config_file(tmp_path, 'loop A a b\nloop B x y z\ndata A B\n')
    with pytest.raises(ValueError, match=r'model\.cfg:3:.*equal lengths'):
        AmpToolsConfig(path)
    path = config_file(tmp_path, 'reaction r beam recoil\nsum r s\ninclude unsupported.cfg\n')
    (tmp_path / 'unsupported.cfg').write_text('amplitude r::s::a CustomAmplitude\n', encoding='utf-8')
    config = AmpToolsConfig(path)
    assert config.reaction().sums[0].amplitudes[0].factors[0].class_name == 'CustomAmplitude'
    with pytest.raises(ValueError, match=r'unsupported\.cfg:1: CustomAmplitude: unsupported amplitude class'):
        config.to_laddu()
