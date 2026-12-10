"""Check the PAWIAN native text contract and executable launchers."""

import subprocess

import laddu as ld
import numpy as np
import pytest
from gluex import channels, pawian, pwa


def wave(orbital: int, projection: int, sign: ld.Parity = ld.Parity.POSITIVE) -> pwa.TwoPseudoscalarWave:
    return pwa.TwoPseudoscalarWave(l=ld.L(orbital), m=ld.M(projection), reflectivity=sign)


def test_config_and_launchers(tmp_path):
    reaction = channels.Reaction('1_14__16_16_14')
    daughters = ('k_short_1', 'k_short_2')
    config = pawian.PawianConfig(
        reaction,
        [
            pawian.Production('f0(1500)', daughters=daughters, waves=[wave(0, 0)]),
            pawian.Production(
                'f2(1270)', daughters=daughters,
                waves=[wave(2, 2), wave(2, -1, ld.Parity.NEGATIVE)],
            ),
        ],
        data=tmp_path / 'data.dat',
        accepted_mc=tmp_path / 'accepted.dat',
        beam_energy=8.5,
        layout=pawian.EventLayout(data_weights=True, polarization=True, order='e_px_py_pz', unit='MeV'),
        mass_range=(1.5, 1.6),
    )
    assert config.final_state == ('proton', *daughters)
    job = config.write(tmp_path / 'fit directory')
    text = job.config.read_text()
    assert f'paramFile = {job.parameters}\n' in text
    assert 'useDataEventWeight = true\nuseMCEventWeight = false\n' in text
    assert 'unitInFile = MEV\norderInFile = E Px Py Pz\n' in text
    assert 'projectile4Vec = 8.5 0 0 8.5\n' in text
    assert 'finalStateParticle = proton\nfinalStateParticle = Kshort1\nfinalStateParticle = Kshort2\n' in text
    assert 'decay = Cano f2(1270) To Kshort1 Kshort2\n' in text
    assert not (tmp_path / 'data.dat').exists()

    rows = {name: values for name, *values in map(str.split, job.parameters.read_text().splitlines())}
    assert len(rows) == 53
    assert rows['Reflectivity_f0(1500)_J0_M0_R+_K0Mag'] == ['1', '0']
    assert rows['Reflectivity_f2(1270)_J2_M2_R+_K0Phi'] == ['0', '0.2']
    assert rows['Reflectivity_f2(1270)_J2_M-1_R-_K0Phi'] == ['0', '0']
    assert rows['Reflectivity_f2(1270)_J2_M2_R+_K1Mag'] == ['0', '0']
    assert rows['channelType4protonKshort1Kshort2Scaling'] == ['1', '0.01', '0', '20']
    retained = {line.rsplit(' ', 1)[-1] for line in text.splitlines() if line.startswith('mnParFix = ')}
    assert set(rows) - retained == {
        'channelType4protonKshort1Kshort2Scaling',
        'Reflectivity_f2(1270)_J2_M2_R+_K0Mag',
        'Reflectivity_f2(1270)_J2_M2_R+_K0Phi',
        'Reflectivity_f2(1270)_J2_M-1_R-_K0Mag',
    }
    wrong_defaults = tmp_path / 'wrong-parameters.dat'
    wrong_defaults.write_text('another_parameter 0 1\n')
    with pytest.raises(ValueError, match='parameter 1'):
        job.check_parameter_names(wrong_defaults)

    executable = tmp_path / 'argv recorder'
    executable.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
    executable.chmod(0o755)
    modes = [
        (pawian.LocalMode.FIT, ['pwa']),
        (pawian.LocalMode.DEFAULT_PARAMETERS, ['dumpDefaultParams']),
        (pawian.Server(clients=2), ['server', '--serverPort', '22222', '--noOfClients', '2']),
        (pawian.Client('example.org'), ['client', '--serverAddress', 'example.org', '--serverPort', '22222']),
    ]
    for index, (mode, expected) in enumerate(modes):
        script = job.write_script(tmp_path / f'run-{index}.sh', mode, executable=executable, name='_test')
        result = subprocess.run([script], check=True, capture_output=True, text=True)  # noqa: S603 - generated test script
        assert result.stdout.splitlines() == ['-c', str(job.config), '--mode', *expected, '--name', '_test']

    data = ld.Dataset.from_arrays(
        p4s={
            'proton': np.array([[3.0, 1.0, 0.0, 2.0]]),
            'k_short_1': np.array([[2.0, 0.0, 0.5, 1.0]]),
            'k_short_2': np.array([[2.5, -1.0, -0.5, 1.5]]),
        },
        weights=np.array([1.5]),
        scalars={'polarization_fraction': np.array([0.4]), 'polarization_angle': np.array([0.2])},
    )
    assert config.write_data(data).events == 1
    assert config.write_accepted_mc(data).events == 1
    native_fields = [0.4, 0.2, 3000, 1000, 0, 2000, 2000, 0, 500, 1000, 2500, -1000, -500, 1500]
    np.testing.assert_allclose(np.fromstring((tmp_path / 'data.dat').read_text(), sep=' '), [1.5, *native_fields])
    np.testing.assert_allclose(np.fromstring((tmp_path / 'accepted.dat').read_text(), sep=' '), native_fields)


def test_distinguishable_daughters_in_another_reaction(tmp_path):
    reaction = channels.Reaction('1_14__8_9_14')
    production = pawian.Production('rho0', daughters=('pi_plus', 'pi_minus'), waves=[wave(1, -1)])
    config = pawian.PawianConfig(
        reaction, [production], data=tmp_path / 'data.dat', accepted_mc=tmp_path / 'mc.dat', beam_energy=8.5,
    )
    text = config.render(parameter_file=tmp_path / 'start.dat').config
    assert 'finalStateParticle = pion+\nfinalStateParticle = pion-\n' in text
    assert 'usePolarization = false\n' in text
    with pytest.raises(ValueError, match='common recoil and each daughter'):
        pawian.PawianConfig(
            reaction, [production], data='data.dat', accepted_mc='mc.dat', beam_energy=8.5,
            layout=pawian.EventLayout(final_state=('proton', 'pi_plus', 'pi_plus')),
        )
