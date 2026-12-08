"""Tests for streaming laddu datasets to GlueX HDDM."""

import json
import subprocess
import sys
from pathlib import Path
from typing import cast

import laddu
import numpy as np
import pytest
from gluex import Histogram, generation


def test_run_plan_allocates_flux_with_stable_ties_and_seeds() -> None:
    flux = {
        50697: Histogram([0.0, 2.0], [8.2, 8.5, 8.8]),
        50685: Histogram([2.0, 0.0], [8.2, 8.4, 8.8]),
        50688: Histogram([2.0, 2.0], [8.2, 8.5, 8.8]),
        50699: Histogram([0.0], [8.2, 8.8]),
    }
    plan = generation.RunPlan(flux, events=10, seed=42)
    assert plan.events == 10
    assert plan.seed == 42
    assert plan.energy_range == (8.2, 8.8)
    assert plan.provenance is None
    assert [(run.run_number, run.events, run.integrated_flux) for run in plan.runs] == [
        (50685, 3, 2.0), (50688, 5, 4.0), (50697, 2, 2.0), (50699, 0, 0.0),
    ]
    seeds = {run.run_number: run.seed for run in plan.runs}
    assert len(set(seeds.values())) == len(flux)
    reordered = generation.RunPlan(dict(reversed(flux.items())), events=10, seed=42)
    assert [(run.events, run.seed) for run in plan.runs] == [(run.events, run.seed) for run in reordered.runs]
    subset = generation.RunPlan({50697: flux[50697]}, events=1, seed=42)
    assert subset.runs[0].seed == seeds[50697]


def test_run_plan_explicit_counts_keep_each_runs_spectrum() -> None:
    first = Histogram([1.0, 3.0], [8.2, 8.5, 8.8], errors=[0.2, 0.3])
    second = Histogram([9.0, 0.0], [8.2, 8.5, 8.8])
    plan = generation.RunPlan({50685: first, 50697: second}, events={50685: 8, 50697: 2})
    assert plan.events == 10
    assert [run.events for run in plan.runs] == [8, 2]
    assert [run.flux_source_run for run in plan.runs] == [50685, 50697]
    assert [run.beam_spectrum.counts for run in plan.runs] == [first.counts, second.counts]
    assert plan.runs[0].beam_spectrum.errors == first.errors


@pytest.mark.parametrize(('second_counts', 'second_edges', 'events', 'message'), [
    ([1.0], [8.1, 8.8], 10, 'common energy window'),
    ([-1.0], [8.2, 8.8], 10, 'nonnegative'),
    ([0.0], [8.2, 8.8], {50685: 1, 50697: 1}, 'positive event count but zero tagged flux'),
    ([1.0], [8.2, 8.8], {50685: 1}, 'missing explicit event count for run 50697'),
    ([1.0], [8.2, 8.8], {50685: 1, 50700: 1}, 'no flux spectrum for explicitly allocated run 50700'),
])
def test_run_plan_rejects_invalid_inputs(
    second_counts: list[float], second_edges: list[float], events: int | dict[int, int], message: str,
) -> None:
    flux = {50685: Histogram([1.0], [8.2, 8.8]), 50697: Histogram(second_counts, second_edges)}
    with pytest.raises(ValueError, match=message):
        generation.RunPlan(flux, events=events)


def test_run_plan_requires_events_and_usable_flux() -> None:
    with pytest.raises(ValueError, match='no run spectra'):
        generation.RunPlan({}, events=10)
    with pytest.raises(ValueError, match='at least one event'):
        generation.RunPlan({50685: Histogram([1.0], [8.2, 8.8])}, events=0)
    with pytest.raises(ValueError, match='positive total tagged flux'):
        generation.RunPlan({50685: Histogram([0.0], [8.2, 8.8])}, events=10)


def _channel() -> laddu.Channel:
    photon = laddu.Particle('gamma', mass=0.0, ids={'pdg': 22})
    proton = laddu.Particle('proton', mass=0.938_272_046, ids={'pdg': 2212})
    kshort = laddu.Particle('KShort', mass=0.497_614, ids={'pdg': 310})
    edges = [
        laddu.Edge('beam', p4='beam', particle=photon, output=True),
        laddu.Edge('target', p4='target', particle=proton, output=True),
        laddu.Edge('kshort', p4='kshort', particle=kshort, output=True),
        laddu.Edge('recoil', p4='recoil', particle=proton, output=True),
    ]
    vertices = [
        laddu.Vertex(
            'production',
            incoming=['beam', 'target'],
            outgoing=['kshort', 'recoil'],
        ),
    ]
    return laddu.Channel('gamma p -> KShort p', edges=edges, vertices=vertices)


def _dataset() -> laddu.Dataset:
    return laddu.Dataset.from_arrays(
        p4s={
            'beam': np.array([[9.0, 0.0, 0.0, 9.0], [9.0, 0.0, 0.0, 9.0]]),
            'target': np.array(
                [
                    [0.938_272_046, 0.0, 0.0, 0.0],
                    [0.938_272_046, 0.0, 0.0, 0.0],
                ]
            ),
            'kshort': np.array([[4.5, 0.2, 0.1, 4.45], [4.3, -0.1, 0.2, 4.25]]),
            'recoil': np.array([[5.438, -0.2, -0.1, 4.55], [5.638, 0.1, -0.2, 4.75]]),
        },
        scalars={},
        weights=cast('list[float]', np.array([1.0, 0.5])),
    )


def _generation_channel() -> laddu.Channel:
    return laddu.Channel(
        'gamma p -> pi+ n',
        edges=[
            laddu.Edge(
                'beam',
                particle=laddu.particles.PHOTON,
                initial_momentum=laddu.InitialMomentum.uniform_energy(
                    low=8.0,
                    high=9.0,
                    direction=[0.0, 0.0, 1.0],
                ),
            ),
            laddu.Edge(
                'target',
                particle=laddu.particles.PROTON,
                initial_momentum=laddu.InitialMomentum.momentum([0.0, 0.0, 0.0]),
            ),
            laddu.Edge('pi_plus', particle=laddu.particles.PI_PLUS, output=True),
            laddu.Edge('neutron', particle=laddu.particles.NEUTRON, output=True),
        ],
        vertices=[
            laddu.Vertex(
                'production',
                incoming=['beam', 'target'],
                outgoing=['pi_plus', 'neutron'],
                generation=laddu.VertexProposal.t_exchange(
                    incoming='beam',
                    outgoing='pi_plus',
                ),
            ),
        ],
    )


def test_generation_manifest_from_native_channel_json() -> None:
    channel = _generation_channel()
    restored = laddu.Channel.from_json(channel.to_json())
    manifest = json.loads(generation.config_json(restored))

    assert manifest['version'] == 1
    assert manifest['beam']['name'] == 'beam'
    assert manifest['target']['name'] == 'target'
    assert manifest['production']['transfer']['outgoing'] == 'pi_plus'
    assert 'generation' not in manifest


def test_python_generation_config_includes_model_parameters_and_scalars(
    tmp_path: Path,
) -> None:
    scale = laddu.parameter('scale', initial=2.0)
    model = laddu.Model(scale * (laddu.scalar('polarization') + 1.0))
    config = generation.GenerationConfig(
        _generation_channel(),
        model=model,
        parameters={'scale': 3.0},
        scalars={
            'polarization': laddu.ScalarSource.uniform(-0.5, 0.5),
            'setting': laddu.ScalarSource.fixed(7.0),
        },
        pilot_proposals=250,
        safety_scale=1.5,
    )
    config.add_scalar(
        'calibration',
        laddu.ScalarSource.histogram(laddu.Histogram([1.0, 3.0], bin_edges=[0.0, 1.0, 2.0])),
    )
    config.max_weight = 100.0
    config.validate()

    path = tmp_path / 'generation.json'
    config.write(path)
    manifest = json.loads(path.read_text())

    assert manifest['parameters'] == [3.0]
    assert manifest['scalars']['polarization'] == {
        'kind': 'uniform',
        'min': -0.5,
        'max': 0.5,
    }
    assert manifest['scalars']['setting'] == {'kind': 'fixed', 'value': 7.0}
    assert manifest['scalars']['calibration']['kind'] == 'histogram'
    assert manifest['generation'] == {
        'max_weight': 100.0,
        'pilot_proposals': 250,
        'safety_scale': 1.5,
    }
    assert isinstance(manifest['model'], dict)


def test_run_plan_writes_hddm_and_preflights_collisions(tmp_path: Path) -> None:
    config = generation.GenerationConfig(
        _generation_channel(),
        model=laddu.Model(laddu.scalar('intensity') + 1.0),
        scalars={'intensity': laddu.ScalarSource.uniform(0.0, 1.0)},
        pilot_proposals=100,
    )
    original = config.to_json()
    plan = generation.RunPlan(
        {50685: Histogram([1.0, 2.0], [8.2, 8.4, 8.8]), 50697: Histogram([1.0], [8.2, 8.8])},
        events={50685: 3, 50697: 5},
        seed=42,
    )
    existing = tmp_path / 'run_50697.hddm'
    existing.write_bytes(b'previous output')
    with pytest.raises(RuntimeError, match=r'run_50697\.hddm already exists'):
        plan.run(config, output_dir=tmp_path)
    assert list(tmp_path.iterdir()) == [existing]
    assert existing.read_bytes() == b'previous output'

    outputs = plan.run(config, output_dir=tmp_path, force=True, max_proposals=10_000)
    assert list(outputs) == [50685, 50697]
    assert config.to_json() == original
    for entry in plan.runs:
        output = outputs[entry.run_number]
        assert output.path == tmp_path / f'run_{entry.run_number}.hddm'
        assert output.path.read_bytes().startswith(b'<HDDM')
        assert output.report['produced'] == entry.events
        assert output.report['seed'] == entry.seed
        assert output.report['pilot_proposals'] == 100

    saved = {run: output.path.read_bytes() for run, output in outputs.items()}
    with pytest.raises(RuntimeError, match='generation failed for run 50685'):
        plan.run(config, output_dir=tmp_path, force=True, max_proposals=1)
    assert {run: output.path.read_bytes() for run, output in outputs.items()} == saved
    assert sorted(tmp_path.iterdir()) == sorted(output.path for output in outputs.values())


def test_cli_executes_python_authored_model_config(tmp_path: Path) -> None:
    model = laddu.Model(laddu.scalar('intensity') + 1.0)
    config = generation.GenerationConfig(
        _generation_channel(),
        model=model,
        scalars={'intensity': laddu.ScalarSource.uniform(0.0, 1.0)},
        pilot_proposals=100,
    )
    manifest = tmp_path / 'generation.json'
    output = tmp_path / 'events.hddm'
    config.write(manifest)
    gluex = Path(sys.executable).with_name('gluex')

    subprocess.run(  # noqa: S603 - executable is the sibling of sys.executable
        [str(gluex), 'gen', 'check', str(manifest)],
        check=True,
        capture_output=True,
        text=True,
    )
    result = subprocess.run(  # noqa: S603 - executable is the sibling of sys.executable
        [
            str(gluex),
            'gen',
            'run',
            str(manifest),
            '--events',
            '5',
            '--run-number',
            '90000',
            '--seed',
            '1234',
            '--output',
            str(output),
        ],
        check=True,
        capture_output=True,
        text=True,
    )

    assert output.stat().st_size > 0
    assert 'wrote 5 events' in result.stdout


def test_python_generation_config_runs_directly(tmp_path: Path) -> None:
    config = generation.GenerationConfig(_generation_channel())
    output = tmp_path / 'python-events.hddm'

    report = config.run(
        output,
        events=5,
        run_number=90_000,
        seed=1234,
    )

    assert output.stat().st_size > 0
    assert report['requested'] == 5
    assert report['produced'] == 5
    assert report['seed'] == 1234

    original = output.read_bytes()
    with pytest.raises(RuntimeError, match='already exists'):
        config.run(output, events=5, run_number=90_001, seed=1234)
    assert output.read_bytes() == original

    config.run(output, events=5, run_number=90_001, seed=1234, force=True)
    assert output.read_bytes() != original
    assert list(tmp_path.iterdir()) == [output]


def test_generation_writer_consumes_laddu_dataset(tmp_path: Path) -> None:
    config = generation.GlueXHddmConfig(
        _channel(),
        run_number=90_000,
        first_event_number=7,
        random_seed=12_345,
        vertex=(0.1, 0.2, 50.0),
    )
    assert config.beam == 'beam'
    assert config.target == 'target'

    output = tmp_path / 'events.hddm'
    result = generation.GlueXHddmWriter(config).write(_dataset(), output, chunk_size=2)
    assert result.events == len(_dataset())
    assert result.paths == [output]
    assert output.stat().st_size > 0


@pytest.mark.parametrize('existing', [False, True])
def test_hddm_late_failure_leaves_destination_untouched(tmp_path: Path, *, existing: bool) -> None:
    output = tmp_path / 'events.hddm'
    if existing:
        output.write_bytes(b'existing output')
    config = generation.GlueXHddmConfig(_channel(), first_event_number=2**31 - 2)

    with pytest.raises(RuntimeError, match='HDDM event number overflowed i32'):
        generation.GlueXHddmWriter(config).write(_dataset(), output, chunk_size=1)

    assert list(tmp_path.iterdir()) == ([output] if existing else [])
    if existing:
        assert output.read_bytes() == b'existing output'
