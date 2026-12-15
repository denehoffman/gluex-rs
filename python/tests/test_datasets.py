"""Production path discovery on a local filesystem."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from gluex import RunPeriod
from gluex.datasets import Production
from gluex.rucio import DID, AnalysisDataset

if TYPE_CHECKING:
    from pathlib import Path

STEM = 'tree_ksks__B4_M16'


def test_production_resolves_exact_run_paths_in_run_order(tmp_path: Path) -> None:
    period = RunPeriod('s17')
    production = Production(root=tmp_path, period=period, version=72)
    directory = tmp_path / 'RunPeriod-2017-01' / 'analysis' / 'ver72' / STEM / 'merged'
    directory.mkdir(parents=True)
    later = directory / f'{STEM}_031057.root'
    earlier = directory / f'{STEM}_030279.root'
    later.touch()
    earlier.touch()
    (directory / f'{STEM}_30280.root').touch()
    (directory / f'{STEM}_030280_001.root').touch()
    (directory / f'{STEM}.root').touch()
    (directory / f'{STEM}_030281.root').mkdir()

    assert production.root == tmp_path
    assert production.period == period
    assert production.version == 72
    assert production.data(stem=STEM) == [earlier, later]
    assert production.data(stem=STEM, runs=[31057, 30279, 31057]) == [earlier, later]
    assert production.data(stem=STEM, runs=(31057,)) == [later]
    assert production.data(stem=STEM, runs=[]) == []
    with pytest.raises(FileNotFoundError, match=r'tree_ksks__B4_M16_030280\.root'):
        production.data(stem=STEM, runs=[30279, 30280])
    with pytest.raises(OSError, match='expected a regular merged data file'):
        production.data(stem=STEM, runs=[30281])


def test_production_uses_exact_flag_order_and_pads_version(tmp_path: Path) -> None:
    production = Production(root=str(tmp_path), period=RunPeriod('2019-11'), version=4)
    stem = 'tree_ksks__M16_B4'
    directory = tmp_path / 'RunPeriod-2019-11' / 'analysis' / 'ver04' / stem / 'merged'
    directory.mkdir(parents=True)
    assert production.data(stem=stem) == []

    path = directory / f'{stem}_072436.root'
    path.touch()
    assert production.data(stem=stem, runs=range(72436, 72437)) == [path]
    with pytest.raises(FileNotFoundError, match='ver04/tree_ksks__B4_M16/merged'):
        production.data(stem=STEM)
    with pytest.raises(FileNotFoundError, match='ver04/tree_ksks__B4_M16/merged'):
        production.data(stem=STEM, runs=[72436])
    with pytest.raises(ValueError, match='six-digit dataset filename'):
        production.data(stem=stem, runs=[-1])


@pytest.mark.parametrize('stem', ['ksks', 'tree_', 'tree_ksks.root', 'tree_ksks/../other'])
def test_production_rejects_invalid_stems(tmp_path: Path, stem: str) -> None:
    production = Production(root=tmp_path, period=RunPeriod('2017-01'), version=72)
    with pytest.raises(ValueError, match='invalid dataset stem'):
        production.data(stem=stem)


def test_production_discovers_accepted_and_thrown_mc_by_tag(tmp_path: Path) -> None:
    production = Production(root=tmp_path, period=RunPeriod('s17'), version=72)
    directory = tmp_path / 'RunPeriod-2017-01' / 'flat_MC' / 'ver72'
    stem = f'{STEM}_campaign'
    accepted = directory / 'trees' / stem
    thrown = directory / 'thrown'
    accepted.mkdir(parents=True)
    thrown.mkdir()
    accepted_paths = [accepted / f'{stem}_{run:06}.root' for run in (30279, 31057)]
    thrown_paths = [thrown / f'tree_thrown_campaign_{run:06}.root' for run in (30279, 31057)]
    for path in reversed(accepted_paths + thrown_paths):
        path.touch()
    (thrown / 'tree_thrown_other_031058.root').touch()

    assert production.accepted_mc(stem=STEM, tag='campaign') == accepted_paths
    assert production.thrown_mc(tag='campaign', runs=[31057, 30279, 31057]) == thrown_paths
    assert production.thrown_mc(tag='campaign') == thrown_paths
    expected = list(zip(accepted_paths, thrown_paths, strict=True))
    assert production.linked_mc(stem=STEM, tag='campaign') == expected
    assert production.linked_mc(stem=STEM, tag='campaign', runs=[31057, 30279, 31057]) == expected
    assert production.linked_mc(stem=STEM, tag='campaign', runs=[]) == []
    with pytest.raises(FileNotFoundError, match=r'tree_thrown_campaign_031058\.root'):
        production.thrown_mc(tag='campaign', runs=[31058])
    with pytest.raises(ValueError, match='invalid MC tag'):
        production.accepted_mc(stem=STEM, tag='../other')


def test_linked_mc_checks_run_numbers_even_for_equal_length_lists(tmp_path: Path) -> None:
    production = Production(root=tmp_path, period=RunPeriod('s17'), version=2)
    directory = tmp_path / 'RunPeriod-2017-01' / 'flat_MC' / 'ver02'
    tag = 'phase_space_001'
    stem = f'{STEM}_{tag}'
    accepted = directory / 'trees' / stem
    thrown = directory / 'thrown'
    accepted.mkdir(parents=True)
    with pytest.raises(FileNotFoundError, match='thrown'):
        production.linked_mc(stem=STEM, tag=tag)
    thrown.mkdir()
    assert production.linked_mc(stem=STEM, tag=tag) == []
    a = accepted / f'{stem}_031057.root'
    t = thrown / f'tree_thrown_{tag}_031057.root'
    a.touch()
    t.touch()
    (accepted / f'{stem}_031058.root').touch()
    (thrown / f'tree_thrown_{tag}_031059.root').touch()

    with pytest.raises(FileNotFoundError) as error:
        production.linked_mc(stem=STEM, tag=tag)
    assert 'Missing accepted runs [31059]' in str(error.value)
    assert 'Missing thrown runs [31058]' in str(error.value)

    # An explicit subset ignores extra runs, but also detects runs missing on both sides.
    assert production.linked_mc(stem=STEM, tag=tag, runs=[31057]) == [(a, t)]
    with pytest.raises(FileNotFoundError) as error:
        production.linked_mc(stem=STEM, tag=tag, runs=[31059, 31060, 31058, 31060])
    assert 'Missing accepted runs [31059, 31060]' in str(error.value)
    assert 'Missing thrown runs [31058, 31060]' in str(error.value)
    with pytest.raises(ValueError, match='six-digit dataset filename'):
        production.linked_mc(stem=STEM, tag=tag, runs=[-1])
    with pytest.raises(ValueError, match='invalid MC tag'):
        production.linked_mc(stem=STEM, tag='../outside')
    with pytest.raises(ValueError, match='invalid dataset stem'):
        production.linked_mc(stem='../outside', tag=tag)


def test_rucio_analysis_dids_use_published_reaction_directory() -> None:
    dataset = AnalysisDataset(period=RunPeriod('2019-11'), version=1, reaction='omegapi_prime')
    directory = '/RunPeriod-2019-11/analysis/ver01/omegapi_prime/merged'
    assert str(dataset.did) == f'ana:{directory}'

    class Client:
        def list_files(self, scope, name):
            assert (scope, name) == ('ana', directory)
            return [
                {'scope': 'ana', 'name': f'{directory}/tree_omegapi_prime.root'},
                {'scope': 'ana', 'name': f'{directory}/other.root'},
            ]

    assert dataset.files(Client()) == [
        DID('ana', f'{directory}/other.root'),
        DID('ana', f'{directory}/tree_omegapi_prime.root'),
    ]
