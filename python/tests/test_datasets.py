"""Production path discovery on a local filesystem."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from gluex import RunPeriod
from gluex.datasets import Production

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
