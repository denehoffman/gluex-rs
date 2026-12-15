"""Link native MC source entries independently of the output projections."""

from pathlib import Path
from shutil import copyfile

import gluex
import laddu
import numpy as np
import pytest

FIXTURE = Path(__file__).resolve().parents[2] / 'tests' / 'fixtures' / 'linked_mc' / 'linked.root'


def link(
    accepted_tree: str, thrown_tree: str, match_by: gluex.io.MCMatch | None = None
) -> tuple[laddu.Dataset, laddu.Dataset]:
    return gluex.io.read_linked_mc(
        accepted=FIXTURE,
        thrown=FIXTURE,
        accepted_schema=gluex.io.AnalysisTreeSchema(p4s={}, standard_fields=[]),
        thrown_schema=gluex.io.ThrownTreeSchema(p4s={}),
        accepted_tree=accepted_tree,
        thrown_tree=thrown_tree,
        match_by=match_by,
    )


def test_production_paths_feed_the_linked_reader(tmp_path: Path) -> None:
    mc = gluex.datasets.Production(root=tmp_path, period=gluex.RunPeriod('s17'), version=2)
    directory = tmp_path / 'RunPeriod-2017-01' / 'flat_MC' / 'ver02'
    stem = 'tree_ksks__B4_M16'
    accepted_dir = directory / 'trees' / f'{stem}_phasespace'
    thrown_dir = directory / 'thrown'
    accepted_dir.mkdir(parents=True)
    thrown_dir.mkdir()
    copyfile(FIXTURE, accepted_dir / f'{stem}_phasespace_031057.root')
    copyfile(FIXTURE, thrown_dir / 'tree_thrown_phasespace_031057.root')

    [(accepted_path, thrown_path)] = mc.linked_mc(stem=stem, tag='phasespace')
    accepted, thrown = gluex.io.read_linked_mc(
        accepted=accepted_path,
        thrown=thrown_path,
        accepted_schema=gluex.io.AnalysisTreeSchema(p4s={}, standard_fields=[]),
        thrown_schema=gluex.io.ThrownTreeSchema(p4s={}),
        accepted_tree='Accepted_Tree',
        thrown_tree='Thrown_Tree',
        match_by=gluex.io.MCMatch.by_truth_kinematics(),
    )
    np.testing.assert_array_equal(accepted.column('generated_source_entry'), [1, 1, 0])
    np.testing.assert_array_equal(thrown.column('source_entry'), [0, 1, 2])


def test_linked_mc_joins_unique_event_numbers_by_default() -> None:
    accepted, thrown = link('Unique_Accepted_Tree', 'Unique_Thrown_Tree')
    np.testing.assert_array_equal(accepted.column('source_entry'), [0, 0, 1])
    np.testing.assert_array_equal(accepted.column('generated_source_entry'), [1, 1, 0])
    np.testing.assert_array_equal(thrown.column('source_entry'), [0, 1, 2])
    assert thrown.column('event_number').dtype == np.dtype('uint64')


def test_linked_mc_truth_matching_ignores_identical_particle_order(tmp_path: Path) -> None:
    accepted, thrown = link('Accepted_Tree', 'Thrown_Tree', gluex.io.MCMatch.by_truth_kinematics())
    path = tmp_path / 'accepted.parquet'
    assert accepted.write_to(laddu.ParquetSink(path), chunk_size=1).events == 3
    saved = laddu.read_parquet(path)
    parents = saved.column('generated_source_entry')
    assert parents.dtype == np.dtype('uint64')
    np.testing.assert_array_equal(parents, [1, 1, 0])
    np.testing.assert_array_equal(saved.column('source_entry'), [0, 0, 1])
    np.testing.assert_array_equal(thrown.column('source_entry'), [0, 1, 2])


def test_linked_mc_rejects_duplicate_ids_and_ambiguous_truth() -> None:
    with pytest.raises(ValueError, match=r'\(Thrown_Tree\) entry 1: duplicate generated run/event'):
        link('Accepted_Tree', 'Thrown_Tree', gluex.io.MCMatch.by_event_number())

    with pytest.raises(ValueError, match=r'\(Accepted_Tree\) entry 0: ambiguous truth match'):
        link('Accepted_Tree', 'Ambiguous_Thrown_Tree', gluex.io.MCMatch.by_truth_kinematics())

    with pytest.raises(ValueError, match=r'\(Unique_Accepted_Tree\) entry 0: no generated parent matches'):
        link('Unique_Accepted_Tree', 'Thrown_Tree', gluex.io.MCMatch.by_truth_kinematics())
