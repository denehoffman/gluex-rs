"""Link native MC source entries independently of the output projections."""

from pathlib import Path
from shutil import copyfile

import gluex
import laddu
import numpy as np
import pytest

from .root_fixture import write_tree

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


@pytest.mark.parametrize('keep_charged', [True, False])
def test_exclusive_decays_filter_both_sides_of_the_link(tmp_path: Path, *, keep_charged: bool) -> None:
    """Reject whole events before flattening, without renumbering either tree."""
    accepted, thrown = tmp_path / 'accepted.root', tmp_path / 'thrown.root'
    charged = [211, -211, 310, 2212, -211, 310, 211]
    mixed = [111, -211, 310, 2212, 111, 310, 211]
    neutral = [111, 111, 310, 2212, 111, 310, 111]
    wrong_parent = [-211, 211, 310, 2212, -211, 310, 211]
    parents = [5, 2, -1, -1, 5, -1, 2]
    good = charged if keep_charged else mixed
    pids = [mixed, good, neutral, wrong_parent, [*charged, 22], charged[:-1], good]
    events = np.arange(2**53 + 1, 2**53 + 1 + len(pids), dtype=np.uint64)
    runs = np.full(len(events), 31057, dtype=np.uint32)
    write_tree(
        thrown,
        'Thrown_Tree',
        {'RunNumber': runs, 'EventNumber': events},
        {
            'NumThrown': {
                'Thrown__PID': pids,
                'Thrown__ParentIndex': [parents] * 4 + [[*parents, -1], parents[:-1], parents],
            }
        },
    )
    # Reverse the order. Surviving generated entries 1 and 6 correspond to
    # accepted entries 5 and 0, with two combinations apiece.
    write_tree(
        accepted,
        'Analysis',
        {'RunNumber': runs, 'EventNumber': events[::-1]},
        {'NumCombos': {'ComboBeam__BeamIndex': [[0, 0]] * len(events)}, 'NumBeam': {'Beam__PID': [[22]] * len(events)}},
    )
    schema = gluex.io.ThrownTreeSchema(reaction=gluex.channels.Reaction('1_14__16_16_14'), exclusive=True, project=[])
    acc, gen = gluex.io.read_linked_mc(
        accepted=accepted,
        thrown=thrown,
        accepted_schema=gluex.io.AnalysisTreeSchema(p4s={}, standard_fields=[]),
        thrown_schema=schema,
    )
    batches = list(gen.batches(chunk_size=1))
    assert [int(b.columns['source_entry'][0]) for b in batches] == ([1, 6] if keep_charged else [])
    assert [int(b.columns['event_number'][0]) for b in batches] == (
        [int(events[1]), int(events[6])] if keep_charged else []
    )
    rows = list(acc.batches(chunk_size=1))
    assert [int(b.columns['source_entry'][0]) for b in rows] == ([0, 0, 5, 5] if keep_charged else [])
    assert [int(b.columns['generated_source_entry'][0]) for b in rows] == ([6, 6, 1, 1] if keep_charged else [])
