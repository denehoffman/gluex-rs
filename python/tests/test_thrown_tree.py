"""ROOT-free tests of the native GlueX Thrown Tree wire format."""

from pathlib import Path

import gluex
import laddu
import numpy as np
import pytest

from .root_fixture import write_tree

FIXTURE = Path(__file__).resolve().parents[2] / 'tests' / 'fixtures' / 'thrown_tree' / 'thrown.root'


def test_thrown_tree_resolves_repeated_particles_and_parent_slots(tmp_path: Path) -> None:
    p4 = gluex.io.ThrownTreeP4
    schema = gluex.io.ThrownTreeSchema(
        p4s={
            'beam': p4.beam(),
            'pi_plus_from_first': p4.particle(gluex.Particle.PiPlus, parent='ks_first'),
            'ks_first': p4.particle(gluex.Particle.KShort),
            'ks_second': p4.particle(gluex.Particle.KShort),
            'recoil': p4.particle(gluex.Particle.Proton),
        },
    )
    tree = gluex.io.inspect_tree(FIXTURE)
    assert tree.name == 'Thrown_Tree'
    assert tree.has_thrown_kinematics
    dataset = gluex.io.read_thrown_tree(FIXTURE, schema=schema)
    path = tmp_path / 'thrown.parquet'
    assert dataset.write_to(laddu.ParquetSink(path), chunk_size=1).events == 2
    result = laddu.read_parquet(path)
    ids = result.column('event_number')
    assert ids.dtype == np.dtype('uint64')
    np.testing.assert_array_equal(ids, np.array([(1 << 53) + 1, (1 << 53) + 2], dtype=np.uint64))
    np.testing.assert_array_equal(result.column('source_entry'), [0, 1])
    batch = next(iter(result.batches()))
    np.testing.assert_array_equal(batch.p4s['beam'][:, 0], [8.5, 8.7])
    np.testing.assert_array_equal(batch.p4s['recoil'][:, 0], [6, 16])
    np.testing.assert_array_equal(batch.p4s['ks_first'][:, 0], [7, 17])
    np.testing.assert_array_equal(batch.p4s['ks_second'][:, 0], [8, 18])
    np.testing.assert_array_equal(batch.p4s['pi_plus_from_first'][:, 0], [2, 14])
    np.testing.assert_array_equal(batch.weights, [2.5, -0.5])


def test_thrown_tree_rejects_ambiguous_partial_selection() -> None:
    p4 = gluex.io.ThrownTreeP4
    ambiguous = gluex.io.ThrownTreeSchema(p4s={'ks': p4.particle(gluex.Particle.KShort)})
    dataset = gluex.io.read_thrown_tree(FIXTURE, schema=ambiguous, tree='Thrown_Tree')
    with pytest.raises(laddu.LadduError, match=r'thrown\.root \(Thrown_Tree\) entry 0: .*found 2'):
        list(dataset.batches())


def test_reaction_schema_follows_stored_thrown_parent_links() -> None:
    reaction = gluex.channels.Reaction('1_14__14_16_16')
    schema = gluex.io.ThrownTreeSchema(reaction=reaction)
    assert list(schema.p4s) == [slot.name for slot in reaction.slots if slot.name != 'target']
    assert schema.p4s['proton'].primary
    assert schema.p4s['pi_plus_1'].pdg_id == 211
    assert schema.p4s['pi_plus_1'].parent == 'k_short_1'
    batch = next(iter(gluex.io.read_thrown_tree(FIXTURE, schema=schema).batches()))
    np.testing.assert_array_equal(batch.p4s['pi_plus_1'][:, 0], [2, 14])
    np.testing.assert_array_equal(batch.p4s['pi_plus_2'][:, 0], [4, 12])

    extra_primary = gluex.channels.Reaction('1_14__14_16_16_8')
    schema = gluex.io.ThrownTreeSchema(reaction=extra_primary)
    dataset = gluex.io.read_thrown_tree(FIXTURE, schema=schema)
    with pytest.raises(laddu.LadduError, match=r'PDG ID 211 with no stored parent.*found 0'):
        list(dataset.batches())


def test_thrown_schema_constructor_requires_one_input() -> None:
    reaction = gluex.channels.Reaction('1_14__14_m0')
    with pytest.raises(TypeError, match='exactly one of p4s or reaction'):
        gluex.io.ThrownTreeSchema()
    with pytest.raises(TypeError, match='exactly one of p4s or reaction'):
        gluex.io.ThrownTreeSchema({}, reaction=reaction)


def test_thrown_schema_rejects_parent_cycles() -> None:
    p4 = gluex.io.ThrownTreeP4
    with pytest.raises(ValueError, match='cycle in Thrown Tree schema parent slots'):
        gluex.io.ThrownTreeSchema(
            p4s={
                'pion': p4.particle(gluex.Particle.PiPlus, parent='kaon'),
                'kaon': p4.particle(gluex.Particle.KShort, parent='pion'),
            },
        )


def test_thrown_tree_defaults_to_unit_weights_for_an_identifiers_only_read(tmp_path: Path) -> None:
    path = tmp_path / 'unweighted.root'
    write_tree(
        path,
        'Thrown_Tree',
        {
            'RunNumber': np.array([31057], dtype=np.uint32),
            'EventNumber': np.array([20], dtype=np.uint64),
            'NumThrown': np.array([0], dtype=np.uint32),
        },
    )
    schema = gluex.io.ThrownTreeSchema(p4s={})
    dataset = gluex.io.read_thrown_tree(path, schema=schema)
    batch = next(iter(dataset.batches()))
    np.testing.assert_array_equal(batch.columns['event_number'], [20])
    np.testing.assert_array_equal(batch.weights, [1.0])


def test_exclusive_projection_keeps_the_full_decay_requirement() -> None:
    reaction = gluex.channels.Reaction('1_14__16_16_14')
    schema = gluex.io.ThrownTreeSchema(reaction=reaction, exclusive=True, project=['k_short_2', 'k_short_1', 'beam'])
    assert schema.exclusive
    assert list(schema.p4s) == ['k_short_2', 'k_short_1', 'beam']
    dataset = gluex.io.read_thrown_tree(FIXTURE, schema=schema)
    batch = next(iter(dataset.batches()))
    np.testing.assert_array_equal(batch.p4s['k_short_2'][:, 0], [8, 18])
    np.testing.assert_array_equal(batch.p4s['k_short_1'][:, 0], [7, 17])
    np.testing.assert_array_equal(batch.weights, [2.5, -0.5])
    with pytest.raises(ValueError, match='requires a reaction'):
        gluex.io.ThrownTreeSchema(p4s={}, exclusive=True)
    with pytest.raises(ValueError, match='inclusive m0'):
        gluex.io.ThrownTreeSchema(reaction=gluex.channels.Reaction('1_14__14_m0'), exclusive=True)
    with pytest.raises(ValueError, match='unknown'):
        gluex.io.ThrownTreeSchema(reaction=reaction, project=['unknown'])
    with pytest.raises(ValueError, match='duplicate'):
        gluex.io.ThrownTreeSchema(reaction=reaction, project=['beam', 'beam'])


def test_exclusive_filter_still_reports_invalid_parent_indices(tmp_path: Path) -> None:
    thrown = tmp_path / 'invalid.root'
    write_tree(
        thrown,
        'Thrown_Tree',
        {'RunNumber': np.array([31057], dtype=np.uint32), 'EventNumber': np.array([10], dtype=np.uint64)},
        {'NumThrown': {'Thrown__PID': [[2212]], 'Thrown__ParentIndex': [[9]]}},
    )
    schema = gluex.io.ThrownTreeSchema(reaction=gluex.channels.Reaction('1_14__16_16_14'), exclusive=True, project=[])
    with pytest.raises(laddu.LadduError, match='invalid parent index 9'):
        list(gluex.io.read_thrown_tree(thrown, schema=schema).batches())
