"""ROOT-free tests of the native GlueX Thrown Tree wire format."""

from pathlib import Path

import gluex
import laddu
import numpy as np
import pytest
import uproot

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
    with uproot.recreate(path) as file:
        tree = file.mktree('Thrown_Tree', {'RunNumber': 'uint32', 'EventNumber': 'uint64', 'NumThrown': 'uint32'})
        tree.extend(
            {
                'RunNumber': np.array([31057], dtype=np.uint32),
                'EventNumber': np.array([20], dtype=np.uint64),
                'NumThrown': np.array([0], dtype=np.uint32),
            }
        )
    schema = gluex.io.ThrownTreeSchema(p4s={})
    dataset = gluex.io.read_thrown_tree(path, schema=schema)
    batch = next(iter(dataset.batches()))
    np.testing.assert_array_equal(batch.columns['event_number'], [20])
    np.testing.assert_array_equal(batch.weights, [1.0])
