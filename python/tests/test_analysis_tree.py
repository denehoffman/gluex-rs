"""Native Analysis Tree fixtures for the uproot reader."""

from pathlib import Path

import gluex
import laddu
import numpy as np
import pytest

FIXTURES = Path(__file__).resolve().parents[2] / 'tests' / 'fixtures' / 'analysis_tree'


def test_analysis_tree_flattens_combos_and_preserves_exact_identity(tmp_path: Path) -> None:
    path = FIXTURES / 'analysis.root'
    tree = gluex.io.inspect_tree(path)
    assert tree.name == 'Test_Tree'
    assert tree.tree_names == ['Test_Tree']
    assert tree.entries == 3
    assert 'Target' in tree.particles
    assert tree.target_center_z == 65.124
    assert gluex.io.AnalysisTreeStandardField.RfTime not in tree.available_standard_fields
    assert gluex.io.AnalysisTreeStandardField.BeamEnergy in tree.available_standard_fields
    schema = gluex.io.AnalysisTreeSchema(
        p4s={'beam': tree.beam.measured, 'fitted_beam': tree.beam.fitted},
    )
    data = gluex.io.read_analysis_tree(path, schema=schema)
    batches = list(data.batches(chunk_size=1))
    assert len(batches) == 3
    np.testing.assert_array_equal([batch.p4s['beam'][0, 0] for batch in batches], [4, 7, 4])
    np.testing.assert_array_equal([batch.p4s['fitted_beam'][0, 0] for batch in batches], [5, 5, 6])
    out = tmp_path / 'analysis.parquet'
    assert data.write_to(laddu.ParquetSink(out), chunk_size=1).events == 3
    flat = laddu.read_parquet(out)
    assert flat.column('event_number').dtype == np.dtype('uint64')
    np.testing.assert_array_equal(
        flat.column('event_number'),
        np.array([(1 << 53) + 1, (1 << 53) + 3, (1 << 53) + 3], dtype=np.uint64),
    )
    np.testing.assert_array_equal(flat.column('source_entry'), [0, 2, 2])
    np.testing.assert_array_equal(flat.column('combo_index'), [0, 0, 1])
    np.testing.assert_array_equal(flat.column('beam_index'), [0, 1, 0])
    np.testing.assert_array_equal(flat.column('kinfit_ndf'), [1, 1, 2])
    np.testing.assert_allclose(flat.column('beam_time_measured'), [11, 22, 11])
    np.testing.assert_array_equal(flat.column('beam_energy_measured'), [4, 7, 4])
    np.testing.assert_allclose(flat.column('target_center_z'), 65.124)


def test_analysis_tree_reports_ambiguous_selection_and_bad_combination() -> None:
    path = FIXTURES / 'bad.root'
    with pytest.raises(ValueError, match='Extra_Tree, Test_Tree'):
        gluex.io.inspect_tree(path)
    tree = gluex.io.inspect_tree(path, tree='Test_Tree')
    schema = gluex.io.AnalysisTreeSchema(p4s={'beam': tree.beam.measured}, standard_fields=[])
    data = gluex.io.read_analysis_tree(path, tree=tree.name, schema=schema)
    with pytest.raises(laddu.LadduError, match=r'bad\.root \(Test_Tree\) entry 2: .*combination 1'):
        list(data.batches(chunk_size=1))


def test_reaction_schema_resolves_fitted_and_measured_slots(tmp_path: Path) -> None:
    path = FIXTURES / 'analysis.root'
    reaction = gluex.channels.Reaction('1_14__14_m0')
    tree = gluex.io.inspect_tree(path)
    fitted = gluex.io.AnalysisTreeSchema(reaction=reaction, tree=tree)
    assert set(fitted.p4s) == {'beam', 'proton'}
    assert fitted.p4s['proton'].branch == 'Proton__P4_KinFit'
    fitted_data = gluex.io.read_analysis_tree(path, schema=fitted)
    output = tmp_path / 'reaction.parquet'
    assert fitted_data.write_to(laddu.ParquetSink(output), chunk_size=1).events == 3
    flat = laddu.read_parquet(output)
    np.testing.assert_array_equal(flat.column('combo_index'), [0, 0, 1])
    np.testing.assert_array_equal(flat.column('kinfit_ndf'), [1, 1, 2])
    np.testing.assert_array_equal(next(iter(flat.batches())).p4s['proton'][:, 0], [2, 2, 3])

    measured = gluex.io.AnalysisTreeSchema(
        reaction=reaction, tree=tree, kinematics=gluex.io.AnalysisTreeKinematics.Measured, standard_fields=[]
    )
    assert measured.standard_fields == []
    assert measured.p4s['proton'].index_branch == 'Proton__ChargedIndex'
    batch = next(iter(gluex.io.read_analysis_tree(path, schema=measured).batches()))
    np.testing.assert_array_equal(batch.p4s['proton'][:, 0], [1.75, 1.75, 1.5])


def test_reaction_schema_requires_matching_tree_topology() -> None:
    tree = gluex.io.inspect_tree(FIXTURES / 'analysis.root')
    mismatch = gluex.channels.Reaction('1_14__13_m0')
    with pytest.raises(
        ValueError, match=r'analysis\.root \(Test_Tree\): slot "neutron".*expects PDG ID 2112, found 2212'
    ):
        gluex.io.AnalysisTreeSchema(reaction=mismatch, tree=tree)

    reaction = gluex.channels.Reaction('1_14__14_m0')
    schema = gluex.io.AnalysisTreeSchema(reaction=reaction, tree=tree)
    with pytest.raises(ValueError, match=r'bad\.root \(Test_Tree\).*PositionToNameMap'):
        gluex.io.read_analysis_tree(FIXTURES / 'bad.root', tree='Test_Tree', schema=schema)


def test_analysis_schema_constructor_requires_one_input() -> None:
    reaction = gluex.channels.Reaction('1_14__14_m0')
    tree = gluex.io.inspect_tree(FIXTURES / 'analysis.root')
    with pytest.raises(TypeError, match='exactly one of p4s or reaction'):
        gluex.io.AnalysisTreeSchema()
    with pytest.raises(TypeError, match='exactly one of p4s or reaction'):
        gluex.io.AnalysisTreeSchema(p4s={}, reaction=reaction, tree=tree)
    with pytest.raises(TypeError, match='requires an inspected tree'):
        gluex.io.AnalysisTreeSchema(reaction=reaction)
    with pytest.raises(TypeError, match='require reaction'):
        gluex.io.AnalysisTreeSchema({}, tree=tree)
