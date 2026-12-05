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
