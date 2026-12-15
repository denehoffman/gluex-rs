"""Native Analysis Tree fixtures for the uproot reader."""

from pathlib import Path

import awkward as ak
import gluex
import laddu
import numpy as np
import pytest
import uproot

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


def test_reaction_schema_projects_positions_and_combo_scalars() -> None:
    """Combine indexed positions and scalar leaves with a reaction projection."""
    path = FIXTURES / 'analysis.root'
    tree = gluex.io.inspect_tree(path)
    assert isinstance(tree, gluex.io.AnalysisTreeInspection)
    assert tree.beam.has_measured_x4
    assert tree.beam.measured_x4.branch == 'Beam__X4_Measured'
    assert not tree.beam.has_x4
    assert not tree.beam.has_fitted_x4
    with pytest.raises(ValueError, match='ComboBeam__X4'):
        _ = tree.beam.x4
    with pytest.raises(ValueError, match=r'fitted position.*ComboBeam'):
        _ = tree.beam.fitted_x4
    schema = gluex.io.AnalysisTreeSchema(
        reaction=gluex.channels.Reaction('1_14__14_m0'),
        tree=tree,
        x4s={'hit': tree.beam.measured_x4},
        scalars={'quality': 'ChiSq_KinFit'},
    )
    assert schema.x4s['hit'].index_branch == 'ComboBeam__BeamIndex'
    assert schema.scalars == {'quality': 'ChiSq_KinFit'}
    data = gluex.io.read_analysis_tree(path, schema=schema)
    assert set(data.p4_names()) == {'beam', 'proton'}
    batch = next(iter(data.batches()))
    for axis, expected in {'t': [11, 22, 11], 'x': [0.1, 0.3, 0.1], 'y': [0.2, 0.4, 0.2], 'z': [64, 65, 64]}.items():
        np.testing.assert_allclose(batch.scalars[f'hit_{axis}'], expected)
    np.testing.assert_array_equal(batch.scalars['quality'], [1.25, 1.25, 5.5])
    np.testing.assert_array_equal(batch.scalars['quality'], batch.scalars['kinfit_chi2'])
    np.testing.assert_array_equal(batch.columns['combo_index'], [0, 0, 1])


def test_direct_position_and_scalar_only_projection() -> None:
    """Use a direct combination TLorentzVector as a coordinate fixture."""
    schema = gluex.io.AnalysisTreeSchema(
        p4s={},
        standard_fields=[],
        x4s={'v': gluex.io.AnalysisTreeX4('ComboBeam__P4_KinFit')},
        scalars={'quality': 'ChiSq_KinFit'},
    )
    data = gluex.io.read_analysis_tree(FIXTURES / 'analysis.root', schema=schema)
    assert not data.p4_names()
    assert set(data.scalar_names()) == {'v_t', 'v_x', 'v_y', 'v_z', 'quality'}
    np.testing.assert_array_equal(data.column('v_t'), [5, 5, 6])
    np.testing.assert_array_equal(data.column('v_z'), [2, 2, 3])


def test_projection_errors_identify_the_requested_field() -> None:
    for name in ['v_t', 'beam', 'run_number', 'kinfit_ndf', 'kinfit_chi2', 'generated_source_entry']:
        with pytest.raises(ValueError, match=name):
            gluex.io.AnalysisTreeSchema(
                p4s={'beam': gluex.io.AnalysisTreeP4('ComboBeam__P4_KinFit')},
                x4s={'v': gluex.io.AnalysisTreeX4('Beam__X4_Measured')},
                scalars={name: 'ChiSq_KinFit'},
            )
    schema = gluex.io.AnalysisTreeSchema(p4s={}, scalars={'sigma': 'Missing__PathLengthSigma'})
    with pytest.raises(ValueError, match=r'sigma.*Missing__PathLengthSigma'):
        gluex.io.read_analysis_tree(FIXTURES / 'analysis.root', schema=schema)
    bad = gluex.io.AnalysisTreeSchema(
        p4s={},
        standard_fields=[],
        x4s={'v': gluex.io.AnalysisTreeX4('Beam__X4_Measured', index_branch='ComboBeam__BeamIndex')},
    )
    data = gluex.io.read_analysis_tree(FIXTURES / 'bad.root', schema=bad, tree='Test_Tree')
    with pytest.raises(laddu.LadduError, match=r'entry 2.*ComboBeam__BeamIndex.*combination 1'):
        list(data.batches())


def test_inspection_discovers_position_slots(tmp_path: Path) -> None:
    """Inspect branch names without requiring particle or reaction metadata."""
    path = tmp_path / 'positions.root'
    names = [
        'ComboBeam__X4_KinFit',
        'DecayingKShort1__X4',
        'ChargedHypo__X4_Measured',
        'NeutralHypo__X4_Measured',
        'Proton__ChargedIndex',
        'Photon__NeutralIndex',
        'PiPlus__X4_Measured',
    ]
    with uproot.recreate(path) as root:
        root.mktree('Positions', dict.fromkeys(names, 'float64'))
    tree = gluex.io.inspect_tree(path)
    assert tree.beam.has_fitted_x4
    assert tree.beam.fitted_x4.branch == 'ComboBeam__X4_KinFit'
    assert tree.beam.fitted_x4.index_branch is None
    kaon = tree.particles['DecayingKShort1']
    assert kaon.has_x4
    assert kaon.x4.branch == 'DecayingKShort1__X4'
    assert kaon.x4.index_branch is None
    with pytest.raises(ValueError, match=r'measured position.*DecayingKShort1'):
        _ = kaon.measured_x4
    assert tree.particles['PiPlus'].measured_x4.index_branch is None
    for name, kind in [('Proton', 'Charged'), ('Photon', 'Neutral')]:
        position = tree.particles[name].measured_x4
        assert position.branch == f'{kind}Hypo__X4_Measured'
        assert position.index_branch == f'{name}__{kind}Index'
        assert f'{kind}Hypo' not in tree.particles


@pytest.fixture
def counted_tree(tmp_path: Path) -> Path:
    """Two combos and two hypotheses, with a different ordering for each."""
    path = tmp_path / 'counted.root'
    with uproot.recreate(path) as root:
        root.mktree(
            'Analysis',
            {
                'RunNumber': np.array([31057], dtype=np.uint32),
                'EventNumber': np.array([7], dtype=np.uint64),
                'Combos': ak.zip(
                    {
                        'ComboBeam__BeamIndex': [[0, 0]],
                        'Proton__ChargedIndex': [[1, 0]],
                        'Photon__NeutralIndex': [[0, 1]],
                        'Invalid__ChargedIndex': [[0, 2]],
                        'Quality': [[2.5, 3.5]],
                        'ChiSq_KinFit': [[6.0, 1.0]],
                        'NDF_KinFit': [[2, 1]],
                    }
                ),
                'ChargedHypos': ak.zip(
                    {
                        'ChargedHypo__dEdx_CDC': [[10.0, 20.0]],
                        'Bad__ChargedIndex': [[0, 1]],
                    }
                ),
                'NeutralHypos': ak.zip({'NeutralHypo__Energy_BCAL': [[3.0, 4.0]]}),
                'Beam': ak.zip({'Beam__PID': [[22]]}),
            },
            counter_name=lambda group: 'Num' + group,
            field_name=lambda _group, name: name,
        )
    return path


def test_indexed_scalars_round_trip(counted_tree: Path, tmp_path: Path) -> None:
    scalar = gluex.io.AnalysisTreeScalar
    schema = gluex.io.AnalysisTreeSchema(
        p4s={},
        scalars={
            'quality': 'Quality',
            'other_px': scalar('Quality'),
            'dedx': scalar('ChargedHypo__dEdx_CDC', index_branch='Proton__ChargedIndex'),
            'energy': scalar('NeutralHypo__Energy_BCAL', index_branch='Photon__NeutralIndex'),
            'pid': scalar('Beam__PID', index_branch='ComboBeam__BeamIndex'),
        },
    )
    assert schema.scalars['quality'] == 'Quality'
    dedx = schema.scalars['dedx']
    assert isinstance(dedx, gluex.io.AnalysisTreeScalar)
    assert dedx.branch == 'ChargedHypo__dEdx_CDC'
    assert dedx.index_branch == 'Proton__ChargedIndex'
    data = gluex.io.read_analysis_tree(counted_tree, schema=schema)
    out = tmp_path / 'flat.parquet'
    data.write_to(laddu.ParquetSink(out), chunk_size=1)
    flat = laddu.read_parquet(out)
    assert not flat.p4_names()
    np.testing.assert_array_equal(flat.column('combo_index'), [0, 1])
    np.testing.assert_array_equal(flat.column('quality'), [2.5, 3.5])
    np.testing.assert_array_equal(flat.column('other_px'), [2.5, 3.5])
    np.testing.assert_array_equal(flat.column('dedx'), [20, 10])
    np.testing.assert_array_equal(flat.column('energy'), [3, 4])
    np.testing.assert_array_equal(flat.column('pid'), [22, 22])
    np.testing.assert_array_equal(flat.weights(), [1, 1])


@pytest.mark.parametrize(
    ('branch', 'index', 'counts'),
    [
        ('ChargedHypo__dEdx_CDC', None, 'NumChargedHypos.*NumCombos'),
        ('ChargedHypo__dEdx_CDC', 'Bad__ChargedIndex', 'Bad__ChargedIndex.*NumChargedHypos.*NumCombos'),
        ('ChargedHypo__dEdx_CDC', 'Photon__NeutralIndex', 'NumChargedHypos.*NumNeutralHypos'),
        ('Quality', 'Proton__ChargedIndex', 'NumCombos.*NumChargedHypos'),
    ],
)
def test_count_metadata_rejects_equal_length_mismatches(
    counted_tree: Path,
    branch: str,
    index: str | None,
    counts: str,
) -> None:
    source = branch if index is None else gluex.io.AnalysisTreeScalar(branch, index_branch=index)
    schema = gluex.io.AnalysisTreeSchema(p4s={}, scalars={'value': source})
    with pytest.raises(ValueError, match=rf'counted.root.*value.*{counts}'):
        gluex.io.read_analysis_tree(counted_tree, schema=schema)


def test_scalar_index_bounds_are_checked(counted_tree: Path) -> None:
    schema = gluex.io.AnalysisTreeSchema(
        p4s={},
        scalars={'dedx': gluex.io.AnalysisTreeScalar('ChargedHypo__dEdx_CDC', index_branch='Invalid__ChargedIndex')},
    )
    data = gluex.io.read_analysis_tree(counted_tree, schema=schema)
    with pytest.raises(laddu.LadduError, match=r'entry 0.*dedx.*combination 1.*shared index 2'):
        list(data.batches())


@pytest.mark.parametrize('name', ['weight', 'beam_e', 'beam_px', 'beam_py', 'beam_pz'])
def test_scalar_cannot_replace_laddu_columns(name: str) -> None:
    tree = gluex.io.inspect_tree(FIXTURES / 'analysis.root')
    with pytest.raises(ValueError, match=name):
        gluex.io.AnalysisTreeSchema(
            reaction=gluex.channels.Reaction('1_14__14_m0'), tree=tree, scalars={name: 'ChiSq_KinFit'}
        )


def test_scalar_group_cannot_be_reinterpreted_as_momentum() -> None:
    with pytest.raises(ValueError, match=r'extra_e.*extra_pz.*four-momentum'):
        gluex.io.AnalysisTreeSchema(
            p4s={}, scalars={f'extra_{axis}': 'ChiSq_KinFit' for axis in ('e', 'px', 'py', 'pz')}
        )


def test_tree_cuts_preserve_original_combo_and_shared_indices() -> None:
    """Only combo 1 of entry 2 passes. Its measured beam and proton both use shared index 0."""
    path = FIXTURES / 'analysis.root'
    tree = gluex.io.inspect_tree(path)
    schema = gluex.io.AnalysisTreeSchema(
        p4s={'beam': tree.beam.measured, 'proton': tree.particles['Proton'].measured},
        x4s={'hit': tree.beam.measured_x4},
        scalars={'quality': 'ChiSq_KinFit'},
    )
    cuts = gluex.io.AnalysisTreeCuts(max_chi2_ndf=3, fitted_beam_energy=(6, 6))
    data = gluex.io.read_analysis_tree(path, schema=schema, cuts=cuts)
    for size in (1, 8):
        (batch,) = data.batches(chunk_size=size)
        np.testing.assert_array_equal(batch.columns['source_entry'], [2])
        np.testing.assert_array_equal(batch.columns['combo_index'], [1])
        np.testing.assert_array_equal(batch.columns['beam_index'], [0])
        np.testing.assert_array_equal(batch.columns['event_number'], [(1 << 53) + 3])
        np.testing.assert_array_equal(batch.columns['kinfit_ndf'], [2])
        np.testing.assert_array_equal(batch.scalars['kinfit_chi2'], [5.5])
        np.testing.assert_array_equal(batch.scalars['quality'], [5.5])
        np.testing.assert_array_equal(batch.scalars['hit_t'], [11])
        np.testing.assert_array_equal(batch.p4s['beam'][:, 0], [4])
        np.testing.assert_array_equal(batch.p4s['proton'][:, 0], [1.5])


def test_fit_cut_needs_no_beam_vector_or_projected_fit_fields(counted_tree: Path) -> None:
    schema = gluex.io.AnalysisTreeSchema(
        p4s={},
        scalars={'dedx': gluex.io.AnalysisTreeScalar('ChargedHypo__dEdx_CDC', index_branch='Proton__ChargedIndex')},
        standard_fields=[],
    )
    cuts = gluex.io.AnalysisTreeCuts(max_chi2_ndf=3)
    assert cuts.fitted_beam_energy is None
    data = gluex.io.read_analysis_tree(counted_tree, schema=schema, cuts=cuts)
    assert data.scalar_names() == ['dedx']
    assert 'kinfit_ndf' not in data.column_names()
    np.testing.assert_array_equal(data.column('combo_index'), [1])
    np.testing.assert_array_equal(data.column('dedx'), [10])


def test_fit_cut_keeps_nonconsecutive_combos_across_batches(tmp_path: Path) -> None:
    path = tmp_path / 'fit.root'
    with uproot.recreate(path) as root:
        root.mktree(
            'Analysis',
            {
                'RunNumber': np.array([31057], dtype=np.uint32),
                'EventNumber': np.array([7], dtype=np.uint64),
                'Combos': ak.zip(
                    {
                        'ComboBeam__BeamIndex': [[0, 1, 0, 1, 2, 0, 2]],
                        'ChiSq_KinFit': [[-1.0, 0.0, np.nan, np.inf, 3.0, 4.0, 3.0]],
                        'NDF_KinFit': [[1, 1, 1, 1, 0, 2, 2]],
                        'RFTime_Measured': [[10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0]],
                    }
                ),
            },
            counter_name=lambda group: 'Num' + group,
            field_name=lambda _group, name: name,
        )
    schema = gluex.io.AnalysisTreeSchema(p4s={})
    cuts = gluex.io.AnalysisTreeCuts(max_chi2_ndf=2)
    data = gluex.io.read_analysis_tree(path, schema=schema, cuts=cuts)
    first, second = data.batches(chunk_size=1)
    np.testing.assert_array_equal(first.columns['combo_index'], [1])
    np.testing.assert_array_equal(second.columns['combo_index'], [6])
    np.testing.assert_array_equal(data.column('rf_time_measured'), [11, 16])
    np.testing.assert_array_equal(data.column('beam_index'), [1, 2])


def test_energy_cut_only_uses_fitted_energy_with_measured_output(tmp_path: Path) -> None:
    path = FIXTURES / 'analysis.root'
    schema = gluex.io.AnalysisTreeSchema(p4s={'beam': gluex.io.inspect_tree(path).beam.measured}, standard_fields=[])
    cuts = gluex.io.AnalysisTreeCuts(fitted_beam_energy=(5, 5))
    assert cuts.max_chi2_ndf is None
    data = gluex.io.read_analysis_tree(path, schema=schema, cuts=cuts)
    assert not data.scalar_names()
    out = tmp_path / 'selected.parquet'
    assert data.write_to(laddu.ParquetSink(out), chunk_size=1).events == 2
    flat = laddu.read_parquet(out)
    np.testing.assert_array_equal(flat.column('source_entry'), [0, 2])
    np.testing.assert_array_equal(flat.column('combo_index'), [0, 0])
    np.testing.assert_array_equal(flat.column('beam_index'), [0, 1])
    np.testing.assert_array_equal(next(iter(flat.batches())).p4s['beam'][:, 0], [4, 7])


@pytest.mark.parametrize('limit', [2.0, 2.75])
def test_tree_cuts_require_both_conditions_on_the_same_combination(limit: float) -> None:
    """At E=6 the fit has chi²/NDF = 5.5/2, exactly on the excluded upper boundary."""
    path = FIXTURES / 'analysis.root'
    schema = gluex.io.AnalysisTreeSchema(p4s={'beam': gluex.io.inspect_tree(path).beam.fitted})
    cuts = gluex.io.AnalysisTreeCuts(max_chi2_ndf=limit, fitted_beam_energy=(6, 7))
    assert not list(gluex.io.read_analysis_tree(path, schema=schema, cuts=cuts).batches())


def test_tree_cuts_require_at_least_one_condition() -> None:
    with pytest.raises(ValueError, match='at least one'):
        gluex.io.AnalysisTreeCuts()


@pytest.mark.parametrize('limit', [0, -1, np.inf, np.nan])
def test_tree_cuts_validate_fit_limit(limit: float) -> None:
    with pytest.raises(ValueError, match='max_chi2_ndf'):
        gluex.io.AnalysisTreeCuts(max_chi2_ndf=limit)


@pytest.mark.parametrize('window', [(6, 5), (5, np.nan), (-np.inf, 5)])
def test_tree_cuts_validate_energy_window(window: tuple[float, float]) -> None:
    with pytest.raises(ValueError, match='fitted_beam_energy'):
        gluex.io.AnalysisTreeCuts(fitted_beam_energy=window)
