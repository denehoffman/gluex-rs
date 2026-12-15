"""Verify RF grouping, calibration, and signed weight accounting."""

from __future__ import annotations

import inspect
import shutil
import sqlite3
from typing import TYPE_CHECKING

import gluex
import laddu
import numpy as np
import pytest
from gluex.selection import (
    AccidentalMethod,
    AccidentalVariations,
    RFConfig,
    RFScaleRegion,
    RFScaleSource,
    rf_delay_ns,
    subtract_accidentals,
)

if TYPE_CHECKING:
    from pathlib import Path


def _data(
    times,
    *,
    source=None,
    beam=None,
    combo=None,
    chi2=None,
    ndf=None,
    weights=None,
    runs=None,
    energy=None,
    split=False,
) -> laddu.Dataset:
    n = len(times)
    columns = {
        "run_number": np.asarray(runs if runs is not None else [50685] * n, dtype=np.uint32),
        "source_entry": np.asarray(source if source is not None else np.arange(n), dtype=np.uint64),
        "combo_index": np.asarray(combo if combo is not None else np.arange(n), dtype=np.uint32),
        "beam_index": np.asarray(beam if beam is not None else np.zeros(n), dtype=np.uint32),
        "kinfit_ndf": np.asarray(ndf if ndf is not None else np.ones(n), dtype=np.uint32),
    }
    scalars = {
        "beam_time_measured": np.asarray(times, dtype=float) + 1,
        "rf_time_measured": np.zeros(n),
        "beam_z_measured": np.full(n, 65.0 + 29.9792458),
        "target_center_z": np.full(n, 65.0),
        "kinfit_chi2": np.asarray(chi2 if chi2 is not None else np.ones(n), dtype=float),
    }
    if energy is not None:
        scalars["beam_energy_measured"] = np.asarray(energy, dtype=float)
    weights = np.asarray(weights if weights is not None else np.ones(n), dtype=float)
    if not split:
        return laddu.Dataset.from_arrays(p4s={}, scalars=scalars, columns=columns, weights=weights)

    def read(**_):
        for row in range(n):
            yield laddu.io.EventBatch(
                p4s={},
                columns={name: values[row:row + 1] for name, values in columns.items()},
                scalars={name: values[row:row + 1] for name, values in scalars.items()},
                weights=weights[row:row + 1],
            )

    return laddu.Dataset.from_batches(
        read,
        schema=laddu.io.Schema(
            p4s=[], scalars=list(scalars),
            columns={name: values.dtype.name for name, values in columns.items()}, weights=True,
        ),
        length=n,
        cache="streaming",
    )


@pytest.mark.parametrize(
    ('entry_point', 'name'),
    [(RFConfig, 'max_side_bucket'), (subtract_accidentals, 'rf'), (AccidentalVariations, 'rf')],
)
def test_rf_window_is_a_required_keyword(entry_point, name: str) -> None:
    parameter = inspect.signature(entry_point).parameters[name]
    assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
    assert parameter.default is inspect.Parameter.empty


def test_three_side_peaks_per_side_use_four_buckets_after_default_exclusions() -> None:
    data = _data([-16, -12, -8, -4, 0, 4, 8, 12, 16])
    rf = RFConfig(max_side_bucket=3, period_ns=4, calibrated=False)
    weighted, report = subtract_accidentals(data, rf=rf, return_provenance=True)
    assert report.side_buckets == (-3, -2, 2, 3)
    np.testing.assert_array_equal(weighted.column('combo_index'), [1, 2, 4, 6, 7])
    np.testing.assert_allclose(weighted.weights(), [-0.25, -0.25, 1, -0.25, -0.25])


def test_hybrid_compares_combos_across_batches_and_uses_exact_source_identity(tmp_path: Path) -> None:
    event = (1 << 53) + 1
    data = _data(
        [0, -8, 0, 0, 0, 8, 8, 4, 20, 0, 0, 0, float("nan")],
        source=[event, event, event + 1, event, event, event, event, event, event, event, event, event, event],
        beam=[1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 3, 4],
        combo=[9, 1, 4, 6, 2, 7, 8, 3, 5, 10, 11, 12, 13],
        chi2=[3, 2, 1, 6, 2, 2, 1, 1, 1, 0, -1, float("nan"), 1],
        ndf=[1, 1, 1, 3, 1, 1, 2, 1, 1, 0, 1, 1, 1],
        weights=[9, -12, 3, 6, 2, 7, 12, 3, 5, 10, 11, 12, 13],
        split=True,
    )
    weighted, provenance = subtract_accidentals(
        data, rf=RFConfig(max_side_bucket=4, period_ns=4, calibrated=False), return_provenance=True,
    )
    assert provenance.method is AccidentalMethod.HYBRID
    assert provenance.side_buckets == (-4, -3, -2, 2, 3, 4)
    assert provenance.runs[0].uses_unity_scale
    np.testing.assert_array_equal(weighted.column("combo_index"), [1, 4, 2, 8])
    np.testing.assert_array_equal(weighted.column("source_entry"), [event, event + 1, event, event])
    np.testing.assert_allclose(weighted.weights(), [2, 3, 2, -2])
    for seed in range(3):
        weights = np.asarray(weighted.bootstrap(seed=seed).weights())
        assert weights[0] == weights[2] == -weights[3]

    path = tmp_path / "weighted.parquet"
    weighted.write_to(laddu.ParquetSink(path), chunk_size=2)
    restored = laddu.read_parquet(path)
    assert restored.column("source_entry").dtype == np.uint64
    np.testing.assert_allclose(restored.weights(), [2, 3, 2, -2])


def test_sideband_keeps_every_combo_and_allows_asymmetric_windows() -> None:
    data = _data([-10, -8, -4, 0, 0, 4, 8, 12], source=[1] * 8, chi2=[np.nan] * 8)
    weighted = subtract_accidentals(
        data,
        method=AccidentalMethod.SIDEBAND,
        rf=RFConfig(period_ns=4, max_side_bucket=2, skip_buckets=(-1, 2), calibrated=False),
    )
    # ROOT rounds -2.5 to -2. The two configured sidebands are -2 and +1.
    np.testing.assert_array_equal(weighted.column("combo_index"), [0, 1, 3, 4, 5])
    np.testing.assert_allclose(weighted.weights(), [-0.5, -0.5, 1, 1, -0.5])


@pytest.fixture
def rf_ccdb(ccdb_path: Path, tmp_path: Path) -> Path:
    snapshot = tmp_path / 'rf.sqlite'
    shutil.copyfile(ccdb_path, snapshot)
    with sqlite3.connect(snapshot) as connection:
        connection.executescript("""
            INSERT INTO directories (id, name, parentId) VALUES (110, 'RF', 29), (111, 'ANALYSIS', 0);
            INSERT INTO typeTables (id, directoryId, name, nColumns) VALUES
                (220, 110, 'beam_period', 1), (221, 111, 'accidental_scaling_factor', 8);
            INSERT INTO columns (id, name, typeId, columnType, "order") VALUES
                (1200, 'beam_period', 220, 'double', 0),
                (1201, 'HODOSCOPE_HI_FACTOR', 221, 'double', 0),
                (1202, 'MICROSCOPE_FACTOR', 221, 'double', 1),
                (1203, 'HODOSCOPE_LO_FACTOR', 221, 'double', 2),
                (1204, 'MICROSCOPE_ENERGY_HI', 221, 'double', 3),
                (1205, 'MICROSCOPE_ENERGY_LO', 221, 'double', 4),
                (1206, 'HODOSCOPE_HI_FACTOR_ERR', 221, 'double', 5),
                (1207, 'MICROSCOPE_FACTOR_ERR', 221, 'double', 6),
                (1208, 'HODOSCOPE_LO_FACTOR_ERR', 221, 'double', 7);
            INSERT INTO constantSets (id, vault, constantTypeId) VALUES
                (11000, '4', 220), (11001, '5', 220), (11002, '2|3|4|9|8|0.2|0.3|0.4', 221);
            INSERT INTO assignments (id, created, variationId, runRangeId, constantSetId) VALUES
                (11000, '2020-01-01 00:00:00', 1, 1, 11000),
                (11001, '2020-02-01 00:00:00', 1, 2, 11001),
                (11002, '2020-02-01 00:00:00', 1, 2, 11002),
                (11003, '2020-02-01 00:00:00', 1, 1003, 11002);
        """)
    return snapshot


def test_ccdb_uses_run_period_and_measured_energy_with_unity_fallback(rf_ccdb: Path) -> None:
    session = gluex.GlueX(ccdb=rf_ccdb, rcdb=gluex.DISABLED)
    data = _data(
        [8, 10, 10, 10, 0, 5],
        runs=[50684, 50685, 50685, 50685, 50685, 50685],
        energy=[8.5, 9.01, 9.0, 8.0, np.nan, np.nan],
        split=True,
    )
    rf = RFConfig(max_side_bucket=4)
    weighted, report = subtract_accidentals(data, rf=rf, session=session, return_provenance=True)
    np.testing.assert_array_equal(weighted.column('combo_index'), [0, 1, 2, 3, 4])
    np.testing.assert_allclose(weighted.weights(), np.array([-1, -2, -3, -4, 6]) / 6)
    assert report.ccdb_source == str(rf_ccdb)
    old, new = report.runs
    assert old.uses_unity_scale
    assert old.period_ns == 4
    assert new.period_ns == 5
    assert new.period_assignment is not None
    assert new.period_assignment.assignment_id == 11001
    assert new.scale_assignment is not None
    assert new.scale_assignment.assignment_id == 11002
    with pytest.raises(ValueError, match='Missing RF scale for run 50684'):
        AccidentalVariations(data, rf=rf, session=session)


def test_scale_variations_reuse_winners_and_respect_energy_edges_and_signed_weights(rf_ccdb: Path) -> None:
    session = gluex.GlueX(ccdb=rf_ccdb, rcdb=gluex.DISABLED)
    sample = _data(
        [10, 10, 10, 0, 5, 10],
        energy=[9.01, 9.0, 8.0, np.nan, np.nan, 7.5],
        source=[0, 1, 2, 3, 4, 0],
        chi2=[1, 1, 1, 1, 1, 2],
        weights=[2, -3, 1, 5, 1, 6],
        split=True,
    )
    rf = RFConfig(max_side_bucket=2)
    variations = AccidentalVariations(sample, rf=rf, session=session)
    assert variations.provenance.rf == rf
    assert variations.provenance.ccdb_source == str(rf_ccdb)
    assert variations.provenance.side_buckets == (-2, 2)
    for view in (variations.nominal, variations.scale_up, variations.scale_down):
        np.testing.assert_array_equal(view.column('combo_index'), [0, 1, 2, 3])
        assert view.scalar_names() == sample.scalar_names()
    nominal = variations.nominal.weights()
    np.testing.assert_allclose(nominal, subtract_accidentals(sample, rf=rf, session=session).weights())
    np.testing.assert_allclose(nominal, [-2, 4.5, -2, 5])
    np.testing.assert_allclose(variations.scale_up.weights(), [-2.2, 4.95, -2.2, 5])
    np.testing.assert_allclose(variations.scale_down.weights(), [-1.8, 4.05, -1.8, 5])
    by_region = {source.region: source for source in variations.sources}
    np.testing.assert_allclose(variations.shift(by_region[RFScaleRegion.TAGH_HIGH]).weights(), [-2.2, 4.5, -2, 5])
    np.testing.assert_allclose(variations.shift(by_region[RFScaleRegion.TAGM]).weights(), [-2, 4.95, -2, 5])
    np.testing.assert_allclose(variations.shift(by_region[RFScaleRegion.TAGH_LOW]).weights(), [-2, 4.5, -2.2, 5])

    all_combos = AccidentalVariations(sample, rf=rf, method=AccidentalMethod.SIDEBAND, session=session)
    np.testing.assert_allclose(all_combos.scale_up.weights(), [-2.2, 4.95, -2.2, 5, -13.2])
    np.testing.assert_allclose(all_combos.scale_down.weights(), [-1.8, 4.05, -1.8, 5, -10.8])


def test_scale_source_follows_assignment_across_runs_and_ignores_losing_combos(rf_ccdb: Path) -> None:
    session = gluex.GlueX(ccdb=rf_ccdb, rcdb=gluex.DISABLED)
    sample = _data(
        [8, 10, 10, 10, 0, 5],
        runs=[140000, 50685, 50686, 50685, 50685, 50685],
        source=[0, 0, 0, 0, 0, 1],
        energy=[8.5, 8.5, 8.5, 7.5, 9.5, 9.5],
        chi2=[1, 1, 1, 2, 1, 1],
        split=True,
    )
    variations = AccidentalVariations(sample, rf=RFConfig(max_side_bucket=2), session=session)
    # Both assignments reference the very same CCDB constant set.
    shared, other = variations.sources
    assert shared == RFScaleSource(11002, RFScaleRegion.TAGM, 3, 0.3)
    assert other == RFScaleSource(11003, RFScaleRegion.TAGM, 3, 0.3)
    np.testing.assert_allclose(variations.shift(shared, sigma=-2).weights(), [-1.5, -1.2, -1.2, 1])
    np.testing.assert_allclose(variations.shift(other).weights(), [-1.65, -1.5, -1.5, 1])
    np.testing.assert_allclose(variations.shift(shared, sigma=0).weights(), variations.nominal.weights())
    np.testing.assert_allclose(variations.scale_up.weights(), [-1.65, -1.65, -1.65, 1])
    with pytest.raises(ValueError, match='absent'):
        variations.shift(RFScaleSource(11002, RFScaleRegion.TAGH_LOW, 4, 0.4))
    for bad in (np.nan, np.inf, -np.inf):
        with pytest.raises(ValueError, match='sigma must be finite'):
            variations.shift(shared, sigma=bad)


def test_scale_variations_bootstrap_the_same_source_entries(rf_ccdb: Path) -> None:
    session = gluex.GlueX(ccdb=rf_ccdb, rcdb=gluex.DISABLED)
    sample = _data([0, 10, 0, -10], source=[0, 0, 1, 1], energy=[8.5] * 4)
    variations = AccidentalVariations(sample, rf=RFConfig(max_side_bucket=4), session=session)
    shifted = variations.shift(variations.sources[0], sigma=2)
    for seed in range(5):
        central = variations.nominal.bootstrap(seed=seed).weights()
        for view, factor in ((variations.scale_up, 3.3), (variations.scale_down, 2.7), (shifted, 3.6)):
            weights = view.bootstrap(seed=seed).weights()
            np.testing.assert_array_equal(weights[::2], central[::2])
            np.testing.assert_allclose(weights[1::2], -central[::2] * factor / 6)


@pytest.mark.parametrize('streaming', [False, True])
def test_variations_plan_once_and_pass_the_cache_policy_to_laddu(rf_ccdb: Path, *, streaming: bool) -> None:
    session = gluex.GlueX(ccdb=rf_ccdb, rcdb=gluex.DISABLED)
    sample = _data([0, 10, 0], energy=[8.3, 8.5, 8.7])
    reads = 0

    def read(**_):
        nonlocal reads
        reads += 1
        with sample.batches(chunk_size=1 if reads == 1 else 3) as batches:
            yield from batches

    data = laddu.Dataset.from_batches(read, schema=sample.schema, length=3, cache='streaming')
    rf = RFConfig(max_side_bucket=4)
    if streaming:
        variations = AccidentalVariations(data, rf=rf, session=session, cache='streaming')
    else:
        variations = AccidentalVariations(data, rf=rf, session=session)
    shifted = variations.shift(variations.sources[0])
    assert reads == 1
    np.testing.assert_allclose(shifted.weights(), [1, -0.55, 1])
    assert reads == 2

    energy = laddu.scalar('beam_energy_measured')
    slope = laddu.parameter('slope', initial=0.0)
    model = laddu.Model((slope * (energy - 8.5)).exp())
    term = laddu.NLL(model, data=shifted, accepted_mc=sample)
    likelihood = laddu.Likelihood([term], execution=laddu.Execution('cpu', threads=1, mpi=False))
    setup_reads = reads
    assert np.isfinite(likelihood.nll([0.0]))
    assert np.isfinite(likelihood.nll([0.1]))
    assert reads == setup_reads + (2 if streaming else 0)


@pytest.mark.parametrize('method', list(AccidentalMethod))
def test_no_surviving_sidebands_have_no_sources(rf_ccdb: Path, method: AccidentalMethod) -> None:
    session = gluex.GlueX(ccdb=rf_ccdb, rcdb=gluex.DISABLED)
    variations = AccidentalVariations(_data([5, -5]), rf=RFConfig(max_side_bucket=4), method=method, session=session)
    assert not variations.sources
    for view in (variations.nominal, variations.scale_up, variations.scale_down):
        assert len(view) == 0


def test_scale_error_validation_is_opt_in(rf_ccdb: Path) -> None:
    with sqlite3.connect(rf_ccdb) as connection:
        connection.execute("UPDATE constantSets SET vault = '2|3|4|9|8|0.2|-0.3|0.4' WHERE id = 11002")
    session = gluex.GlueX(ccdb=rf_ccdb, rcdb=gluex.DISABLED)
    sample = _data([10], energy=[8.5])
    rf = RFConfig(max_side_bucket=4)
    np.testing.assert_allclose(subtract_accidentals(sample, rf=rf, session=session).weights(), [-0.5])
    with pytest.raises(ValueError, match='MICROSCOPE_FACTOR_ERR'):
        AccidentalVariations(sample, rf=rf, session=session)


def test_explicit_unity_scale_and_timing_diagnostic() -> None:
    sample = _data([0, -8, 8])
    first = next(iter(sample.batches())).scalars
    delay = rf_delay_ns(
        first['beam_time_measured'], first['rf_time_measured'], first['beam_z_measured'], first['target_center_z']
    )
    np.testing.assert_allclose(delay, [0, -8, 8], atol=1e-14)
    rf = RFConfig(max_side_bucket=4, period_ns=4, calibrated=False)
    variations = AccidentalVariations(sample, rf=rf)
    assert variations.sources == ()
    for view in (variations.nominal, variations.scale_up, variations.scale_down):
        np.testing.assert_allclose(view.weights(), [1, -1 / 6, -1 / 6])


def test_missing_period_or_identity_is_explicit() -> None:
    no_ccdb = gluex.GlueX(ccdb=gluex.DISABLED, rcdb=gluex.DISABLED)
    rf = RFConfig(max_side_bucket=4)
    with pytest.raises(ValueError, match='period_ns'):
        subtract_accidentals(_data([0]), rf=rf, session=no_ccdb)
    missing = laddu.Dataset.from_arrays(p4s={}, scalars={}, weights=[1])
    with pytest.raises(ValueError, match='exact integer source_entry'):
        subtract_accidentals(missing, rf=rf, session=no_ccdb)
