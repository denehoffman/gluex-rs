"""Verify RF grouping, calibration, and signed weight accounting."""

from __future__ import annotations

import shutil
import sqlite3
from typing import TYPE_CHECKING

import gluex
import laddu
import numpy as np
import pytest
from gluex.selection import AccidentalMethod, RFConfig, subtract_accidentals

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
        data, rf=RFConfig(period_ns=4, calibrated=False), return_provenance=True,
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


def test_ccdb_uses_run_period_and_measured_energy_with_unity_fallback(ccdb_path: Path, tmp_path: Path) -> None:
    snapshot = tmp_path / "rf.sqlite"
    shutil.copyfile(ccdb_path, snapshot)
    with sqlite3.connect(snapshot) as connection:
        connection.executescript("""
            INSERT INTO directories (id, name, parentId) VALUES (110, 'RF', 29), (111, 'ANALYSIS', 0);
            INSERT INTO typeTables (id, directoryId, name, nColumns) VALUES
                (220, 110, 'beam_period', 1), (221, 111, 'accidental_scaling_factor', 5);
            INSERT INTO columns (id, name, typeId, columnType, "order") VALUES
                (1200, 'beam_period', 220, 'double', 0),
                (1201, 'HODOSCOPE_HI_FACTOR', 221, 'double', 0),
                (1202, 'MICROSCOPE_FACTOR', 221, 'double', 1),
                (1203, 'HODOSCOPE_LO_FACTOR', 221, 'double', 2),
                (1204, 'MICROSCOPE_ENERGY_HI', 221, 'double', 3),
                (1205, 'MICROSCOPE_ENERGY_LO', 221, 'double', 4);
            INSERT INTO constantSets (id, vault, constantTypeId) VALUES
                (11000, '4', 220), (11001, '5', 220), (11002, '2|3|4|9|8', 221);
            INSERT INTO assignments (id, created, variationId, runRangeId, constantSetId) VALUES
                (11000, '2020-01-01 00:00:00', 1, 1, 11000),
                (11001, '2020-02-01 00:00:00', 1, 2, 11001),
                (11002, '2020-02-01 00:00:00', 1, 2, 11002);
        """)
    session = gluex.GlueX(ccdb=snapshot, rcdb=gluex.DISABLED)
    data = _data(
        [8, 10, 10, 10, 0, 5],
        runs=[50684, 50685, 50685, 50685, 50685, 50685],
        energy=[8.5, 9.01, 9.0, 8.0, np.nan, np.nan],
        split=True,
    )
    weighted, report = subtract_accidentals(data, session=session, return_provenance=True)
    np.testing.assert_array_equal(weighted.column("combo_index"), [0, 1, 2, 3, 4])
    np.testing.assert_allclose(weighted.weights(), np.array([-1, -2, -3, -4, 6]) / 6)
    assert report.ccdb_source == str(snapshot)
    old, new = report.runs
    assert old.uses_unity_scale
    assert old.period_ns == 4
    assert new.period_ns == 5
    assert new.period_assignment is not None
    assert new.period_assignment.assignment_id == 11001
    assert new.scale_assignment is not None
    assert new.scale_assignment.assignment_id == 11002


def test_missing_period_or_identity_is_explicit() -> None:
    no_ccdb = gluex.GlueX(ccdb=gluex.DISABLED, rcdb=gluex.DISABLED)
    with pytest.raises(ValueError, match=r"RFConfig\(period_ns"):
        subtract_accidentals(_data([0]), session=no_ccdb)
    missing = laddu.Dataset.from_arrays(p4s={}, scalars={}, weights=[1])
    with pytest.raises(ValueError, match="exact integer source_entry"):
        subtract_accidentals(missing, session=no_ccdb)
