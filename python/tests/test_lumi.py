"""Canonical luminosity through the root GlueX workflow."""

from __future__ import annotations

import math
import shutil
import sqlite3
from typing import TYPE_CHECKING

import gluex
import laddu
import pytest
from gluex import RESTVersionSelection, RunPeriod

if TYPE_CHECKING:
    from pathlib import Path

TAGGED_FLUX = 690_176_020.9265559
TAGGED_LUMINOSITY = 0.0008695639199135528


def test_root_luminosity_workflow_retains_run_and_procedure_evidence() -> None:
    gx = gluex.open()
    runs = gx.runs.select(50685).collect()
    reconstruction = gluex.ReconstructionSelection.periods(
        {RunPeriod.RP2018_08: RESTVersionSelection.version(RunPeriod.RP2018_08, 2)}
    )
    query = gx.workflows.luminosity(runs, reconstruction=reconstruction, edges=[8.0, 8.5, 9.0])
    assert 'lazy=True' in repr(query)
    result = query.compute()

    assert result.histograms.tagged_flux.counts[1] == pytest.approx(TAGGED_FLUX)
    assert result.histograms.tagged_luminosity.counts[1] == pytest.approx(TAGGED_LUMINOSITY)
    density_shift = TAGGED_LUMINOSITY * 0.35 / 70.92
    assert result.target_density_shifts == {10008: pytest.approx([0, density_shift])}
    assert result.histograms.tagged_luminosity.errors[1] == pytest.approx(
        math.hypot(result.counting_errors[1], density_shift)
    )
    assert result.report.selected_runs == (50685,)
    assert result.report.used_runs == (50685,)
    assert result.report.excluded_runs == ()
    assert result.report.complete
    assert result.provenance.procedure_version == 'gluex-luminosity-v3'
    assert result.provenance.procedure_status == 'canonical'
    assert any('pair production' in reference for reference in result.provenance.references)
    assert any('target length' in assumption for assumption in result.provenance.assumptions)
    assert any('/PHOTON_BEAM/coherent_energy' in reference for reference in result.provenance.references)
    assert any('REST' in gap for gap in result.provenance.validation_gaps)
    assert any('72436' in exception for exception in result.provenance.exceptions)
    assert result.provenance.missing_policy == 'strict'
    assert result.provenance.runs.source == str(runs.provenance.source)
    assert result.provenance.coherent_peak is False
    assert result.provenance.polarized is False
    assert result.provenance.rcdb_source
    assert result.provenance.ccdb_source
    assert 'periods' in repr(result.provenance.requested_reconstruction)
    assert result.provenance.calibration_default_as_of.tzinfo is not None
    assert result.provenance.resolved_reconstruction['F18'][0] == 'default'


def test_laddu_luminosity_integrates_whole_bins_with_shared_density() -> None:
    gx = gluex.open()
    runs = gx.runs.select(50685).collect()
    result = gx.luminosity(runs, reconstruction=RunPeriod('f18').rest(2), edges=[8.0, 8.5, 8.94, 9.0]).compute()

    exposure = result.to_laddu(energy_range=(8.5, math.nextafter(9.0, 0.0)), source_id=42)
    assert isinstance(exposure, laddu.Luminosity)
    assert exposure.unit == laddu.AreaUnit.PICOBARN
    assert exposure.source_id == 42
    assert exposure.value == pytest.approx(TAGGED_LUMINOSITY)
    counting = math.hypot(*result.counting_errors[1:])
    density = TAGGED_LUMINOSITY * 0.35 / 70.92
    assert exposure.relative_uncertainty == pytest.approx(math.hypot(counting, density) / TAGGED_LUMINOSITY)
    first = result.to_laddu(energy_range=(8.5, 9.0))
    second = result.to_laddu(energy_range=(8.5, 9.0))
    assert first.source_id is not None
    assert second.source_id is not None
    assert first.source_id != second.source_id

    with pytest.raises(ValueError, match='must align with a histogram bin edge'):
        result.to_laddu(energy_range=(8.6, 9.0))
    with pytest.raises(ValueError, match='must have finite, increasing bounds'):
        result.to_laddu(energy_range=(9.0, 8.5))
    with pytest.raises(ValueError, match='luminosity must be finite and positive'):
        result.to_laddu(energy_range=(8.0, 8.5))


def test_run_plan_uses_calibrated_per_run_spectra() -> None:
    gx = gluex.open()
    reconstruction = RunPeriod('f18').rest(2)
    edges = [8.0, 8.5, 8.94, 9.0]
    runs = gx.runs.select([50685, 50697]).collect()
    query = gx.luminosity(runs, reconstruction=reconstruction, edges=edges)
    plan = gluex.generation.RunPlan(query, events=100, seed=42)

    assert [entry.run_number for entry in plan.runs] == [50685, 50697]
    assert sum(entry.events for entry in plan.runs) == 100
    assert plan.provenance is not None
    assert plan.report is not None
    assert plan.provenance.resolved_reconstruction['F18'][0] == 'default'
    assert plan.report.used_runs == (50685, 50697)
    for entry in plan.runs:
        single_run = gx.runs.select(entry.run_number).collect()
        result = gx.luminosity(single_run, reconstruction=reconstruction, edges=edges).compute()
        spectrum = result.histograms.tagged_flux
        assert entry.flux_source_run == entry.run_number
        assert entry.beam_spectrum.counts == pytest.approx(spectrum.counts)
        assert entry.integrated_flux == pytest.approx(sum(spectrum.counts))


def test_concise_workflow_navigation_matches_explicit_path() -> None:
    gx = gluex.open()
    runs = gx.runs.select(50685).collect()
    reconstruction = gluex.ReconstructionSelection.periods({'F18': 2})

    concise = gx.luminosity(runs, reconstruction=reconstruction, edges=[8.0, 8.5, 9.0]).compute()
    explicit = gx.workflows.luminosity(runs, reconstruction=reconstruction, edges=[8.0, 8.5, 9.0]).compute()
    assert concise.histograms.tagged_flux.counts == explicit.histograms.tagged_flux.counts
    assert type(concise) is type(explicit)
    assert repr(concise.provenance) == repr(explicit.provenance)
    assert 'luminosity=available' in repr(gx.workflows)
    assert 'future' in repr(gx.operations)
    assert 'conversion' in repr(gx.operations)
    with pytest.raises(AttributeError):
        gx.luminosity(runs, reconstruction=reconstruction, edges=[8.0, 9.0]).collect()  # ty: ignore[missing-attribute]


def test_four_period_reconstruction_mapping_preserves_rest_variations() -> None:
    selection = gluex.ReconstructionSelection.periods(
        gluex.RunPeriod('s17').rest(5),
        gluex.RunPeriod('s18').rest(2),
        gluex.RunPeriod('f18').rest(2),
        gluex.RunPeriod('s20').rest(1),
    )

    assert selection.resolve('S17') == ('recon_2017_01_ver05', '2025-11-26T13:41:24+00:00')
    assert selection.resolve('S18')[0] == 'default'
    assert selection.resolve('F18')[0] == 'default'
    assert selection.resolve('S20')[0] == 'default'


def test_single_period_rest_selection_is_accepted_directly_by_luminosity() -> None:
    gx = gluex.open()
    period = gluex.RunPeriod('f18')
    runs = gx.runs.select(50685).collect()

    result = gx.luminosity(runs, reconstruction=period.rest(2), edges=[8.0, 9.0]).compute()

    assert result.provenance.resolved_reconstruction['F18'][0] == 'default'


def test_workflow_settings_are_keyword_only() -> None:
    gx = gluex.open()
    runs = gx.runs.select(50685).collect()
    reconstruction = gluex.ReconstructionSelection.latest()

    with pytest.raises(TypeError):
        gx.workflows.luminosity(runs, reconstruction, [8.0, 9.0])  # ty: ignore[missing-argument, too-many-positional-arguments]
    query = gx.workflows.luminosity(runs, reconstruction=reconstruction, edges=[8.0, 9.0])
    with pytest.raises(TypeError):
        query.coherent_peak(True)  # ty: ignore[too-many-positional-arguments]  # noqa: FBT003
    with pytest.raises(TypeError):
        query.polarized(True)  # ty: ignore[too-many-positional-arguments]  # noqa: FBT003
    with pytest.raises(TypeError):
        query.fallback_to(50685)  # ty: ignore[missing-argument, too-many-positional-arguments]
    with pytest.raises(TypeError):
        query.timeout(1.0)  # ty: ignore[missing-argument, too-many-positional-arguments]


def test_coherent_peak_reference_case_records_the_selection() -> None:
    gx = gluex.open()
    runs = gx.runs.select(50685).collect()
    reconstruction = gluex.ReconstructionSelection.periods(
        {RunPeriod.RP2018_08: RESTVersionSelection.version(RunPeriod.RP2018_08, 2)}
    )

    result = (
        gx.workflows.luminosity(runs, reconstruction=reconstruction, edges=[8.0, 8.5, 9.0]).coherent_peak().compute()
    )

    assert result.histograms.tagged_flux.counts == [0.0, 0.0]
    assert result.histograms.tagged_luminosity.counts == [0.0, 0.0]
    assert result.provenance.coherent_peak is True


def test_explicit_fallback_substitutes_and_reports_selected_run(
    tmp_path: Path, rcdb_path: Path, ccdb_path: Path
) -> None:
    rcdb = shutil.copy2(rcdb_path, tmp_path / 'rcdb.sqlite')
    ccdb = shutil.copy2(ccdb_path, tmp_path / 'ccdb.sqlite')
    with sqlite3.connect(ccdb) as connection:
        connection.execute('UPDATE runRanges SET runMax = 50685 WHERE id = 2')
    with sqlite3.connect(rcdb) as connection:
        connection.execute('INSERT INTO runs(number) VALUES (50680)')
    gx = gluex.open(rcdb=str(rcdb), ccdb=str(ccdb))
    runs = gx.runs.select(50680).collect()
    reconstruction = gluex.ReconstructionSelection.periods(
        {RunPeriod.RP2018_08: RESTVersionSelection.version(RunPeriod.RP2018_08, 2)}
    )

    query = gx.workflows.luminosity(runs, reconstruction=reconstruction, edges=[8.0, 8.5, 9.0]).fallback_to(run=50685)
    result = query.compute()

    assert result.report.selected_runs == (50680,)
    assert result.report.used_runs == (50680,)
    assert result.report.substitutions == ((50680, 50685),)
    assert result.histograms.tagged_flux.counts[1] == pytest.approx(TAGGED_FLUX)
    assert result.provenance.missing_policy == 'fallback'

    plan = gluex.generation.RunPlan(query, events={50680: 8})
    (entry,) = plan.runs
    assert (entry.run_number, entry.flux_source_run, entry.events) == (50680, 50685, 8)
    assert entry.beam_spectrum.counts == pytest.approx(result.histograms.tagged_flux.counts)
    assert plan.report is not None
    assert plan.report.substitutions == ((50680, 50685),)


def test_missing_policies_never_hide_incompatible_calibration_schemas(
    tmp_path: Path, rcdb_path: Path, ccdb_path: Path
) -> None:
    rcdb = shutil.copy2(rcdb_path, tmp_path / 'rcdb.sqlite')
    ccdb = shutil.copy2(ccdb_path, tmp_path / 'ccdb.sqlite')
    with sqlite3.connect(ccdb) as connection:
        connection.execute("UPDATE columns SET columnType = 'string' WHERE id = 1012")
    gx = gluex.open(rcdb=str(rcdb), ccdb=str(ccdb))
    runs = gx.runs.select(50685).collect()
    reconstruction = gluex.ReconstructionSelection.periods(
        {RunPeriod.RP2018_08: RESTVersionSelection.version(RunPeriod.RP2018_08, 2)}
    )
    query = gx.workflows.luminosity(runs, reconstruction=reconstruction, edges=[8.0, 8.5, 9.0])

    with pytest.raises(RuntimeError, match='expected a double'):
        query.report_missing().compute()
    with pytest.raises(RuntimeError, match='expected a double'):
        query.fallback_to(run=50697).compute()


def test_session_cache_controls_are_bounded_and_inspectable() -> None:
    gx = gluex.open()
    assert gx.cache_info.calibration_payload_capacity == 128
    gx.set_calibration_payload_cache_capacity(0)
    assert gx.cache_info.calibration_payload_capacity == 1
    gx.clear_caches()
    assert gx.cache_info.ccdb_metadata_entries == 0
