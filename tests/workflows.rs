#![allow(missing_docs)]

use approx::{assert_abs_diff_eq, assert_relative_eq};
use chrono::{Duration, Utc};
use gluex_rs::{
    CancellationToken, GlueX, RESTVersionSelection, ReconstructionSelection, RunNumber, RunPeriod,
    RunSelection, SourceConfig, WorkflowError,
    lumi::{
        AVOGADRO_CONSTANT, BERILLIUM_RADIATION_LENGTH_METERS, FluxHistograms, TARGET_LENGTH_CM,
    },
};
use laddu::prelude::AreaUnit;
use std::time::Duration as StdDuration;

#[path = "fixtures/rust.rs"]
mod fixtures;

const TAGGED_FLUX: f64 = 690_176_020.926_555_9;
const TAGGED_LUMINOSITY: f64 = 0.000_869_563_919_913_552_8;

fn worked_fixture_tagged_flux() -> f64 {
    // Independent worked reference from the fixture's recorded inputs:
    // E = endpoint * (scaled_low + scaled_high) / 2,
    // A(E) = p0 * (1 - 2*p1/E) in this energy region, and
    // flux = tagged_count * (live/total) * 9 / (7*radiation_lengths) / A(E).
    let endpoint = 11.630_002_5;
    let (p0, p1) = (0.798_871, 3.124_48);
    let acceptance = |energy: f64| p0 * (1.0 - 2.0 * p1 / energy);
    let scale = (0.962_48 / 0.968_2) * 9.0 / (7.0 * (75e-6 / BERILLIUM_RADIATION_LENGTH_METERS));
    let microscope_energy = endpoint * (0.765_084_300_13 + 0.765_866_632_806) / 2.0;
    let hodoscope_energy = endpoint * (0.770_565 + 0.772_153) / 2.0;
    1_905.67 * scale / acceptance(microscope_energy)
        + 25_885.5 * scale / acceptance(hodoscope_energy)
}

fn reconstruction() -> ReconstructionSelection {
    ReconstructionSelection::periods([(
        RunPeriod::RP2018_08,
        RESTVersionSelection::try_new(RunPeriod::RP2018_08, 2).unwrap(),
    )])
}

fn fall_2019_reconstruction() -> ReconstructionSelection {
    ReconstructionSelection::periods([(
        RunPeriod::RP2019_11,
        RESTVersionSelection::try_new(RunPeriod::RP2019_11, 1).unwrap(),
    )])
}

#[test]
fn root_workflow_uses_the_supplied_run_set_without_hidden_approval() {
    assert_relative_eq!(worked_fixture_tagged_flux(), TAGGED_FLUX);
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    rusqlite::Connection::open(rcdb.path())
        .unwrap()
        .execute(
            "UPDATE conditions SET int_value = 0 WHERE run_number = 50685 AND condition_type_id = 13",
            [],
        )
        .unwrap();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let runs = gx
        .runs(RunSelection::runs([50_685]))
        .unwrap()
        .collect()
        .unwrap();

    let result = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
        .collect()
        .unwrap();

    assert_relative_eq!(result.histograms().tagged_flux.counts()[1], TAGGED_FLUX);
    assert_relative_eq!(
        result.histograms().tagged_luminosity.counts()[1],
        TAGGED_LUMINOSITY
    );
    assert_eq!(result.report().selected_runs(), &[50_685]);
    assert_eq!(result.report().used_runs(), &[50_685]);
    assert_eq!(result.report().excluded_runs(), []);
    assert_eq!(
        result.provenance().procedure_version(),
        "gluex-luminosity-v3"
    );
    assert_eq!(result.provenance().procedure_status(), "canonical");
    assert!(result.provenance().references().iter().any(|reference| {
        reference.contains("RevModPhys.46.815") && reference.contains("pair production")
    }));
    assert!(result.provenance().assumptions().iter().any(|assumption| {
        assumption.contains("target length") && assumption.contains("29.5 cm")
    }));
    assert!(
        result
            .provenance()
            .references()
            .iter()
            .any(|reference| reference.contains("/PHOTON_BEAM/coherent_energy"))
    );
    assert!(
        result
            .provenance()
            .validation_gaps()
            .iter()
            .any(|gap| { gap.contains("REST") && gap.contains("reference") })
    );
    assert!(result.provenance().exceptions().iter().any(|exception| {
        exception.contains("72436") && exception.contains("2021-04-23T00:00:01Z")
    }));
    assert_eq!(result.provenance().resolved_reconstruction().len(), 1);
    assert!(!result.provenance().coherent_peak());
    assert!(!result.provenance().polarized());
    assert_eq!(
        result.provenance().rcdb_source(),
        rcdb.path().to_string_lossy()
    );
    assert_eq!(
        result.provenance().ccdb_source(),
        ccdb.path().to_string_lossy()
    );
    let context = &result.provenance().resolved_reconstruction()[&RunPeriod::RP2018_08];
    assert_eq!(context.variation, "default");
}

#[test]
fn luminosity_uses_the_calibrated_endpoint_to_scale_tagger_energy() {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    rusqlite::Connection::open(ccdb.path())
        .unwrap()
        .execute_batch(
            "INSERT INTO constantSets (id, vault, constantTypeId) VALUES (10009, '10.0', 662);
             INSERT INTO assignments (id, created, variationId, runRangeId, constantSetId)
             VALUES (10009, '2019-01-01 00:00:00', 1, 2, 10009);",
        )
        .unwrap();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let runs = gx
        .runs(RunSelection::runs([50_685]))
        .unwrap()
        .collect()
        .unwrap();

    let result = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [9.0, 10.0, 11.0])
        .collect()
        .unwrap();

    // Independent values from the established plot_flux_ccdb.py procedure for
    // this fixture: TAGM E=9.28475716468 GeV and TAGH E=9.3435925 GeV.
    assert_relative_eq!(
        result.histograms().tagged_flux.counts()[0],
        632_061_337.838_105_6
    );
    assert_abs_diff_eq!(result.histograms().tagged_flux.counts()[1], 0.0);
    assert_relative_eq!(
        result.histograms().tagm_flux.counts()[0],
        43_863_901.505_601_33
    );
    assert_relative_eq!(
        result.histograms().tagh_flux.counts()[0],
        588_197_436.332_504_3
    );
}

const TAGGER_TABLES: [(i64, i64, &str); 4] = [
    (
        592,
        10005,
        "/PHOTON_BEAM/pair_spectrometer/lumi/tagm/tagged",
    ),
    (232, 10003, "/PHOTON_BEAM/microscope/scaled_energy_range"),
    (
        594,
        10006,
        "/PHOTON_BEAM/pair_spectrometer/lumi/tagh/tagged",
    ),
    (231, 10002, "/PHOTON_BEAM/hodoscope/scaled_energy_range"),
];

const TAGGER_VAULTS: [&str; 4] = [
    "1|300|10|2|100|5",
    "1|0.72|0.722|2|0.78|0.782",
    "1|50|3|2|250|8",
    "1|0.725|0.727|2|0.77|0.772",
];

fn tagger_fixture(vaults: [&str; 4]) -> Result<FluxHistograms, WorkflowError> {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    let connection = rusqlite::Connection::open(ccdb.path()).unwrap();
    for ((table, set, _), vault) in TAGGER_TABLES.into_iter().zip(vaults) {
        connection
            .execute("UPDATE typeTables SET nRows = 2 WHERE id = ?", [table])
            .unwrap();
        connection
            .execute(
                "UPDATE constantSets SET vault = ? WHERE id = ?",
                rusqlite::params![vault, set],
            )
            .unwrap();
    }
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let runs = gx
        .runs(RunSelection::runs([50_685]))
        .unwrap()
        .collect()
        .unwrap();
    let result = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0, 9.5])
        .collect()?;
    Ok(result.histograms().clone())
}

#[test]
fn tagged_flux_and_errors_are_invariant_under_tagger_row_order() {
    let expected = tagger_fixture(TAGGER_VAULTS).unwrap();
    let count = |flux, scaled_midpoint| {
        let scale =
            (0.962_48 / 0.968_2) * 9.0 / (7.0 * (75e-6 / BERILLIUM_RADIATION_LENGTH_METERS));
        let energy = 11.630_002_5 * scaled_midpoint;
        let acceptance = 0.798_871 * (1.0 - 2.0 * 3.124_48 / energy);
        flux * scale / acceptance
    };
    assert_relative_eq!(expected.tagm_flux.counts()[0], count(300.0, 0.721));
    assert_relative_eq!(expected.tagh_flux.counts()[0], count(50.0, 0.726));
    assert_relative_eq!(expected.tagm_flux.errors()[0], count(10.0, 0.721));
    assert_relative_eq!(expected.tagh_flux.errors()[0], count(3.0, 0.726));
    for index in 0..expected.tagged_flux.bins() {
        assert_relative_eq!(
            expected.tagged_flux.counts()[index],
            expected.tagm_flux.counts()[index] + expected.tagh_flux.counts()[index],
        );
        assert_relative_eq!(
            expected.tagged_flux.errors()[index],
            expected.tagm_flux.errors()[index].hypot(expected.tagh_flux.errors()[index]),
        );
    }

    for (index, reversed) in [
        "2|100|5|1|300|10",
        "2|0.78|0.782|1|0.72|0.722",
        "2|250|8|1|50|3",
        "2|0.77|0.772|1|0.725|0.727",
    ]
    .into_iter()
    .enumerate()
    {
        let mut vaults = TAGGER_VAULTS;
        vaults[index] = reversed;
        let actual = tagger_fixture(vaults).unwrap();
        for (before, after) in [
            (&expected.tagged_flux, &actual.tagged_flux),
            (&expected.tagm_flux, &actual.tagm_flux),
            (&expected.tagh_flux, &actual.tagh_flux),
            (&expected.tagged_luminosity, &actual.tagged_luminosity),
        ] {
            assert_eq!(before.counts(), after.counts());
            assert_eq!(before.errors(), after.errors());
        }
    }
}

#[test]
fn tagger_calibrations_reject_duplicate_and_unmatched_ids() {
    for (index, replacement, detector, detail) in [
        (0, "1|300|10|1|100|5", "TAGM", "duplicate column ID 1"),
        (
            1,
            "1|0.72|0.722|1|0.78|0.782",
            "TAGM",
            "duplicate column ID 1",
        ),
        (2, "1|50|3|1|250|8", "TAGH", "duplicate counter ID 1"),
        (
            3,
            "1|0.73|0.732|1|0.77|0.772",
            "TAGH",
            "duplicate counter ID 1",
        ),
        (
            1,
            "1|0.72|0.722|3|0.78|0.782",
            "TAGM",
            "tagged flux only [2], scaled energy only [3]",
        ),
        (
            2,
            "1|50|3|3|250|8",
            "TAGH",
            "tagged flux only [3], scaled energy only [2]",
        ),
        (0, "1.5|300|10|2|100|5", "TAGM", "invalid column ID 1.5"),
    ] {
        let mut vaults = TAGGER_VAULTS;
        vaults[index] = replacement;
        let error = tagger_fixture(vaults).unwrap_err().to_string();
        assert!(error.contains(&format!("run 50685 {detector}")), "{error}");
        let first_table = index / 2 * 2;
        assert!(error.contains(TAGGER_TABLES[first_table].2), "{error}");
        assert!(error.contains(TAGGER_TABLES[first_table + 1].2), "{error}");
        assert!(error.contains(detail), "{error}");
    }
}

#[test]
fn fall_2019_override_changes_energy_bin_at_run_72436() {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    rusqlite::Connection::open(rcdb.path())
        .unwrap()
        .execute_batch(
            "INSERT INTO runs (number) VALUES (72435), (72436);
             INSERT INTO conditions
                 (id, text_value, int_value, float_value, bool_value, run_number, condition_type_id)
             VALUES
                 (1001, 'Be 75um', 0, 0, 0, 72435, 33),
                 (1002, 'Be 75um', 0, 0, 0, 72436, 33);",
        )
        .unwrap();
    rusqlite::Connection::open(ccdb.path())
        .unwrap()
        .execute_batch(
            "UPDATE runRanges SET runMax = 72436 WHERE id = 2;
             INSERT INTO runRanges (id, name, runMin, runMax)
             VALUES (4, '2019-11 override boundary', 72436, 72436);
             INSERT INTO constantSets (id, vault, constantTypeId) VALUES
                 (10009, '10.0', 662),
                 (10010, '9.0', 662),
                 (10011, '2|0.76508430013|0.765866632806', 232),
                 (10012, '1|0.76508430013|0.765866632806', 232);
             INSERT INTO assignments (id, created, variationId, runRangeId, constantSetId) VALUES
                 (10009, '2019-01-01 00:00:00', 1, 2, 10009),
                 (10010, '2021-04-23 00:00:00', 1, 4, 10010),
                 (10011, '2020-07-01 00:00:00', 1, 4, 10011),
                 (10012, '2021-04-23 00:00:00', 1, 4, 10012);",
        )
        .unwrap();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let before = gx
        .runs(RunSelection::runs([72_435]))
        .unwrap()
        .collect()
        .unwrap();
    let boundary = gx
        .runs(RunSelection::runs([72_436]))
        .unwrap()
        .collect()
        .unwrap();
    let workflows = gx.workflows();

    let before = workflows
        .luminosity(&before, fall_2019_reconstruction(), [9.0, 9.5, 10.0])
        .collect()
        .unwrap();
    // The boundary run's REST assignment has the wrong TAGM ID. Its override
    // restores the matching ID before the channel join.
    let boundary = workflows
        .luminosity(&boundary, fall_2019_reconstruction(), [9.0, 9.5, 10.0])
        .collect()
        .unwrap();

    assert_relative_eq!(
        before.histograms().tagged_flux.counts()[0],
        632_061_337.838_105_6
    );
    assert_abs_diff_eq!(before.histograms().tagged_flux.counts()[1], 0.0);
    assert_abs_diff_eq!(boundary.histograms().tagged_flux.counts()[0], 0.0);
    assert!(boundary.histograms().tagged_flux.counts()[1] > 0.0);
}

#[test]
fn multi_run_workflow_treats_distinct_density_assignments_as_independent() {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    rusqlite::Connection::open(ccdb.path())
        .unwrap()
        .execute_batch(
            "INSERT INTO runRanges (id, name, runMin, runMax) VALUES (3, 'second run', 50697, 50697);
             INSERT INTO constantSets (id, vault, constantTypeId) VALUES (10009, '141.84|0.70', 706);
             INSERT INTO assignments (id, created, variationId, runRangeId, constantSetId)
             VALUES (10009, '2019-01-01 00:00:00', 1, 3, 10009);",
        )
        .unwrap();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let all = gx
        .runs(RunSelection::runs([50_685, 50_697]))
        .unwrap()
        .collect()
        .unwrap();
    let first = gx
        .runs(RunSelection::runs([50_685]))
        .unwrap()
        .collect()
        .unwrap();
    let second = gx
        .runs(RunSelection::runs([50_697]))
        .unwrap()
        .collect()
        .unwrap();
    let workflows = gx.workflows();
    let edges = [8.0, 8.5, 8.94, 9.0];
    let combined = workflows
        .luminosity(&all, reconstruction(), edges)
        .collect()
        .unwrap();
    let a = workflows
        .luminosity(&first, reconstruction(), edges)
        .collect()
        .unwrap();
    let b = workflows
        .luminosity(&second, reconstruction(), edges)
        .collect()
        .unwrap();

    for bin in 0..combined.histograms().tagged_flux.bins() {
        assert_relative_eq!(
            combined.histograms().tagged_flux.counts()[bin],
            a.histograms().tagged_flux.counts()[bin] + b.histograms().tagged_flux.counts()[bin]
        );
        assert_relative_eq!(
            combined.histograms().tagged_luminosity.counts()[bin],
            a.histograms().tagged_luminosity.counts()[bin]
                + b.histograms().tagged_luminosity.counts()[bin]
        );
        assert_relative_eq!(
            combined.histograms().tagged_luminosity.errors()[bin],
            a.histograms().tagged_luminosity.errors()[bin]
                .hypot(b.histograms().tagged_luminosity.errors()[bin])
        );
        let centers_per_density = 1e-24 * AVOGADRO_CONSTANT * 1e-3 * TARGET_LENGTH_CM;
        assert_relative_eq!(
            a.histograms().tagged_luminosity.counts()[bin],
            a.histograms().tagged_flux.counts()[bin] * 70.92 * centers_per_density / 1e12
        );
        assert_relative_eq!(
            b.histograms().tagged_luminosity.counts()[bin],
            b.histograms().tagged_flux.counts()[bin] * 141.84 * centers_per_density / 1e12
        );
    }
    assert_eq!(combined.target_density_shifts().len(), 2);
    let integrate =
        |result: &gluex_rs::LuminosityResult| result.to_laddu((8.5, 9.0), None).unwrap();
    let (a, b, combined) = (integrate(&a), integrate(&b), integrate(&combined));
    let absolute_error = |exposure: &laddu::prelude::Luminosity| {
        exposure.value() * exposure.relative_uncertainty().unwrap()
    };
    assert_relative_eq!(combined.value(), a.value() + b.value());
    assert_relative_eq!(
        absolute_error(&combined),
        absolute_error(&a).hypot(absolute_error(&b))
    );
}

#[test]
fn shared_density_uncertainty_does_not_average_down_over_runs() {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let runs = gx
        .runs(RunSelection::runs([50_685, 50_697]))
        .unwrap()
        .collect()
        .unwrap();
    let result = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
        .collect()
        .unwrap();

    let histograms = result.histograms();
    let luminosity = histograms.tagged_luminosity.counts()[1];
    let flux = &histograms.tagged_flux;
    let counting_error = luminosity * flux.errors()[1] / flux.counts()[1];
    let density_shift = luminosity * 0.35 / 70.92;
    assert_relative_eq!(luminosity, 2.0 * TAGGED_LUMINOSITY);
    assert_relative_eq!(result.counting_errors()[1], counting_error);
    assert_eq!(result.target_density_shifts().len(), 1);
    assert_relative_eq!(result.target_density_shifts()[&10008][1], density_shift);
    assert_relative_eq!(
        histograms.tagged_luminosity.errors()[1],
        counting_error.hypot(density_shift)
    );
}

#[test]
fn shared_fallback_counting_errors_are_correlated_per_source_and_bin() {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    rusqlite::Connection::open(rcdb.path())
        .unwrap()
        .execute("INSERT INTO runs(number) VALUES (50680), (50681)", [])
        .unwrap();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let query = |numbers: &[RunNumber]| {
        let runs = gx
            .runs(RunSelection::runs(numbers.iter().copied()))
            .unwrap()
            .collect()
            .unwrap();
        gx.workflows()
            .luminosity(&runs, reconstruction(), [8.0, 8.5, 8.94, 9.0])
    };
    let fallback = query(&[50_685]).collect().unwrap();
    let independent = query(&[50_697]).collect().unwrap();
    let result = query(&[50_680, 50_681, 50_685, 50_697])
        .fallback_to(50_685)
        .collect()
        .unwrap();
    assert_eq!(
        result.report().substitutions(),
        &[(50_680, 50_685), (50_681, 50_685)]
    );
    let total = result.histograms();
    let a = fallback.histograms();
    let b = independent.histograms();
    for (sum, source, other) in [
        (&total.tagged_flux, &a.tagged_flux, &b.tagged_flux),
        (&total.tagm_flux, &a.tagm_flux, &b.tagm_flux),
        (&total.tagh_flux, &a.tagh_flux, &b.tagh_flux),
    ] {
        for bin in 0..sum.bins() {
            assert_relative_eq!(
                sum.counts()[bin],
                3.0_f64.mul_add(source.counts()[bin], other.counts()[bin])
            );
            assert_relative_eq!(
                sum.errors()[bin],
                (3.0 * source.errors()[bin]).hypot(other.errors()[bin])
            );
        }
    }
    let expected_counting = [1, 2].map(|bin| {
        (3.0 * fallback.counting_errors()[bin]).hypot(independent.counting_errors()[bin])
    });
    let expected_shifts = [1, 2].map(|bin| {
        3.0_f64.mul_add(
            fallback.target_density_shifts()[&10008][bin],
            independent.target_density_shifts()[&10008][bin],
        )
    });
    for (index, bin) in [1, 2].into_iter().enumerate() {
        assert!(expected_counting[index] > 0.0);
        assert_relative_eq!(result.counting_errors()[bin], expected_counting[index]);
        assert_relative_eq!(
            result.target_density_shifts()[&10008][bin],
            expected_shifts[index]
        );
        assert_relative_eq!(
            total.tagged_luminosity.errors()[bin],
            expected_counting[index].hypot(expected_shifts[index])
        );
    }
    let exposure = result.to_laddu((8.5, 9.0), Some(42)).unwrap();
    let counting = expected_counting[0].hypot(expected_counting[1]);
    let density = expected_shifts.iter().sum();
    assert_relative_eq!(exposure.value(), 4.0 * TAGGED_LUMINOSITY);
    assert_relative_eq!(
        exposure.value() * exposure.relative_uncertainty().unwrap(),
        counting.hypot(density)
    );
    assert_eq!(exposure.unit(), AreaUnit::Picobarn);
    assert_eq!(exposure.source_id(), Some(42));
}

#[test]
fn coherent_peak_reference_case_excludes_fixture_flux_above_the_period_window() {
    let gx = GlueX::open(
        SourceConfig::sqlite(fixtures::rcdb().path()),
        SourceConfig::sqlite(fixtures::ccdb().path()),
    )
    .unwrap();
    let runs = gx
        .runs(RunSelection::runs([50_685]))
        .unwrap()
        .collect()
        .unwrap();

    let result = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
        .with_coherent_peak(true)
        .collect()
        .unwrap();

    // The fixture channels lie above the RP2018-08 coherent window (8.2, 8.8) GeV.
    assert_eq!(result.histograms().tagged_flux.counts(), &[0.0, 0.0]);
    assert_eq!(result.histograms().tagged_luminosity.counts(), &[0.0, 0.0]);
    assert!(result.provenance().coherent_peak());
}

#[test]
fn latest_reconstruction_uses_the_source_opening_timestamp() {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let opened_at = gx.sources().ccdb().unwrap().opened_at();
    let runs = gx
        .runs(RunSelection::runs([50_685]))
        .unwrap()
        .collect()
        .unwrap();

    let result = gx
        .workflows()
        .luminosity(&runs, ReconstructionSelection::latest(), [8.0, 8.5, 9.0])
        .collect()
        .unwrap();

    assert_eq!(
        result.provenance().resolved_reconstruction()[&RunPeriod::RP2018_08].timestamp,
        opened_at
    );
    assert!(matches!(
        result.provenance().requested_reconstruction(),
        ReconstructionSelection::Latest
    ));
}

#[test]
fn luminosity_uses_source_opening_time_for_default_calibrations() {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    let later = Utc::now() + Duration::milliseconds(250);
    rusqlite::Connection::open(ccdb.path())
        .unwrap()
        .execute_batch(&format!(
            "INSERT INTO constantSets (id, vault, constantTypeId) VALUES
                 (10010, '0|0|1|0|2|0|3|0', 596);
             INSERT INTO assignments (id, created, variationId, runRangeId, constantSetId)
             VALUES (10010, '{}', 1, 2, 10010);",
            later.to_rfc3339()
        ))
        .unwrap();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let opened_at = gx.sources().ccdb().unwrap().opened_at();
    assert!(opened_at < later);
    std::thread::sleep(StdDuration::from_millis(300));
    let runs = gx
        .runs(RunSelection::runs([50_685]))
        .unwrap()
        .collect()
        .unwrap();

    let result = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
        .collect()
        .unwrap();

    assert_relative_eq!(result.histograms().tagged_flux.counts()[1], TAGGED_FLUX);
    assert_eq!(result.provenance().calibration_default_as_of(), opened_at);
}

#[test]
fn strict_workflow_rejects_missing_or_zero_livetime() {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    rusqlite::Connection::open(ccdb.path())
        .unwrap()
        .execute(
            "UPDATE constantSets SET vault = '0|0.96248|1|0|2|0|3|0' WHERE id = 10007",
            [],
        )
        .unwrap();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let runs = gx
        .runs(RunSelection::runs([50_685]))
        .unwrap()
        .collect()
        .unwrap();

    let error = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
        .collect()
        .unwrap_err();
    assert!(error.to_string().contains("livetime"));
}

#[test]
fn report_and_fallback_never_hide_incompatible_calibration_schemas() {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    rusqlite::Connection::open(ccdb.path())
        .unwrap()
        .execute(
            "UPDATE columns SET columnType = 'string' WHERE id = 1012",
            [],
        )
        .unwrap();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let runs = gx
        .runs(RunSelection::runs([50_685]))
        .unwrap()
        .collect()
        .unwrap();

    let report_error = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
        .report_missing()
        .collect()
        .unwrap_err();
    assert!(!matches!(
        report_error,
        WorkflowError::Luminosity(gluex_rs::lumi::LuminosityError::MissingRunInput { .. })
    ));

    let fallback_error = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
        .fallback_to(50_697)
        .collect()
        .unwrap_err();
    assert!(!matches!(
        fallback_error,
        WorkflowError::Luminosity(gluex_rs::lumi::LuminosityError::MissingRunInput { .. })
    ));
}

#[test]
fn multi_period_workflow_resolves_each_period_and_reports_missing_runs() {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let runs = gx
        .runs(RunSelection::runs([10_204, 50_685]))
        .unwrap()
        .collect()
        .unwrap();
    let reconstruction = ReconstructionSelection::periods([
        (RunPeriod::RP2016_02, RESTVersionSelection::Current),
        (
            RunPeriod::RP2018_08,
            RESTVersionSelection::try_new(RunPeriod::RP2018_08, 2).unwrap(),
        ),
    ]);

    let result = gx
        .workflows()
        .luminosity(&runs, reconstruction, [8.0, 8.5, 9.0])
        .report_missing()
        .collect()
        .unwrap();

    assert_eq!(result.report().selected_runs(), &[10_204, 50_685]);
    assert_eq!(result.report().used_runs(), &[50_685]);
    assert_eq!(result.report().excluded_runs().len(), 1);
    assert_eq!(result.report().excluded_runs()[0].0, 10_204);
    assert_eq!(result.provenance().resolved_reconstruction().len(), 2);
    assert!(
        result
            .provenance()
            .resolved_reconstruction()
            .contains_key(&RunPeriod::RP2016_02)
    );
    assert!(
        result
            .provenance()
            .resolved_reconstruction()
            .contains_key(&RunPeriod::RP2018_08)
    );
    assert_relative_eq!(result.histograms().tagged_flux.counts()[1], TAGGED_FLUX);
}

#[test]
fn explicit_luminosity_fallback_is_applied_and_reported() {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    rusqlite::Connection::open(ccdb.path())
        .unwrap()
        .execute("UPDATE runRanges SET runMax = 50685 WHERE id = 2", [])
        .unwrap();
    rusqlite::Connection::open(rcdb.path())
        .unwrap()
        .execute("INSERT INTO runs(number) VALUES (50680)", [])
        .unwrap();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    let runs = gx
        .runs(RunSelection::runs([50_680]))
        .unwrap()
        .collect()
        .unwrap();

    let result = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
        .fallback_to(50_685)
        .collect()
        .unwrap();

    assert_eq!(result.report().selected_runs(), &[50_680]);
    assert_eq!(result.report().used_runs(), &[50_680]);
    assert_eq!(result.report().substitutions(), &[(50_680, 50_685)]);
    assert_relative_eq!(result.histograms().tagged_flux.counts()[1], TAGGED_FLUX);
    assert_eq!(result.provenance().missing_policy().as_str(), "fallback");
}

fn polarized_luminosity_fixture() -> (GlueX, fixtures::TestDatabase, fixtures::TestDatabase) {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    rusqlite::Connection::open(rcdb.path())
        .unwrap()
        .execute_batch(
            "INSERT INTO condition_types (id, name, value_type)
             VALUES (100, 'polarization_angle', 'float');
             INSERT INTO runs (number) VALUES (50686), (50690), (50691);
             INSERT INTO conditions
                 (id, text_value, int_value, float_value, bool_value, run_number, condition_type_id)
             VALUES
                 (1001, '', 0, -1, 0, 10204, 100),
                 (1002, '', 0, 0, 0, 50685, 100),
                 (1003, '', 0, 90, 0, 50686, 100),
                 (1004, 'Be 75um', 0, 0, 0, 50686, 33),
                 (1005, '', 0, 45, 0, 50690, 100),
                 (1006, 'Be 75um', 0, 0, 0, 50691, 33),
                 (1007, '', 0, -1, 0, 50697, 100);",
        )
        .unwrap();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    (gx, rcdb, ccdb)
}

#[test]
fn polarized_luminosity_filters_noncoherent_runs_under_every_policy() {
    let (gx, _rcdb, _ccdb) = polarized_luminosity_fixture();
    let runs = gx
        .runs(RunSelection::runs([10_204, 50_685, 50_697]))
        .unwrap()
        .collect()
        .unwrap();
    let workflows = gx.workflows();
    let query = workflows
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
        .with_polarized(true);
    for request in [
        query.clone(),
        query.report_missing(),
        query.fallback_to(50_686),
    ] {
        let result = request.collect().unwrap();
        assert_eq!(result.report().selected_runs(), &[10_204, 50_685, 50_697]);
        assert_eq!(result.report().used_runs(), &[50_685]);
        assert_eq!(result.report().excluded_runs().len(), 2);
        for ((run, reason), expected) in
            result.report().excluded_runs().iter().zip([10_204, 50_697])
        {
            assert_eq!(*run, expected);
            assert!(reason.contains("noncoherent beam"), "{reason}");
        }
        assert_eq!(result.report().substitutions(), []);
        assert!(result.report().complete());
        assert_relative_eq!(result.histograms().tagged_flux.counts()[1], TAGGED_FLUX);
    }

    let filtered = gx
        .runs(RunSelection::runs([10_204]))
        .unwrap()
        .collect()
        .unwrap();
    let result = workflows
        .luminosity(&filtered, reconstruction(), [8.0, 9.0])
        .with_polarized(true)
        .fallback_to(50_691)
        .collect()
        .unwrap();
    assert_eq!(result.report().used_runs(), &[] as &[gluex_rs::RunNumber]);
    assert_eq!(result.report().excluded_runs()[0].0, 10_204);
    assert_eq!(result.report().substitutions(), []);
    assert!(result.provenance().resolved_reconstruction().is_empty());
    assert_abs_diff_eq!(result.histograms().tagged_flux.counts()[0], 0.0);
}

#[test]
fn polarized_luminosity_reports_missing_angles_separately() {
    let (gx, _rcdb, _ccdb) = polarized_luminosity_fixture();
    let runs = gx
        .runs(RunSelection::runs([50_685, 50_691, 50_697]))
        .unwrap()
        .collect()
        .unwrap();
    let query = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
        .with_polarized(true);
    for request in [query.clone(), query.fallback_to(50_686)] {
        let error = request.collect().unwrap_err().to_string();
        assert!(error.contains("polarization_angle"), "{error}");
        assert!(error.contains("50691"), "{error}");
    }
    let report = query.report_missing().collect().unwrap();
    let excluded = report.report().excluded_runs();
    assert_eq!(report.report().used_runs(), &[50_685]);
    assert_eq!(excluded.len(), 2);
    assert_eq!(excluded[0].0, 50_691);
    assert!(excluded[0].1.contains("polarization_angle"));
    assert_eq!(excluded[1].0, 50_697);
    assert!(excluded[1].1.contains("noncoherent beam"));
}

#[test]
fn polarized_luminosity_requires_coherent_runs_on_both_sides_of_a_fallback() {
    let (gx, _rcdb, _ccdb) = polarized_luminosity_fixture();
    let runs = gx
        .runs(RunSelection::runs([50_685, 50_690, 50_697]))
        .unwrap()
        .collect()
        .unwrap();
    let query = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
        .with_polarized(true);
    let error = query.collect().unwrap_err().to_string();
    assert!(error.contains("polarimeter converter"), "{error}");
    assert!(error.contains("50690"), "{error}");

    let result = query.fallback_to(50_686).collect().unwrap();
    assert_eq!(result.report().used_runs(), &[50_685, 50_690]);
    assert_eq!(result.report().substitutions(), &[(50_690, 50_686)]);
    assert_eq!(result.report().excluded_runs().len(), 1);
    assert_eq!(result.report().excluded_runs()[0].0, 50_697);
    assert_relative_eq!(
        result.histograms().tagged_flux.counts()[1],
        2.0 * TAGGED_FLUX
    );

    for (fallback, reason) in [
        (50_697, "fallback run is noncoherent"),
        (50_691, "polarization_angle"),
    ] {
        let error = query
            .fallback_to(fallback)
            .collect()
            .unwrap_err()
            .to_string();
        assert!(error.contains(reason), "{error}");
        assert!(error.contains(&fallback.to_string()), "{error}");
    }
}

#[test]
fn workflow_cancellation_and_cache_controls_leave_the_session_reusable() {
    let rcdb = fixtures::rcdb();
    let ccdb = fixtures::ccdb();
    let gx = GlueX::open(
        SourceConfig::sqlite(rcdb.path()),
        SourceConfig::sqlite(ccdb.path()),
    )
    .unwrap();
    assert_eq!(gx.cache_info().calibration_payload_capacity(), 128);
    gx.set_calibration_payload_cache_capacity(0);
    assert_eq!(gx.cache_info().calibration_payload_capacity(), 1);

    let runs = gx
        .runs(RunSelection::runs([50_685]))
        .unwrap()
        .collect()
        .unwrap();
    let token = CancellationToken::new();
    token.cancel();
    let error = gx
        .workflows()
        .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
        .with_cancellation(token)
        .collect()
        .unwrap_err();
    assert!(matches!(error, WorkflowError::Cancelled));

    gx.clear_caches();
    assert_eq!(gx.cache_info().ccdb_metadata_entries(), 0);
    assert!(
        gx.workflows()
            .luminosity(&runs, reconstruction(), [8.0, 8.5, 9.0])
            .collect()
            .is_ok()
    );
}
