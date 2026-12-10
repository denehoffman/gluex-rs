//! Recover an injected cross section from two runs with an energy-dependent toy acceptance.

use std::{collections::BTreeMap, sync::Arc};

use fastrand::Rng;
use gluex_rs::{
    Histogram, RunNumber,
    generation::{GeneratedRun, RunAllocation, RunPlan, RunPlanOptions, config::GenerationConfig},
};
use laddu::prelude::{
    AreaUnit, CompiledModel, CrossSection, Dataset, EventBatch, Expr, ExtendedNllTerm, Likelihood,
    Luminosity, Schema, parameter,
};

// Reuse the writer's HDDM schema for the example's readback.
#[allow(dead_code, missing_docs)]
#[path = "../src/generation/hddm_s.rs"]
mod hddm_s;

const RUN_EXPOSURES: [(RunNumber, u32); 2] = [(90_001, 40), (90_002, 60)];
const TRUE_CROSS_SECTION_PB: u32 = 50;
const MC_EVENTS_PER_RUN: usize = 10_000;
const MAX_PULL: f64 = 4.0;

type ExampleResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn beam_energies(run_number: RunNumber, output: &GeneratedRun) -> ExampleResult<Vec<f64>> {
    let mut reader = hddm_s::open(&output.path)?;
    let mut energies = Vec::new();
    while let Some(record) = reader.read_record::<hddm_s::Hddm>()? {
        for event in record
            .physics_event
            .ok_or("HDDM record has no physics events")?
        {
            if RunNumber::from(event.run_no) != run_number {
                return Err(format!(
                    "unexpected run number {} in {}",
                    event.run_no,
                    output.path.display()
                )
                .into());
            }
            let beam = event
                .reaction
                .as_deref()
                .and_then(|reactions| reactions.first())
                .and_then(|reaction| reaction.beam.as_ref())
                .ok_or("HDDM event has no beam")?;
            let momentum = beam.momentum.as_ref().ok_or("HDDM beam has no momentum")?;
            energies.push(f64::from(momentum.e));
        }
    }
    if energies.len() != output.report.produced {
        return Err(format!(
            "read {} of {} generated events for run {run_number}",
            energies.len(),
            output.report.produced
        )
        .into());
    }
    Ok(energies)
}

fn apply_acceptance(energies: &[f64], rng: &mut Rng) -> Vec<f64> {
    energies
        .iter()
        .copied()
        .filter(|&energy| {
            let fraction = ((energy - 8.2) / 0.6).clamp(0.0, 1.0);
            rng.f64() < 0.5f64.mul_add(fraction, 0.15)
        })
        .collect()
}

fn dataset(energies: Vec<f64>) -> ExampleResult<Dataset> {
    let schema = Arc::new(Schema::new(
        std::iter::empty::<&str>(),
        ["beam_energy"],
        false,
    )?);
    let batch = EventBatch::new(schema, Vec::new(), vec![energies.into()], None)?;
    Ok(Dataset::from_batches(vec![batch])?)
}

fn main() -> ExampleResult<()> {
    let config = GenerationConfig::from_json(include_str!("generation/piplus-neutron.json"))?;
    let [(first_run, first_exposure), (second_run, second_exposure)] = RUN_EXPOSURES;
    let edges = vec![8.2, 8.5, 8.8];
    // These toy flux integrals are proportional to the two exposures.
    let flux = BTreeMap::from([
        (
            first_run,
            Histogram::new(vec![f64::from(first_exposure), 0.0], edges.clone())?,
        ),
        (
            second_run,
            Histogram::new(vec![0.0, f64::from(second_exposure)], edges)?,
        ),
    ]);
    let total_exposure = first_exposure + second_exposure;
    let injected_events = usize::try_from(TRUE_CROSS_SECTION_PB * total_exposure)?;
    let data_plan = RunPlan::new(flux.clone(), RunAllocation::ByFlux(injected_events), 42)?;
    let mc_counts = RUN_EXPOSURES
        .into_iter()
        .map(|(run, _)| (run, MC_EVENTS_PER_RUN))
        .collect();
    let mc_plan = RunPlan::new(flux, RunAllocation::Explicit(mc_counts), 43)?;

    let work = tempfile::tempdir()?;
    let options = RunPlanOptions {
        max_proposals: Some(1_000_000),
        ..RunPlanOptions::default()
    };
    let data = data_plan.run(&config, work.path().join("data"), &options)?;
    let mc = mc_plan.run(&config, work.path().join("mc"), &options)?;
    let mut data_acceptance_rng = Rng::with_seed(44);
    let mut mc_acceptance_rng = Rng::with_seed(45);
    let model = CompiledModel::from_expr(&Expr::from(parameter!("rate", initial: 1.0)))?;
    let mut cross_sections = Vec::new();
    let mut yield_variance = 0.0;

    println!("Injected cross section = {TRUE_CROSS_SECTION_PB} pb");
    println!(
        "    Run    selected data    accepted / generated MC      efficiency    cross section (pb)"
    );
    for (run, exposure) in RUN_EXPOSURES {
        let data_energies = beam_energies(run, &data[&run])?;
        let injected = usize::try_from(TRUE_CROSS_SECTION_PB * exposure)?;
        if data_energies.len() != injected {
            return Err(format!(
                "run {run} has {} injected events, expected {injected}",
                data_energies.len()
            )
            .into());
        }
        let generated = beam_energies(run, &mc[&run])?;
        let observed = apply_acceptance(&data_energies, &mut data_acceptance_rng);
        let accepted = apply_acceptance(&generated, &mut mc_acceptance_rng);
        let n_data = f64::from(u32::try_from(observed.len())?);
        let n_accepted = f64::from(u32::try_from(accepted.len())?);
        let n_generated = f64::from(u32::try_from(generated.len())?);
        let efficiency = n_accepted / n_generated;
        if n_data == 0.0 || !(0.0 < efficiency && efficiency < 1.0) {
            return Err(format!("insufficient acceptance statistics for run {run}").into());
        }

        // For a constant intensity the extended-likelihood maximum is analytic.
        let fitted_rate = n_data / n_accepted;
        let term =
            ExtendedNllTerm::new("signal", &model, &dataset(observed)?, &dataset(accepted)?)?;
        let likelihood = Arc::new(Likelihood::new([term])?);
        let exposure = Luminosity::new(f64::from(exposure), AreaUnit::Picobarn)?;
        let section = likelihood.cross_section(
            "signal",
            dataset(generated)?,
            exposure,
            vec![fitted_rate],
            None,
        )?;
        println!(
            "{run:7} {n_data:16.0} {n_accepted:13.0} / {n_generated:<12.0} {efficiency:10.3} {:17.3}",
            section.total().value()
        );
        cross_sections.push(section);

        // Propagate independent binomial data selection and MC efficiency errors.
        let data_variance = n_data * (1.0 - efficiency);
        let efficiency_variance = efficiency * (1.0 - efficiency) / n_generated;
        let yield_slope = n_data / efficiency.powi(2);
        yield_variance += yield_slope
            .powi(2)
            .mul_add(efficiency_variance, data_variance / efficiency.powi(2));
    }

    let extracted = CrossSection::combine(&cross_sections)?.total().value();
    let uncertainty = yield_variance.sqrt() / f64::from(total_exposure);
    let pull = (extracted - f64::from(TRUE_CROSS_SECTION_PB)) / uncertainty;
    println!("Combined cross section = {extracted:.3} +/- {uncertainty:.3} pb");
    println!("Closure pull = {pull:+.2} sigma");
    if !pull.is_finite() || pull.abs() > MAX_PULL {
        return Err(format!("closure failed: |pull| exceeds {MAX_PULL} sigma").into());
    }
    Ok(())
}
