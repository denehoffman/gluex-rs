use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
};

use laddu::prelude::{GenerationReport, ScalarSource};
use thiserror::Error;

use super::{GenerationRunOptions, check_output_path, config::GenerationConfig, generate};
use crate::{
    Histogram, LuminosityProvenance, LuminosityQuery, LuminosityReport, RunNumber, WorkflowError,
    workflows::GenerationFlux,
};

/// How to choose the number of events in each run of a generation plan.
#[derive(Debug, Clone)]
pub enum RunAllocation {
    /// Allocate the total in proportion to each run's integrated tagged flux.
    ByFlux(usize),
    /// Set a count for every run supplied to the plan.
    Explicit(BTreeMap<RunNumber, usize>),
}

/// Failure to prepare or execute a run-aware generation plan.
#[derive(Debug, Error)]
pub enum RunPlanError {
    /// The flux query failed before allocation.
    #[error(transparent)]
    Workflow(#[from] WorkflowError),
    /// No usable run spectra were supplied or selected.
    #[error("the generation plan has no run spectra")]
    Empty,
    /// The run number cannot be stored in HDDM.
    #[error("run number {0} must be positive and fit in the HDDM run-number field")]
    InvalidRun(RunNumber),
    /// Spectra must cover the same finite photon-energy window.
    #[error("run {0} must have a nonnegative photon-energy spectrum over the common energy window")]
    EnergyWindow(RunNumber),
    /// Spectrum bin weights or their sum are invalid.
    #[error("run {0} has invalid flux: bin counts and their sum must be finite and nonnegative")]
    InvalidFlux(RunNumber),
    /// Flux allocation needs at least one nonzero spectrum and a finite total.
    #[error("flux allocation requires a finite, positive total tagged flux")]
    InvalidTotalFlux,
    /// A run with a positive event count has no photon-energy distribution.
    #[error("run {0} has a positive event count but zero tagged flux")]
    ZeroFlux(RunNumber),
    /// An explicit allocation omitted a run with a supplied spectrum.
    #[error("missing explicit event count for run {0}")]
    MissingCount(RunNumber),
    /// An explicit allocation referenced an unavailable run.
    #[error("no flux spectrum for explicitly allocated run {0}")]
    MissingSpectrum(RunNumber),
    /// A plan must request at least one event.
    #[error("the generation plan must request at least one event")]
    NoEvents,
    /// The event counts cannot be represented by the allocator.
    #[error("the requested event counts are too large to allocate precisely")]
    EventCountOverflow,
    /// A destination directory or file could not be prepared.
    #[error("cannot prepare HDDM output {path}: {source}")]
    Output {
        /// Destination path.
        path: PathBuf,
        /// Underlying filesystem error.
        #[source]
        source: io::Error,
    },
    /// Standalone generation failed for a run.
    #[error("generation failed for run {run} at {path}: {source}")]
    Generation {
        /// Run being generated.
        run: RunNumber,
        /// Destination HDDM path.
        path: PathBuf,
        /// Underlying generation error.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

/// Beam spectrum and allocation for one run.
#[derive(Debug, Clone)]
pub struct RunPlanEntry {
    /// Run number to write to generated events.
    pub run_number: RunNumber,
    /// Run that supplied the spectrum, including any explicit fallback.
    pub flux_source_run: RunNumber,
    /// Number of events allocated to this run. Zero counts are retained for inspection.
    pub events: usize,
    /// Deterministic seed derived from the plan seed and run number.
    pub seed: u64,
    /// Tagged photon counts by energy bin in `GeV`.
    pub beam_spectrum: Histogram,
    /// Sum of the tagged photon counts over the plan's energy window.
    pub integrated_flux: f64,
}

/// Inspectable inputs for run-aware Monte Carlo generation.
#[derive(Debug, Clone)]
pub struct RunPlan {
    runs: Vec<RunPlanEntry>,
    events: usize,
    seed: u64,
    energy_range: (f64, f64),
    provenance: Option<LuminosityProvenance>,
    report: Option<LuminosityReport>,
}

/// Execution settings shared by the runs in a generation plan.
#[derive(Debug, Clone, Default)]
pub struct RunPlanOptions {
    /// First HDDM event number in each file.
    pub first_event_number: i32,
    /// Optional generation memory cap per run in bytes.
    pub memory: Option<u64>,
    /// Optional production proposal limit per run.
    pub max_proposals: Option<usize>,
    /// Whether existing output files may be replaced.
    pub force: bool,
}

/// Published HDDM output and generation diagnostics for one run.
#[derive(Debug, Clone)]
pub struct GeneratedRun {
    /// Path to the completed HDDM file.
    pub path: PathBuf,
    /// Report from the standalone generator.
    pub report: GenerationReport,
}

impl RunPlan {
    /// Prepare a plan from tagged-flux histograms over the requested energy window in `GeV`.
    ///
    /// # Errors
    /// Rejects invalid spectra, an empty run selection, or an unusable event allocation.
    pub fn new(
        per_run_flux: BTreeMap<RunNumber, Histogram>,
        allocation: RunAllocation,
        seed: u64,
    ) -> Result<Self, RunPlanError> {
        let spectra = per_run_flux
            .into_iter()
            .map(|(run, spectrum)| (run, (run, spectrum)));
        Self::allocate(spectra, allocation, seed)
    }

    /// Prepare a plan using the per-run tagged flux resolved by a luminosity query.
    ///
    /// # Errors
    /// Propagates query failures and rejects unusable spectra or allocations.
    pub fn from_query(
        query: &LuminosityQuery,
        allocation: RunAllocation,
        seed: u64,
    ) -> Result<Self, RunPlanError> {
        Self::from_generation_flux(query.collect_generation_flux()?, allocation, seed)
    }

    pub(crate) fn from_generation_flux(
        flux: GenerationFlux,
        allocation: RunAllocation,
        seed: u64,
    ) -> Result<Self, RunPlanError> {
        let mut plan = Self::allocate(flux.spectra, allocation, seed)?;
        plan.provenance = Some(flux.provenance);
        plan.report = Some(flux.report);
        Ok(plan)
    }

    fn allocate(
        spectra: impl IntoIterator<Item = (RunNumber, (RunNumber, Histogram))>,
        allocation: RunAllocation,
        seed: u64,
    ) -> Result<Self, RunPlanError> {
        let mut runs = Vec::new();
        let mut energy_range = None;
        for (run_number, (flux_source_run, beam_spectrum)) in spectra {
            if run_number <= 0 || i32::try_from(run_number).is_err() {
                return Err(RunPlanError::InvalidRun(run_number));
            }
            let [low, .., high] = beam_spectrum.bin_edges() else {
                return Err(RunPlanError::EnergyWindow(run_number));
            };
            let window = (*low, *high);
            if !low.is_finite()
                || !high.is_finite()
                || *low < 0.0
                || low >= high
                || window != *energy_range.get_or_insert(window)
            {
                return Err(RunPlanError::EnergyWindow(run_number));
            }
            let integrated_flux: f64 = beam_spectrum.counts().iter().sum();
            if !integrated_flux.is_finite()
                || beam_spectrum
                    .counts()
                    .iter()
                    .any(|&bin| !bin.is_finite() || bin < 0.0)
            {
                return Err(RunPlanError::InvalidFlux(run_number));
            }
            runs.push(RunPlanEntry {
                run_number,
                flux_source_run,
                events: 0,
                seed: fastrand::Rng::with_seed(seed ^ run_number.cast_unsigned()).u64(..),
                beam_spectrum,
                integrated_flux,
            });
        }
        let energy_range = energy_range.ok_or(RunPlanError::Empty)?;
        let events = match allocation {
            RunAllocation::ByFlux(events) => allocate_by_flux(&mut runs, events)?,
            RunAllocation::Explicit(counts) => allocate_explicitly(&mut runs, counts)?,
        };
        Ok(Self {
            runs,
            events,
            seed,
            energy_range,
            provenance: None,
            report: None,
        })
    }

    /// Run allocations, ordered by run number.
    #[must_use]
    pub fn runs(&self) -> &[RunPlanEntry] {
        &self.runs
    }

    /// Total requested event count.
    #[must_use]
    pub const fn events(&self) -> usize {
        self.events
    }

    /// Master seed used to derive each run's seed.
    #[must_use]
    pub const fn seed(&self) -> u64 {
        self.seed
    }

    /// Common photon-energy window in `GeV`.
    #[must_use]
    pub const fn energy_range(&self) -> (f64, f64) {
        self.energy_range
    }

    /// Calibration provenance when the spectra came from a luminosity query.
    #[must_use]
    pub const fn provenance(&self) -> Option<&LuminosityProvenance> {
        self.provenance.as_ref()
    }

    /// Run accounting when the spectra came from a luminosity query.
    #[must_use]
    pub const fn report(&self) -> Option<&LuminosityReport> {
        self.report.as_ref()
    }

    /// Generate one `run_<number>.hddm` file for each positive allocation.
    /// Each run uses its planned spectrum as the beam-energy proposal and its own seed.
    ///
    /// # Errors
    /// Rejects conflicting destinations before generation. A failure during generation
    /// leaves completed files available and preserves the failing destination.
    pub fn run(
        &self,
        config: &GenerationConfig,
        output_dir: impl AsRef<Path>,
        options: &RunPlanOptions,
    ) -> Result<BTreeMap<RunNumber, GeneratedRun>, RunPlanError> {
        let output_dir = output_dir.as_ref();
        let mut destinations = Vec::new();
        for run in self.runs.iter().filter(|run| run.events > 0) {
            let path = output_dir.join(format!("run_{}.hddm", run.run_number));
            check_output_path(&path, options.force).map_err(|source| RunPlanError::Output {
                path: path.clone(),
                source,
            })?;
            destinations.push((run, path));
        }
        fs::create_dir_all(output_dir).map_err(|source| RunPlanError::Output {
            path: output_dir.to_owned(),
            source,
        })?;

        let mut config = config.clone();
        let mut outputs = BTreeMap::new();
        for (run, path) in destinations {
            config.beam.energy = ScalarSource::histogram(run.beam_spectrum.clone());
            let report = generate(
                &config,
                &path,
                &GenerationRunOptions {
                    events: run.events,
                    run_number: run.run_number,
                    seed: run.seed,
                    first_event_number: options.first_event_number,
                    memory: options.memory,
                    max_proposals: options.max_proposals,
                    max_weight: None,
                    pilot_proposals: None,
                    safety_scale: None,
                    force: options.force,
                },
            )
            .map_err(|source| RunPlanError::Generation {
                run: run.run_number,
                path: path.clone(),
                source,
            })?;
            outputs.insert(run.run_number, GeneratedRun { path, report });
        }
        Ok(outputs)
    }
}

#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn allocate_by_flux(runs: &mut [RunPlanEntry], events: usize) -> Result<usize, RunPlanError> {
    if events == 0 {
        return Err(RunPlanError::NoEvents);
    }
    let total_flux: f64 = runs.iter().map(|run| run.integrated_flux).sum();
    if !total_flux.is_finite() || total_flux <= 0.0 {
        return Err(RunPlanError::InvalidTotalFlux);
    }
    let mut remainders = Vec::new();
    let mut remaining = events;
    for (index, run) in runs
        .iter_mut()
        .enumerate()
        .filter(|(_, run)| run.integrated_flux > 0.0)
    {
        let quota = (run.integrated_flux / total_flux) * events as f64;
        run.events = quota.floor() as usize;
        remaining = remaining
            .checked_sub(run.events)
            .ok_or(RunPlanError::EventCountOverflow)?;
        remainders.push((index, quota.fract()));
    }
    if remaining > remainders.len() {
        return Err(RunPlanError::EventCountOverflow);
    }
    // Entries are sorted by run number, which breaks equal remainders deterministically.
    remainders.sort_by(|(left_index, left), (right_index, right)| {
        right
            .total_cmp(left)
            .then_with(|| left_index.cmp(right_index))
    });
    for (index, _) in remainders.into_iter().take(remaining) {
        runs[index].events += 1;
    }
    Ok(events)
}

fn allocate_explicitly(
    runs: &mut [RunPlanEntry],
    mut counts: BTreeMap<RunNumber, usize>,
) -> Result<usize, RunPlanError> {
    if let Some(&run) = counts.keys().find(|&&run| {
        runs.binary_search_by_key(&run, |entry| entry.run_number)
            .is_err()
    }) {
        return Err(RunPlanError::MissingSpectrum(run));
    }
    let mut total = 0_usize;
    for run in runs {
        run.events = counts
            .remove(&run.run_number)
            .ok_or(RunPlanError::MissingCount(run.run_number))?;
        if run.events > 0 && run.integrated_flux == 0.0 {
            return Err(RunPlanError::ZeroFlux(run.run_number));
        }
        total = total
            .checked_add(run.events)
            .ok_or(RunPlanError::EventCountOverflow)?;
    }
    if total == 0 {
        Err(RunPlanError::NoEvents)
    } else {
        Ok(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generation::hddm_s::{Hddm, open};

    #[test]
    fn run_plan_writes_run_numbers_counts_seeds_and_beam_support() {
        let config = GenerationConfig::from_json(include_str!(
            "../../examples/generation/piplus-neutron.json"
        ))
        .unwrap();
        let plan = RunPlan::new(
            BTreeMap::from([
                (
                    50_685,
                    Histogram::new(vec![1.0, 0.0], vec![8.2, 8.5, 8.8]).unwrap(),
                ),
                (50_687, Histogram::new(vec![0.0], vec![8.2, 8.8]).unwrap()),
                (
                    50_697,
                    Histogram::new(vec![0.0, 4.0], vec![8.2, 8.5, 8.8]).unwrap(),
                ),
            ]),
            RunAllocation::Explicit(BTreeMap::from([(50_685, 3), (50_687, 0), (50_697, 5)])),
            42,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let options = RunPlanOptions {
            first_event_number: 1,
            max_proposals: Some(10_000),
            ..RunPlanOptions::default()
        };
        let outputs = plan
            .run(&config, dir.path().join("first"), &options)
            .unwrap();
        let repeated = plan
            .run(&config, dir.path().join("repeated"), &options)
            .unwrap();
        assert_eq!(
            outputs.keys().copied().collect::<Vec<_>>(),
            [50_685, 50_697]
        );
        assert_eq!(fs::read_dir(dir.path().join("first")).unwrap().count(), 2);

        for (run, count, allowed_energies) in [(50_685, 3, 8.2..8.5), (50_697, 5, 8.5..8.8)] {
            let output = &outputs[&run];
            assert_eq!(
                output.path.file_name().unwrap(),
                format!("run_{run}.hddm").as_str()
            );
            assert_eq!(output.report.produced, count);
            assert_eq!(
                output.report.seed,
                plan.runs()
                    .iter()
                    .find(|entry| entry.run_number == run)
                    .unwrap()
                    .seed
            );
            assert_eq!(
                fs::read(&output.path).unwrap(),
                fs::read(&repeated[&run].path).unwrap()
            );
            let mut reader = open(&output.path).unwrap();
            for index in 1..=count {
                let record = reader.read_record::<Hddm>().unwrap().unwrap();
                let event = &record.physics_event.as_ref().unwrap()[0];
                assert_eq!(RunNumber::from(event.run_no), run);
                assert_eq!(usize::try_from(event.event_no).unwrap(), index);
                let reaction = &event.reaction.as_ref().unwrap()[0];
                let beam = reaction.beam.as_ref().unwrap();
                assert!(allowed_energies.contains(&beam.momentum.as_ref().unwrap().e));
                let vertex = &reaction.vertex.as_ref().unwrap()[0];
                assert!(vertex.origin.is_some());
                assert_eq!(vertex.product.as_ref().unwrap().len(), 2);
                assert!(event.ccdb_context.is_none());
            }
            assert!(reader.read_record::<Hddm>().unwrap().is_none());
        }
    }
}
