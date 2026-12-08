use std::collections::BTreeMap;

use thiserror::Error;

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

/// Failure to prepare a run-aware generation plan.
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
