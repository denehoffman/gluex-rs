//! Canonical GlueX Workflows built on configured database sources.

use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};

use crate::{
    CancellationToken, ExecutionOptions, GlueXError, Histogram, Id, MissingDataPolicy,
    RESTVersionContext, RESTVersionSelection, ReconstructionSelection, RunNumber, RunPeriod,
    RunProvenance, RunSet, Sources,
    lumi::{
        FluxHistograms, Luminosity, LuminosityBatch, LuminosityContext, LuminosityError,
        RunLuminosity,
    },
};
use chrono::{DateTime, Utc};
use laddu::prelude::{
    AreaUnit, LikelihoodError, Luminosity as LadduLuminosity, next_uncertainty_source_id,
};
use thiserror::Error;

/// Stable identifier for the implemented luminosity procedure.
pub const LUMINOSITY_PROCEDURE_VERSION: &str = "gluex-luminosity-v3";
const LUMINOSITY_REFERENCES: &[&str] = &[
    "pair production and converter radiation-length scaling: https://doi.org/10.1103/RevModPhys.46.815 (section IV.B-D)",
    "coherent-energy windows: CCDB /PHOTON_BEAM/coherent_energy",
];
const LUMINOSITY_ASSUMPTIONS: &[&str] = &[
    "nominal liquid-hydrogen target length is 29.5 cm",
    "CCDB /TARGET/density is expressed in mg/cm^3 and its uncertainty has the same unit",
    "a reused flux histogram shares its counting uncertainty with every use of that source run",
    "target density uncertainty is shared by runs using the same CCDB assignment; distinct assignments are treated as independent",
    "the luminosity error includes tagged counting and target density with pair-spectrometer acceptance, converter thickness and livetime held fixed",
    "photon-energy bin edges are expressed in GeV and tagged luminosity is reported in inverse picobarns",
    "coherent-peak filtering uses the default-variation CCDB /PHOTON_BEAM/coherent_energy assignment resolved for each run",
    "polarized run eligibility uses the RCDB polarization_angle condition",
    "REST selection supplies the variation and effective timestamp for reconstruction-dependent endpoint constants",
];
const LUMINOSITY_EXCEPTIONS: &[&str] = &[
    "RP2019_11 runs 72436 and later use endpoint constants fixed at 2021-04-23T00:00:01Z",
    "runs 10634 through 10693 with an unrecognized RCDB converter use the logbook-observed 75 um beryllium converter",
    "runs through 60000 may omit endpoint calibration and use zero endpoint-energy correction",
];
const LUMINOSITY_VALIDATION_GAPS: &[&str] = &[
    "target length 29.5 cm: authoritative experiment reference is not yet recorded",
    "beryllium radiation length 35.28 cm: authoritative material-data reference is not yet recorded",
    "endpoint energy and endpoint-calibration handling: authoritative procedure reference is not yet recorded",
    "REST selection and reconstruction mapping: authoritative procedure reference is not yet recorded",
    "RP2019_11 run-72436 override and 2021-04-23T00:00:01Z cutoff: authoritative logbook or calibration reference is not yet recorded",
];
const MISSING_POLARIZATION: &str = "RCDB polarization_angle for polarized eligibility";

/// Failure to construct or evaluate a `GlueX` Workflow.
#[derive(Debug, Error)]
pub enum WorkflowError {
    /// A required configured source is unavailable.
    #[error(transparent)]
    Session(#[from] GlueXError),
    /// Invalid run-period or reconstruction reference information.
    #[error(transparent)]
    Core(#[from] crate::GlueXCoreError),
    /// The requested reconstruction mapping omitted a represented run period.
    #[error("reconstruction selection is missing {0:?}")]
    MissingReconstruction(RunPeriod),
    /// Luminosity input retrieval or calculation failed.
    #[error(transparent)]
    Luminosity(#[from] LuminosityError),
    /// The active execution budget was exhausted.
    #[error("workflow execution timed out")]
    Timeout,
    /// A caller-owned cancellation token was cancelled.
    #[error("workflow execution cancelled")]
    Cancelled,
    /// Evaluation was interrupted by the host language.
    #[error("workflow execution interrupted")]
    Interrupted,
}

/// Workflows bound to the source generation captured by a [`crate::GlueX`] session.
#[derive(Debug, Clone)]
pub struct Workflows {
    sources: Sources,
}

impl Workflows {
    pub(crate) const fn new(sources: Sources) -> Self {
        Self { sources }
    }

    /// Build a lazy canonical luminosity request from an already resolved Run Set.
    #[must_use]
    pub fn luminosity(
        &self,
        runs: &RunSet,
        reconstruction: ReconstructionSelection,
        edges: impl IntoIterator<Item = f64>,
    ) -> LuminosityQuery {
        LuminosityQuery {
            sources: self.sources.clone(),
            runs: runs.clone(),
            reconstruction,
            edges: edges.into_iter().collect(),
            coherent_peak: false,
            polarized: false,
            policy: MissingDataPolicy::Strict,
            fallback_run: None,
            execution: ExecutionOptions::default(),
        }
    }
}

/// Lazy canonical luminosity request. The default missing-data policy is strict.
#[derive(Debug, Clone)]
pub struct LuminosityQuery {
    sources: Sources,
    runs: RunSet,
    reconstruction: ReconstructionSelection,
    edges: Vec<f64>,
    coherent_peak: bool,
    polarized: bool,
    policy: MissingDataPolicy,
    fallback_run: Option<RunNumber>,
    execution: ExecutionOptions,
}

struct LuminosityInputs {
    histograms: FluxHistograms,
    batch: LuminosityBatch,
    sources: BTreeMap<RunNumber, RunNumber>,
    report: LuminosityReport,
    provenance: LuminosityProvenance,
}

pub(crate) struct GenerationFlux {
    pub(crate) spectra: BTreeMap<RunNumber, (RunNumber, Histogram)>,
    pub(crate) report: LuminosityReport,
    pub(crate) provenance: LuminosityProvenance,
}

impl LuminosityQuery {
    /// Restrict detector contributions to each run's coherent peak.
    #[must_use]
    pub fn with_coherent_peak(&self, enabled: bool) -> Self {
        let mut query = self.clone();
        query.coherent_peak = enabled;
        query
    }

    /// Filter the selected runs to those with a coherent beam.
    #[must_use]
    pub fn with_polarized(&self, enabled: bool) -> Self {
        let mut query = self.clone();
        query.polarized = enabled;
        query
    }

    /// Report and exclude runs with genuinely absent required scientific inputs.
    #[must_use]
    pub fn report_missing(&self) -> Self {
        let mut query = self.clone();
        query.policy = MissingDataPolicy::Report;
        query.fallback_run = None;
        query
    }

    /// Use the complete luminosity inputs for `run` when a selected run has missing inputs.
    ///
    /// The substitution is explicit and recorded in the result report. The fallback run must
    /// have a reconstruction selection and a complete set of valid workflow inputs. For a
    /// polarized query, both the original and fallback runs must have a known coherent beam.
    #[must_use]
    pub fn fallback_to(&self, run: RunNumber) -> Self {
        let mut query = self.clone();
        query.policy = MissingDataPolicy::Fallback;
        query.fallback_run = Some(run);
        query
    }

    /// Stop evaluation after `duration`.
    #[must_use]
    pub fn with_timeout(&self, duration: Duration) -> Self {
        let mut query = self.clone();
        query.execution = query.execution.with_timeout(duration);
        query
    }

    /// Stop evaluation when `token` is cancelled.
    #[must_use]
    pub fn with_cancellation(&self, token: CancellationToken) -> Self {
        let mut query = self.clone();
        query.execution = query.execution.with_cancellation(token);
        query
    }

    /// Evaluate the request, returning histograms, a run report and reproducibility provenance.
    ///
    /// # Errors
    /// Fails for missing capabilities, incomplete reconstruction mappings, cancellation,
    /// malformed inputs, or missing scientific inputs under the default strict policy.
    pub fn collect(&self) -> Result<LuminosityResult, WorkflowError> {
        crate::execution::execute_terminal(self, Self::collect_inner)
    }

    fn collect_inner(&self) -> Result<LuminosityResult, WorkflowError> {
        let LuminosityInputs {
            mut histograms,
            batch,
            sources,
            report,
            provenance,
        } = self.resolve_inputs()?;
        let mut source_multiplicities = BTreeMap::new();
        for source in sources.into_values() {
            *source_multiplicities.entry(source).or_insert(0.0) += 1.0;
        }
        let (counting_errors, target_density_shifts) = accumulate_luminosity(
            &mut histograms,
            &batch,
            source_multiplicities,
            &self.execution,
        )?;
        Ok(LuminosityResult {
            histograms,
            counting_errors,
            target_density_shifts,
            provenance,
            report,
        })
    }

    pub(crate) fn collect_generation_flux(&self) -> Result<GenerationFlux, WorkflowError> {
        crate::execution::execute_terminal(self, |query| {
            let LuminosityInputs {
                batch,
                sources,
                report,
                provenance,
                ..
            } = query.resolve_inputs()?;
            let mut spectra = BTreeMap::new();
            for (run, source) in sources {
                if query.execution.interrupted() {
                    return Err(WorkflowError::Interrupted);
                }
                let flux = &batch.runs[&source].histograms.tagged_flux;
                spectra.insert(run, (source, flux.clone()));
            }
            Ok(GenerationFlux {
                spectra,
                report,
                provenance,
            })
        })
    }

    fn resolve_inputs(&self) -> Result<LuminosityInputs, WorkflowError> {
        let rcdb = self.sources.rcdb()?.clone();
        let ccdb = self.sources.ccdb()?.clone();
        let rcdb_source = rcdb.connection_path().to_owned();
        let ccdb_source = ccdb.connection_path().to_owned();
        let source_opened_at = ccdb.opened_at();
        let calculator = Luminosity::from_readers(rcdb, ccdb);
        let selected = self.runs.numbers();
        let mut resolution_runs = selected.to_vec();
        let polarization = if self.polarized {
            let status = calculator.coherent_beam_status(selected, &self.execution)?;
            resolution_runs.retain(|run| status.get(run) == Some(&true));
            Some(status)
        } else {
            resolution_runs.extend(self.fallback_run);
            None
        };
        let mut resolved =
            resolve_reconstruction(&resolution_runs, &self.reconstruction, source_opened_at)?;
        let histograms = empty_histograms(&self.edges)?;
        let mut sources = BTreeMap::new();
        let mut excluded_runs = Vec::new();
        let mut substitutions = Vec::new();
        let mut batch = self.fetch_run_luminosity(&calculator, resolution_runs, &resolved)?;
        for &run in selected {
            if self.execution.interrupted() {
                return Err(WorkflowError::Interrupted);
            }
            if let Some(status) = &polarization
                && let Some(reason) = self.polarized_exclusion(run, status.get(&run).copied())?
            {
                excluded_runs.push((run, reason));
                continue;
            }
            if batch.runs.contains_key(&run) {
                sources.insert(run, run);
                continue;
            }
            let input = batch
                .missing
                .get(&run)
                .copied()
                .unwrap_or("luminosity inputs after run constraints");
            if self.policy == MissingDataPolicy::Report {
                excluded_runs.push((
                    run,
                    LuminosityError::MissingRunInput { run, input }.to_string(),
                ));
                continue;
            }
            if self.policy == MissingDataPolicy::Fallback {
                let fallback_run = self.fallback_run.ok_or(LuminosityError::MissingRunInput {
                    run,
                    input: "explicit fallback run",
                })?;
                self.ensure_fallback_luminosity(
                    fallback_run,
                    &calculator,
                    &mut batch,
                    &mut resolved,
                    source_opened_at,
                )?;
                sources.insert(run, fallback_run);
                substitutions.push((run, fallback_run));
                continue;
            }
            return Err(LuminosityError::MissingRunInput { run, input }.into());
        }
        let report = LuminosityReport {
            selected_runs: self.runs.numbers().to_vec(),
            used_runs: sources.keys().copied().collect(),
            excluded_runs,
            substitutions,
            complete: true,
        };
        let provenance = self.provenance(rcdb_source, ccdb_source, resolved, source_opened_at);
        Ok(LuminosityInputs {
            histograms,
            batch,
            sources,
            report,
            provenance,
        })
    }

    fn polarized_exclusion(
        &self,
        run: RunNumber,
        coherent: Option<bool>,
    ) -> Result<Option<String>, WorkflowError> {
        match coherent {
            Some(true) => Ok(None),
            Some(false) => Ok(Some(
                "noncoherent beam excluded by polarized selection".to_owned(),
            )),
            None => {
                let error = LuminosityError::MissingRunInput {
                    run,
                    input: MISSING_POLARIZATION,
                };
                if self.policy == MissingDataPolicy::Report {
                    Ok(Some(error.to_string()))
                } else {
                    Err(error.into())
                }
            }
        }
    }

    fn fetch_run_luminosity(
        &self,
        calculator: &Luminosity,
        runs: Vec<RunNumber>,
        resolved: &BTreeMap<RunPeriod, RESTVersionContext>,
    ) -> Result<LuminosityBatch, WorkflowError> {
        // A polarized selection can exclude every run in a nonempty RunSet.
        if runs.is_empty() && !self.runs.numbers().is_empty() {
            return Ok(LuminosityBatch::default());
        }
        let contexts: HashMap<_, _> = resolved
            .iter()
            .map(|(&period, ctx)| (period, ctx.clone()))
            .collect();
        let context =
            LuminosityContext::new(runs, contexts)?.with_coherent_peak(self.coherent_peak);
        Ok(calculator.fetch_each(&self.edges, &context, &self.execution)?)
    }

    fn ensure_fallback_luminosity(
        &self,
        run: RunNumber,
        calculator: &Luminosity,
        batch: &mut LuminosityBatch,
        resolved: &mut BTreeMap<RunPeriod, RESTVersionContext>,
        source_opened_at: DateTime<Utc>,
    ) -> Result<(), WorkflowError> {
        if self.polarized && !batch.runs.contains_key(&run) && !batch.missing.contains_key(&run) {
            let status = calculator.coherent_beam_status(&[run], &self.execution)?;
            match status.get(&run) {
                Some(true) => {}
                Some(false) => {
                    return Err(LuminosityError::MissingRunInput {
                        run,
                        input: "coherent beam (fallback run is noncoherent)",
                    }
                    .into());
                }
                None => {
                    return Err(LuminosityError::MissingRunInput {
                        run,
                        input: MISSING_POLARIZATION,
                    }
                    .into());
                }
            }
            let fallback_context =
                resolve_reconstruction(&[run], &self.reconstruction, source_opened_at)?;
            let fallback = self.fetch_run_luminosity(calculator, vec![run], &fallback_context)?;
            batch.runs.extend(fallback.runs);
            batch.missing.extend(fallback.missing);
            resolved.extend(fallback_context);
        }
        if batch.runs.contains_key(&run) {
            Ok(())
        } else {
            Err(LuminosityError::MissingRunInput {
                run,
                input: batch
                    .missing
                    .get(&run)
                    .copied()
                    .unwrap_or("fallback luminosity inputs"),
            }
            .into())
        }
    }

    fn provenance(
        &self,
        rcdb_source: String,
        ccdb_source: String,
        resolved_reconstruction: BTreeMap<RunPeriod, RESTVersionContext>,
        calibration_default_as_of: DateTime<Utc>,
    ) -> LuminosityProvenance {
        LuminosityProvenance {
            runs: self.runs.provenance().clone(),
            rcdb_source,
            ccdb_source,
            requested_reconstruction: self.reconstruction.clone(),
            resolved_reconstruction,
            calibration_default_as_of,
            procedure_version: LUMINOSITY_PROCEDURE_VERSION,
            procedure_status: "canonical",
            references: LUMINOSITY_REFERENCES.to_vec(),
            assumptions: LUMINOSITY_ASSUMPTIONS.to_vec(),
            exceptions: LUMINOSITY_EXCEPTIONS.to_vec(),
            validation_gaps: LUMINOSITY_VALIDATION_GAPS.to_vec(),
            missing_policy: self.policy,
            coherent_peak: self.coherent_peak,
            polarized: self.polarized,
        }
    }
}

impl crate::execution::TerminalQuery for LuminosityQuery {
    type Error = WorkflowError;

    fn execution_options(&self) -> &ExecutionOptions {
        &self.execution
    }

    fn with_execution_options(&self, options: ExecutionOptions) -> Self {
        let mut query = self.clone();
        query.execution = options;
        query
    }

    fn interruption_error(&self, failure: crate::ExecutionError) -> Self::Error {
        match failure {
            crate::ExecutionError::Timeout => WorkflowError::Timeout,
            crate::ExecutionError::Cancelled => WorkflowError::Cancelled,
            crate::ExecutionError::Interrupted => WorkflowError::Interrupted,
        }
    }
}

fn resolve_reconstruction(
    runs: &[RunNumber],
    selection: &ReconstructionSelection,
    source_opened_at: DateTime<Utc>,
) -> Result<BTreeMap<RunPeriod, RESTVersionContext>, WorkflowError> {
    let mut periods = runs
        .iter()
        .copied()
        .map(RunPeriod::try_from)
        .collect::<Result<Vec<_>, _>>()?;
    periods.sort_unstable();
    periods.dedup();
    periods
        .into_iter()
        .map(|period| {
            let context = match selection {
                ReconstructionSelection::Latest => {
                    RESTVersionSelection::from_timestamp(source_opened_at)
                        .resolve_context(period)?
                }
                ReconstructionSelection::Periods(selections) => selections
                    .get(&period)
                    .ok_or(WorkflowError::MissingReconstruction(period))?
                    .resolve(period)?,
            };
            Ok((period, context))
        })
        .collect()
}

fn empty_histograms(edges: &[f64]) -> Result<FluxHistograms, LuminosityError> {
    Ok(FluxHistograms {
        tagged_flux: Histogram::empty_with_edges(edges.to_vec())?,
        tagm_flux: Histogram::empty_with_edges(edges.to_vec())?,
        tagh_flux: Histogram::empty_with_edges(edges.to_vec())?,
        tagged_luminosity: Histogram::empty_with_edges(edges.to_vec())?,
    })
}

fn add_histogram(
    target: &mut Histogram,
    value: &Histogram,
    multiplicity: f64,
) -> Result<(), LuminosityError> {
    for index in 0..target.bins() {
        target.set_count(
            index,
            multiplicity.mul_add(value.counts()[index], target.counts()[index]),
        )?;
        target.set_error(
            index,
            target.errors()[index].hypot(multiplicity * value.errors()[index]),
        )?;
    }
    Ok(())
}

type DensityShifts = BTreeMap<Id, Vec<f64>>;

fn accumulate_luminosity(
    target: &mut FluxHistograms,
    batch: &LuminosityBatch,
    source_multiplicities: BTreeMap<RunNumber, f64>,
    execution: &ExecutionOptions,
) -> Result<(Vec<f64>, DensityShifts), WorkflowError> {
    let mut density_shifts = BTreeMap::new();
    for (source, multiplicity) in source_multiplicities {
        if execution.interrupted() {
            return Err(WorkflowError::Interrupted);
        }
        add_run_luminosity(
            target,
            &mut density_shifts,
            &batch.runs[&source],
            multiplicity,
        )?;
    }
    let luminosity = &mut target.tagged_luminosity;
    let counting_errors = luminosity.errors().to_vec();
    for (bin, &counting_error) in counting_errors.iter().enumerate() {
        let error = density_shifts
            .values()
            .fold(counting_error, |error, shifts| error.hypot(shifts[bin]));
        luminosity
            .set_error(bin, error)
            .map_err(LuminosityError::from)?;
    }
    Ok((counting_errors, density_shifts))
}

fn add_run_luminosity(
    target: &mut FluxHistograms,
    target_density_shifts: &mut DensityShifts,
    run: &RunLuminosity,
    multiplicity: f64,
) -> Result<(), LuminosityError> {
    let value = &run.histograms;
    add_histogram(&mut target.tagged_flux, &value.tagged_flux, multiplicity)?;
    add_histogram(&mut target.tagm_flux, &value.tagm_flux, multiplicity)?;
    add_histogram(&mut target.tagh_flux, &value.tagh_flux, multiplicity)?;
    add_histogram(
        &mut target.tagged_luminosity,
        &value.tagged_luminosity,
        multiplicity,
    )?;
    let counts = value.tagged_luminosity.counts();
    let shifts = target_density_shifts
        .entry(run.density_assignment)
        .or_insert_with(|| vec![0.0; counts.len()]);
    for (shift, count) in shifts.iter_mut().zip(counts) {
        *shift = (multiplicity * count).mul_add(run.density_relative_error, *shift);
    }
    Ok(())
}

fn aligned_energy_edge(edges: &[f64], energy: f64) -> Result<usize, LikelihoodError> {
    let tolerance = 4.0 * f64::EPSILON * energy.abs().max(1.0);
    edges
        .iter()
        .enumerate()
        .map(|(index, edge)| (index, (edge - energy).abs()))
        .min_by(|(_, a), (_, b)| a.total_cmp(b))
        .filter(|&(_, distance)| distance <= tolerance)
        .map(|(index, _)| index)
        .ok_or_else(|| {
            LikelihoodError::InvalidCrossSection(format!(
                "luminosity energy bound {energy} GeV must align with a histogram bin edge"
            ))
        })
}

/// Reproducibility information retained by a luminosity result.
#[derive(Debug, Clone)]
pub struct LuminosityProvenance {
    runs: RunProvenance,
    rcdb_source: String,
    ccdb_source: String,
    requested_reconstruction: ReconstructionSelection,
    resolved_reconstruction: BTreeMap<RunPeriod, RESTVersionContext>,
    calibration_default_as_of: DateTime<Utc>,
    procedure_version: &'static str,
    procedure_status: &'static str,
    references: Vec<&'static str>,
    assumptions: Vec<&'static str>,
    exceptions: Vec<&'static str>,
    validation_gaps: Vec<&'static str>,
    missing_policy: MissingDataPolicy,
    coherent_peak: bool,
    polarized: bool,
}

impl LuminosityProvenance {
    /// Resolved run membership and predicates supplied by the caller.
    #[must_use]
    pub const fn runs(&self) -> &RunProvenance {
        &self.runs
    }
    /// RCDB source identity captured by the workflow.
    #[must_use]
    pub fn rcdb_source(&self) -> &str {
        &self.rcdb_source
    }
    /// CCDB source identity captured by the workflow.
    #[must_use]
    pub fn ccdb_source(&self) -> &str {
        &self.ccdb_source
    }
    /// Reconstruction selector requested by the caller before resolution.
    #[must_use]
    pub const fn requested_reconstruction(&self) -> &ReconstructionSelection {
        &self.requested_reconstruction
    }
    /// Effective reconstruction selection for each represented period.
    #[must_use]
    pub const fn resolved_reconstruction(&self) -> &BTreeMap<RunPeriod, RESTVersionContext> {
        &self.resolved_reconstruction
    }
    /// Default calibration cutoff captured when the bound CCDB source opened.
    #[must_use]
    pub const fn calibration_default_as_of(&self) -> DateTime<Utc> {
        self.calibration_default_as_of
    }
    /// Stable implementation identifier.
    #[must_use]
    pub const fn procedure_version(&self) -> &'static str {
        self.procedure_version
    }
    /// Scientific-review status retained with the canonical procedure.
    #[must_use]
    pub const fn procedure_status(&self) -> &'static str {
        self.procedure_status
    }
    /// Scientific references used by the procedure.
    #[must_use]
    pub fn references(&self) -> &[&'static str] {
        &self.references
    }
    /// Material assumptions applied by the implemented procedure.
    #[must_use]
    pub fn assumptions(&self) -> &[&'static str] {
        &self.assumptions
    }
    /// Explicit scientific exceptions applied by the implementation.
    #[must_use]
    pub fn exceptions(&self) -> &[&'static str] {
        &self.exceptions
    }
    /// Material claims whose authoritative experiment reference is not yet recorded.
    #[must_use]
    pub fn validation_gaps(&self) -> &[&'static str] {
        &self.validation_gaps
    }
    /// Missing-input policy used by this result.
    #[must_use]
    pub const fn missing_policy(&self) -> MissingDataPolicy {
        self.missing_policy
    }
    /// Whether coherent-peak filtering affected this result.
    #[must_use]
    pub const fn coherent_peak(&self) -> bool {
        self.coherent_peak
    }
    /// Whether coherent-beam inputs were required for this result.
    #[must_use]
    pub const fn polarized(&self) -> bool {
        self.polarized
    }
}

/// Completed run accounting for luminosity evaluation.
#[derive(Debug, Clone)]
pub struct LuminosityReport {
    selected_runs: Vec<RunNumber>,
    used_runs: Vec<RunNumber>,
    excluded_runs: Vec<(RunNumber, String)>,
    substitutions: Vec<(RunNumber, RunNumber)>,
    complete: bool,
}

impl LuminosityReport {
    /// Runs supplied by the caller.
    #[must_use]
    pub fn selected_runs(&self) -> &[RunNumber] {
        &self.selected_runs
    }
    /// Runs whose inputs contributed to the result.
    #[must_use]
    pub fn used_runs(&self) -> &[RunNumber] {
        &self.used_runs
    }
    /// Runs omitted by selection or the missing-input report policy, with their reasons.
    #[must_use]
    pub fn excluded_runs(&self) -> &[(RunNumber, String)] {
        &self.excluded_runs
    }
    /// Explicit selected-run to fallback-run substitutions.
    #[must_use]
    pub fn substitutions(&self) -> &[(RunNumber, RunNumber)] {
        &self.substitutions
    }
    /// Whether evaluation finished normally.
    #[must_use]
    pub const fn complete(&self) -> bool {
        self.complete
    }
}

/// Histograms and retained evidence from a completed luminosity workflow.
#[derive(Debug, Clone)]
pub struct LuminosityResult {
    histograms: FluxHistograms,
    counting_errors: Vec<f64>,
    target_density_shifts: DensityShifts,
    provenance: LuminosityProvenance,
    report: LuminosityReport,
}

impl LuminosityResult {
    /// Flux and luminosity histograms. Energies are `GeV` and luminosity is inverse picobarns.
    #[must_use]
    pub const fn histograms(&self) -> &FluxHistograms {
        &self.histograms
    }
    /// Tagged-luminosity counting errors per energy bin, in inverse picobarns.
    #[must_use]
    pub fn counting_errors(&self) -> &[f64] {
        &self.counting_errors
    }
    /// Per-bin luminosity shifts in inverse picobarns for a one-sigma increase
    /// in each CCDB target-density assignment. Keys are assignment IDs in this CCDB source.
    #[must_use]
    pub const fn target_density_shifts(&self) -> &BTreeMap<Id, Vec<f64>> {
        &self.target_density_shifts
    }
    /// Integrate whole energy bins in `GeV` and return a laddu luminosity in inverse picobarns.
    /// By default the result has a fresh uncertainty identity. Pass the same `source_id` to
    /// conversions whose total normalization uncertainties should be fully correlated.
    ///
    /// # Errors
    /// Returns an error when the range is invalid or unaligned, or the integrated luminosity
    /// or its uncertainty cannot be represented by laddu.
    pub fn to_laddu(
        &self,
        energy_range: (f64, f64),
        source_id: Option<u64>,
    ) -> Result<LadduLuminosity, LikelihoodError> {
        let (low, high) = energy_range;
        if !low.is_finite() || !high.is_finite() || low >= high {
            return Err(LikelihoodError::InvalidCrossSection(
                "luminosity energy range must have finite, increasing bounds".to_owned(),
            ));
        }
        let histogram = &self.histograms.tagged_luminosity;
        let start = aligned_energy_edge(histogram.bin_edges(), low)?;
        let end = aligned_energy_edge(histogram.bin_edges(), high)?;
        if start >= end {
            return Err(LikelihoodError::InvalidCrossSection(
                "luminosity energy range must span at least one whole bin".to_owned(),
            ));
        }
        let value = histogram.counts()[start..end].iter().sum();
        let counting_error = self.counting_errors[start..end]
            .iter()
            .copied()
            .fold(0.0, f64::hypot);
        let error = self
            .target_density_shifts
            .values()
            .fold(counting_error, |error, shifts| {
                error.hypot(shifts[start..end].iter().sum())
            });
        LadduLuminosity::new(value, AreaUnit::Picobarn)?.with_relative_uncertainty(
            error / value,
            source_id.unwrap_or_else(next_uncertainty_source_id),
        )
    }
    /// Inputs, reconstruction selections, procedure identity, references and exceptions.
    #[must_use]
    pub const fn provenance(&self) -> &LuminosityProvenance {
        &self.provenance
    }
    /// Selected, used, excluded and substituted runs.
    #[must_use]
    pub const fn report(&self) -> &LuminosityReport {
        &self.report
    }
}
