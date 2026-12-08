use std::collections::BTreeMap;

use pyo3::{exceptions::PyValueError, prelude::*};

use super::{
    core::{PyHistogram, histogram_to_py},
    execution::PythonExecution,
    tuple::TypedTuple,
    workflows::{PyLuminosityProvenance, PyLuminosityQuery, PyLuminosityReport},
};
use crate::{
    LuminosityQuery, RunNumber,
    generation::{RunAllocation, RunPlan, RunPlanEntry},
};

#[derive(FromPyObject)]
enum FluxInput<'py> {
    #[pyo3(transparent)]
    Query(PyRef<'py, PyLuminosityQuery>),
    #[pyo3(transparent)]
    Histograms(BTreeMap<RunNumber, Py<PyHistogram>>),
}

#[derive(FromPyObject)]
enum EventCounts {
    #[pyo3(transparent)]
    Total(usize),
    #[pyo3(transparent)]
    PerRun(BTreeMap<RunNumber, usize>),
}

/// Inspectable run-aware generation inputs, in run-number order.
#[pyclass(
    name = "RunPlan",
    module = "gluex.generation",
    frozen,
    skip_from_py_object
)]
pub(crate) struct PyRunPlan(RunPlan);

#[pymethods]
impl PyRunPlan {
    /// Plan event counts from calibrated flux or supplied spectra covering the same energy window.
    #[new]
    #[pyo3(signature = (
        per_run_flux: "gluex.LuminosityQuery | dict[int, gluex.Histogram]",
        *, events: "int | dict[int, int]", seed=0
    ))]
    fn new(
        py: Python<'_>,
        per_run_flux: FluxInput<'_>,
        events: EventCounts,
        seed: u64,
    ) -> PyResult<Self> {
        let allocation = match events {
            EventCounts::Total(total) => RunAllocation::ByFlux(total),
            EventCounts::PerRun(counts) => RunAllocation::Explicit(counts),
        };
        let plan = match per_run_flux {
            FluxInput::Query(query) => {
                let flux = PythonExecution::execute(
                    py,
                    &query.0,
                    LuminosityQuery::collect_generation_flux,
                )?;
                RunPlan::from_generation_flux(flux, allocation, seed)
            }
            FluxInput::Histograms(histograms) => {
                let spectra = histograms
                    .into_iter()
                    .map(|(run, histogram)| (run, histogram.borrow(py).0.clone()))
                    .collect();
                RunPlan::new(spectra, allocation, seed)
            }
        };
        plan.map(Self)
            .map_err(|error| PyValueError::new_err(error.to_string()))
    }

    #[getter]
    fn runs(&self) -> TypedTuple<PyRunPlanEntry> {
        TypedTuple(self.0.runs().iter().cloned().map(PyRunPlanEntry).collect())
    }

    #[getter]
    fn events(&self) -> usize {
        self.0.events()
    }

    #[getter]
    fn seed(&self) -> u64 {
        self.0.seed()
    }

    #[getter]
    fn energy_range(&self) -> (f64, f64) {
        self.0.energy_range()
    }

    #[getter]
    fn provenance(&self) -> Option<PyLuminosityProvenance> {
        self.0.provenance().cloned().map(PyLuminosityProvenance)
    }

    #[getter]
    fn report(&self) -> Option<PyLuminosityReport> {
        self.0.report().cloned().map(PyLuminosityReport)
    }

    fn __repr__(&self) -> String {
        format!(
            "RunPlan(runs={}, events={}, seed={})",
            self.0.runs().len(),
            self.0.events(),
            self.0.seed()
        )
    }
}

/// Generated event allocation and photon-energy spectrum for one run.
#[pyclass(
    name = "RunPlanEntry",
    module = "gluex.generation",
    frozen,
    skip_from_py_object
)]
pub(crate) struct PyRunPlanEntry(RunPlanEntry);

#[pymethods]
impl PyRunPlanEntry {
    #[getter]
    fn run_number(&self) -> RunNumber {
        self.0.run_number
    }

    #[getter]
    fn flux_source_run(&self) -> RunNumber {
        self.0.flux_source_run
    }

    #[getter]
    fn events(&self) -> usize {
        self.0.events
    }

    #[getter]
    fn seed(&self) -> u64 {
        self.0.seed
    }

    #[getter]
    fn beam_spectrum(&self, py: Python<'_>) -> PyResult<Py<PyHistogram>> {
        histogram_to_py(py, &self.0.beam_spectrum)
    }

    #[getter]
    fn integrated_flux(&self) -> f64 {
        self.0.integrated_flux
    }

    fn __repr__(&self) -> String {
        format!(
            "RunPlanEntry(run_number={}, events={}, seed={})",
            self.0.run_number, self.0.events, self.0.seed
        )
    }
}
