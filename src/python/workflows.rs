use std::collections::BTreeMap;

use pyo3::{
    exceptions::PyValueError,
    inspect::PyStaticExpr,
    prelude::*,
    types::{PyAny, PyDict},
};

use super::{
    calibrations::{PyReconstructionSelection, parse_reconstruction},
    execution::PythonExecution,
    lumi::lumi::PyFluxHistograms,
    runs::{PyRunProvenance, PyRunSet},
    tuple::TypedTuple,
};
use crate::{Id, LuminosityQuery, LuminosityResult, RunNumber, Workflows};

struct LadduLuminosity(Py<PyAny>);

impl<'py> IntoPyObject<'py> for LadduLuminosity {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;
    const OUTPUT_TYPE: PyStaticExpr = pyo3::type_hint_identifier!("laddu", "Luminosity");

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        Ok(self.0.into_bound(py))
    }
}

/// Canonical GlueX workflows bound to one source generation.
#[pyclass(name = "Workflows", module = "gluex", frozen)]
pub struct PyWorkflows(pub(crate) Workflows);

#[pymethods]
impl PyWorkflows {
    /// Build a lazy luminosity request from a resolved RunSet and explicit reconstruction.
    #[pyo3(signature = (runs, *, reconstruction: "CalibratedRunPeriod | RESTVersionSelection | ReconstructionSelection | dict[RunPeriod | str, int | RESTVersionSelection]", edges))]
    fn luminosity(
        &self,
        runs: &PyRunSet,
        reconstruction: &Bound<'_, PyAny>,
        edges: Vec<f64>,
    ) -> PyResult<PyLuminosityQuery> {
        Ok(PyLuminosityQuery(self.0.luminosity(
            &runs.0,
            parse_reconstruction(reconstruction)?,
            edges,
        )))
    }

    fn __repr__(&self) -> &'static str {
        "Workflows(luminosity=available)"
    }
}

/// Future home of experiment-specific artifact operations.
///
/// This namespace is intentionally descriptive only; no conversion operation
/// is implemented yet.
#[pyclass(name = "Operations", module = "gluex", frozen)]
pub struct PyOperations;

#[pymethods]
impl PyOperations {
    fn __repr__(&self) -> &'static str {
        "Operations(future experiment conversion home; no conversions available)"
    }
}

/// Lazy canonical luminosity request; strict missing-data behavior is the default.
#[pyclass(name = "LuminosityQuery", module = "gluex", frozen)]
pub struct PyLuminosityQuery(pub(crate) LuminosityQuery);

#[pymethods]
impl PyLuminosityQuery {
    #[pyo3(signature = (*, enabled=true))]
    fn coherent_peak(&self, enabled: bool) -> Self {
        Self(self.0.with_coherent_peak(enabled))
    }

    /// Select runs with a known coherent beam and report noncoherent exclusions.
    #[pyo3(signature = (*, enabled=true))]
    fn polarized(&self, enabled: bool) -> Self {
        Self(self.0.with_polarized(enabled))
    }

    /// Exclude and report genuinely missing inputs instead of rejecting the result.
    fn report_missing(&self) -> Self {
        Self(self.0.report_missing())
    }

    /// Substitute an explicitly chosen run when a selected run lacks luminosity inputs.
    #[pyo3(signature = (*, run))]
    fn fallback_to(&self, run: RunNumber) -> Self {
        Self(self.0.fallback_to(run))
    }

    /// Return an immutable request with a timeout in seconds.
    #[pyo3(signature = (*, seconds))]
    fn timeout(&self, seconds: f64) -> PyResult<Self> {
        Ok(Self(
            self.0.with_timeout(super::execution::timeout(seconds)?),
        ))
    }

    /// Compute the canonical derived quantity while releasing the GIL.
    fn compute(&self, py: Python<'_>) -> PyResult<PyLuminosityResult> {
        PythonExecution::execute(py, &self.0, LuminosityQuery::collect).map(PyLuminosityResult)
    }

    fn __repr__(&self) -> &'static str {
        "LuminosityQuery(lazy=True)"
    }
}

/// Completed canonical luminosity histograms and retained evidence.
#[pyclass(name = "LuminosityResult", module = "gluex", frozen)]
pub struct PyLuminosityResult(LuminosityResult);

#[pymethods]
impl PyLuminosityResult {
    #[getter]
    fn histograms(&self) -> PyFluxHistograms {
        PyFluxHistograms(self.0.histograms().clone())
    }

    /// Tagged-luminosity counting errors per energy bin, in inverse picobarns.
    #[getter]
    fn counting_errors(&self) -> Vec<f64> {
        self.0.counting_errors().to_vec()
    }

    /// Per-bin luminosity shifts for a one-sigma increase in each CCDB density assignment.
    #[getter]
    fn target_density_shifts(&self) -> BTreeMap<Id, Vec<f64>> {
        self.0.target_density_shifts().clone()
    }

    /// Integrate whole energy bins in GeV and return a laddu luminosity in inverse picobarns.
    /// Pass the same source ID when the total uncertainty should be fully correlated.
    #[pyo3(signature = (*, energy_range, source_id=None))]
    fn to_laddu(
        &self,
        py: Python<'_>,
        energy_range: (f64, f64),
        source_id: Option<u64>,
    ) -> PyResult<LadduLuminosity> {
        // Python laddu allocates its own IDs in the upper half of u64.
        let source_id = source_id.unwrap_or_else(|| fastrand::u64(1..(1_u64 << 63)));
        let exposure = self
            .0
            .to_laddu(energy_range, Some(source_id))
            .map_err(|err| PyValueError::new_err(err.to_string()))?;
        let laddu = py.import("laddu")?;
        let unit = laddu.getattr("AreaUnit")?.getattr("PICOBARN")?;
        let exposure = laddu
            .getattr("Luminosity")?
            .call1((exposure.value(), unit))?
            .call_method1(
                "with_relative_uncertainty",
                (exposure.relative_uncertainty(), source_id),
            )?;
        Ok(LadduLuminosity(exposure.unbind()))
    }

    #[getter]
    fn report(&self) -> PyLuminosityReport {
        PyLuminosityReport(self.0.report().clone())
    }

    #[getter]
    fn provenance(&self) -> PyLuminosityProvenance {
        PyLuminosityProvenance(self.0.provenance().clone())
    }

    fn __repr__(&self) -> String {
        format!(
            "LuminosityResult(used_runs={}, procedure_version={:?})",
            self.0.report().used_runs().len(),
            self.0.provenance().procedure_version()
        )
    }
}

#[pyclass(name = "LuminosityReport", module = "gluex", frozen)]
pub struct PyLuminosityReport(pub(crate) crate::LuminosityReport);

#[pymethods]
impl PyLuminosityReport {
    #[getter]
    fn selected_runs(&self) -> TypedTuple<RunNumber> {
        TypedTuple(self.0.selected_runs().to_vec())
    }
    #[getter]
    fn used_runs(&self) -> TypedTuple<RunNumber> {
        TypedTuple(self.0.used_runs().to_vec())
    }
    #[getter]
    fn excluded_runs(&self) -> TypedTuple<(RunNumber, String)> {
        TypedTuple(self.0.excluded_runs().to_vec())
    }
    #[getter]
    fn substitutions(&self) -> TypedTuple<(RunNumber, RunNumber)> {
        TypedTuple(self.0.substitutions().to_vec())
    }
    #[getter]
    fn complete(&self) -> bool {
        self.0.complete()
    }
}

#[pyclass(name = "LuminosityProvenance", module = "gluex", frozen)]
pub struct PyLuminosityProvenance(pub(crate) crate::LuminosityProvenance);

#[pymethods]
impl PyLuminosityProvenance {
    #[getter]
    fn runs(&self) -> PyRunProvenance {
        PyRunProvenance(self.0.runs().clone())
    }
    #[getter]
    fn rcdb_source(&self) -> &str {
        self.0.rcdb_source()
    }
    #[getter]
    fn ccdb_source(&self) -> &str {
        self.0.ccdb_source()
    }
    #[getter]
    fn requested_reconstruction(&self) -> PyReconstructionSelection {
        PyReconstructionSelection(self.0.requested_reconstruction().clone())
    }
    #[getter]
    fn calibration_default_as_of(&self) -> chrono::DateTime<chrono::Utc> {
        self.0.calibration_default_as_of()
    }
    #[getter]
    fn procedure_version(&self) -> &str {
        self.0.procedure_version()
    }
    #[getter]
    fn procedure_status(&self) -> &str {
        self.0.procedure_status()
    }
    #[getter]
    fn references(&self) -> TypedTuple<String> {
        TypedTuple(
            self.0
                .references()
                .iter()
                .map(ToString::to_string)
                .collect(),
        )
    }
    #[getter]
    fn assumptions(&self) -> TypedTuple<String> {
        TypedTuple(
            self.0
                .assumptions()
                .iter()
                .map(ToString::to_string)
                .collect(),
        )
    }
    #[getter]
    fn exceptions(&self) -> TypedTuple<String> {
        TypedTuple(
            self.0
                .exceptions()
                .iter()
                .map(ToString::to_string)
                .collect(),
        )
    }
    #[getter]
    fn validation_gaps(&self) -> TypedTuple<String> {
        TypedTuple(
            self.0
                .validation_gaps()
                .iter()
                .map(ToString::to_string)
                .collect(),
        )
    }
    #[getter]
    fn missing_policy(&self) -> &str {
        self.0.missing_policy().as_str()
    }
    #[getter]
    fn coherent_peak(&self) -> bool {
        self.0.coherent_peak()
    }
    #[getter]
    fn polarized(&self) -> bool {
        self.0.polarized()
    }
    #[getter]
    fn resolved_reconstruction(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let result = PyDict::new(py);
        for (period, context) in self.0.resolved_reconstruction() {
            result.set_item(
                period.short_name(),
                (context.variation.clone(), context.timestamp),
            )?;
        }
        Ok(result.unbind())
    }
    fn __repr__(&self) -> String {
        format!("{:?}", self.0)
    }
}
