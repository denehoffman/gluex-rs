use std::path::PathBuf;

use laddu::prelude::Estimate;
use parking_lot::Mutex;
use pyo3::{
    exceptions::{PyFileNotFoundError, PyKeyError, PyOSError, PyRuntimeError, PyValueError},
    prelude::*,
    types::PyDict,
};

use super::laddu_types::LadduOutput;
use crate::pdg::{PdgSource, PdgSourceError};

fn python_error(error: PdgSourceError) -> PyErr {
    use pdg_rs::PdgError;
    let message = error.to_string();
    match error {
        PdgSourceError::MissingQuantity(_) | PdgSourceError::MissingMeasurement { .. } => {
            PyKeyError::new_err(message)
        }
        PdgSourceError::InvalidIdentifier(_)
        | PdgSourceError::AmbiguousQuantity(_)
        | PdgSourceError::MeasurementEdition { .. }
        | PdgSourceError::MeasurementJson(_)
        | PdgSourceError::SnapshotMismatch
        | PdgSourceError::NotPointEstimate(_)
        | PdgSourceError::AsymmetricUncertainty(_)
        | PdgSourceError::Estimate(_) => PyValueError::new_err(message),
        PdgSourceError::Database(
            PdgError::DatabaseFileMissing(_) | PdgError::OfflineDatabaseMissing(_),
        ) => PyFileNotFoundError::new_err(format!(
            "{message}. Supply an existing PDG SQLite file or pass download=True to this open() call to populate the missing file. Clear PDG_RS_OFFLINE if it is set."
        )),
        PdgSourceError::Io(_) => PyOSError::new_err(message),
        PdgSourceError::Database(_) => PyRuntimeError::new_err(message),
    }
}

fn python_estimate(py: Python<'_>, estimate: &Estimate) -> PyResult<LadduOutput<Estimate>> {
    let kwargs = PyDict::new(py);
    kwargs.set_item("standard_error", estimate.standard_error())?;
    kwargs.set_item("source_id", estimate.source_id())?;
    let estimate = py
        .import("laddu")?
        .getattr("Estimate")?
        .call((estimate.value(),), Some(&kwargs))?;
    Ok(LadduOutput::new(estimate))
}

#[pyo3::pymodule(submodule)]
pub(crate) mod pdg {
    use pyo3::prelude::*;

    use super::{Estimate, LadduOutput, Mutex, PathBuf, PdgSource, python_error, python_estimate};

    #[pymodule_export]
    use crate::pdg::{PdgMeasurement, PdgQuantity, PdgSnapshot};

    #[pyclass(name = "PdgSource", module = "gluex.pdg", frozen, skip_from_py_object)]
    /// A reusable, read-only PDG snapshot.
    struct PyPdgSource(Mutex<PdgSource>);

    #[pymethods]
    impl PyPdgSource {
        #[getter]
        fn path(&self) -> PathBuf {
            self.0.lock().path()
        }

        #[getter]
        fn snapshot(&self) -> PdgSnapshot {
            self.0.lock().snapshot().clone()
        }

        /// Retrieve the exact quantity using its edition-qualified PDG identifier.
        fn quantity(&self, py: Python<'_>, pdgid: &str) -> PyResult<PdgQuantity> {
            py.detach(|| self.0.lock().quantity(pdgid))
                .map_err(python_error)
        }

        /// List individual values attached directly to the exact Listings quantity.
        fn measurements(&self, py: Python<'_>, pdgid: &str) -> PyResult<Vec<PdgMeasurement>> {
            py.detach(|| self.0.lock().measurements(pdgid))
                .map_err(python_error)
        }
    }

    #[pymethods]
    impl PdgQuantity {
        /// Convert a point value with a symmetric uncertainty to a laddu estimate.
        #[pyo3(name = "to_laddu")]
        fn py_to_laddu(&self, py: Python<'_>) -> PyResult<LadduOutput<Estimate>> {
            python_estimate(py, &self.to_laddu().map_err(python_error)?)
        }
    }

    #[pymethods]
    impl PdgMeasurement {
        /// Convert a point value with a symmetric uncertainty to a laddu estimate.
        #[pyo3(name = "to_laddu")]
        fn py_to_laddu(&self, py: Python<'_>) -> PyResult<LadduOutput<Estimate>> {
            python_estimate(py, &self.to_laddu().map_err(python_error)?)
        }

        /// Serialize the measurement, citation, and snapshot identifiers to JSON.
        #[pyo3(name = "to_json")]
        fn py_to_json(&self) -> PyResult<String> {
            self.to_json().map_err(python_error)
        }

        /// Load the saved measurement. If a source is supplied, verify its pin and read from SQLite.
        #[staticmethod]
        #[pyo3(name = "from_json", signature = (text, *, source = None))]
        fn py_from_json(
            py: Python<'_>,
            text: &str,
            source: Option<&PyPdgSource>,
        ) -> PyResult<Self> {
            py.detach(|| {
                let source = source.map(|source| source.0.lock());
                Self::from_json(text, source.as_deref())
            })
            .map_err(python_error)
        }
    }

    /// Open an explicit SQLite snapshot or reuse the cached default snapshot.
    ///
    /// Pass `download=True` to populate a missing file with the default snapshot.
    /// Existing files are opened in place.
    #[pyfunction]
    #[pyo3(signature = (snapshot = None, *, download = false))]
    fn open(py: Python<'_>, snapshot: Option<PathBuf>, download: bool) -> PyResult<PyPdgSource> {
        py.detach(|| PdgSource::open(snapshot.as_deref(), download))
            .map(|database| PyPdgSource(Mutex::new(database)))
            .map_err(python_error)
    }
}
