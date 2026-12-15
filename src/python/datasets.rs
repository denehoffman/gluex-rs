#[pyo3::pymodule(submodule)]
pub(crate) mod datasets {
    use std::{io, path::PathBuf};

    use pyo3::{exceptions::PyValueError, prelude::*};

    use crate::{
        RunNumber,
        datasets::{DatasetPathError, Production},
        python::core::PyRunPeriod,
    };

    /// A local or mounted GlueX analysis production.
    #[pyclass(name = "Production", module = "gluex.datasets", frozen)]
    struct PyProduction(Production);

    #[pymethods]
    impl PyProduction {
        #[new]
        #[pyo3(signature = (*, root, period, version))]
        fn new(root: PathBuf, period: &PyRunPeriod, version: usize) -> Self {
            Self(Production::new(root, period.0, version))
        }

        #[getter]
        fn root(&self) -> PathBuf {
            self.0.root().to_owned()
        }

        #[getter]
        fn period(&self) -> PyRunPeriod {
            PyRunPeriod(self.0.period())
        }

        #[getter]
        fn version(&self) -> usize {
            self.0.version()
        }

        /// Return merged data paths in run order. Omit runs to discover the available files.
        #[pyo3(signature = (*, stem, runs=None))]
        fn data(&self, stem: &str, runs: Option<Vec<RunNumber>>) -> PyResult<Vec<PathBuf>> {
            self.0.data(stem, runs.as_deref()).map_err(path_error)
        }

        /// Return accepted MC paths from the per-run flat_MC layout.
        #[pyo3(signature = (*, stem, tag, runs=None))]
        fn accepted_mc(
            &self,
            stem: &str,
            tag: &str,
            runs: Option<Vec<RunNumber>>,
        ) -> PyResult<Vec<PathBuf>> {
            self.0
                .accepted_mc(stem, tag, runs.as_deref())
                .map_err(path_error)
        }

        /// Return thrown MC paths from the per-run flat_MC layout.
        #[pyo3(signature = (*, tag, runs=None))]
        fn thrown_mc(&self, tag: &str, runs: Option<Vec<RunNumber>>) -> PyResult<Vec<PathBuf>> {
            self.0.thrown_mc(tag, runs.as_deref()).map_err(path_error)
        }

        /// Return (accepted, thrown) path pairs in run order for one MC campaign.
        ///
        /// Omit runs to require matching coverage across the two directories. With
        /// runs specified, check only those runs. Missing files raise FileNotFoundError
        /// listing the missing runs for each sample. Use gluex.io.read_linked_mc()
        /// on each pair to match events.
        #[pyo3(signature = (*, stem, tag, runs=None))]
        fn linked_mc(
            &self,
            stem: &str,
            tag: &str,
            runs: Option<Vec<RunNumber>>,
        ) -> PyResult<Vec<(PathBuf, PathBuf)>> {
            self.0
                .linked_mc(stem, tag, runs.as_deref())
                .map_err(path_error)
        }

        fn __repr__(&self) -> String {
            format!(
                "Production(root={:?}, period={:?}, version={})",
                self.0.root(),
                self.0.period().data_name(),
                self.0.version(),
            )
        }
    }

    fn path_error(error: DatasetPathError) -> PyErr {
        match &error {
            DatasetPathError::Access { source, .. } => io::Error::new(source.kind(), error).into(),
            _ => PyValueError::new_err(error.to_string()),
        }
    }
}
