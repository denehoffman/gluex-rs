mod amptools;
mod amptools_root;
mod analysis_tree;
mod calibrations;
mod ccdb;
mod channels;
mod core;
mod dataframe;
mod datasets;
mod exceptions;
mod execution;
mod generation;
mod io;
mod laddu_types;
mod lumi;
mod mc_link;
mod moments;
mod pdg;
mod plotting;
mod pwa;
mod raw;
mod rcdb;
mod root_tree;
mod run_plan;
mod runs;
mod session;
mod systematics;
mod thrown_tree;
mod tuple;
mod workflows;

use pyo3::prelude::*;

#[pyfunction]
fn _console_main(py: Python<'_>) -> PyResult<u8> {
    let args: Vec<String> = py.import("sys")?.getattr("argv")?.extract()?;
    Ok(crate::cli::exit_code_with_args(args))
}

#[pyo3::pymodule(name = "gluex")]
mod gluex {
    use pyo3::types::PyAnyMethods;

    #[pymodule_export]
    use super::_console_main;
    #[pymodule_export]
    use super::amptools::amptools;
    #[pymodule_export]
    use super::ccdb::ccdb;
    #[pymodule_export]
    use super::channels::channels;
    #[pymodule_export]
    use super::core::{
        PyCalibratedRunPeriod, PyCharge, PyDetectorSystem, PyHistogram, PyParticle, PyPolarization,
        PyRESTVersionSelection, PyRunPeriod, parse_timestamp,
    };
    #[pymodule_export]
    use super::datasets::datasets;
    #[pymodule_export]
    use super::exceptions::{
        CancellationError, ConfigurationError, DatabaseTimeoutError, DecodeError,
        MissingCapabilityError, MissingDataError, QueryError,
    };
    #[pymodule_export]
    use super::generation::generation;
    #[pymodule_export]
    use super::io::io;
    #[pymodule_export]
    use super::lumi::lumi;
    #[pymodule_export]
    use super::moments::moments;
    #[pymodule_export]
    use super::pdg::pdg;
    #[pymodule_export]
    use super::plotting::plotting;
    #[pymodule_export]
    use super::pwa::pwa;
    #[pymodule_export]
    use super::rcdb::rcdb;
    #[pymodule_export]
    use super::systematics::systematics;

    #[pymodule_export]
    use super::session::{
        PyCacheInfo, PyCapabilities, PyDisabled, PyGlueX, PySources, connect, open,
    };

    #[pymodule_export]
    use super::runs::{
        PyConditionCatalog, PyConditionDefinition, PyConditionOmission, PyConditionProvenance,
        PyConditionQuery, PyConditionReport, PyConditionResults, PyConditionStream,
        PyMissingDataConfig, PyRunAccounting, PyRunAliases, PyRunOmission, PyRunOmissionReason,
        PyRunPredicate, PyRunProvenance, PyRunQuery, PyRunReport, PyRunSelection, PyRunSet,
        PyRunStream, PyRuns, PySourceIdentity,
    };

    #[pymodule_export]
    use super::calibrations::{
        PyCalibratedRunSelection, PyCalibrationCatalog, PyCalibrationColumn,
        PyCalibrationDirectory, PyCalibrationEntry, PyCalibrationPayload, PyCalibrationProvenance,
        PyCalibrationQuery, PyCalibrationReport, PyCalibrationResults, PyCalibrationSelection,
        PyCalibrationSeries, PyCalibrationStream, PyCalibrationTable, PyCalibrationTableResults,
        PyCalibrationTablesQuery, PyReconstructionSelection,
    };

    #[pymodule_export]
    use super::raw::{PyRawColumn, PyRawResults, PyRawRow};
    #[pymodule_export]
    use super::workflows::{
        PyLuminosityProvenance, PyLuminosityQuery, PyLuminosityReport, PyLuminosityResult,
        PyOperations, PyWorkflows,
    };

    #[pymodule_export]
    const DISABLED: super::session::PyDisabled = super::session::PyDisabled;

    #[allow(non_upper_case_globals)]
    #[pymodule_export]
    const __version__: &str = env!("CARGO_PKG_VERSION");

    #[pymodule_init]
    fn init(module: &pyo3::Bound<'_, pyo3::types::PyModule>) -> pyo3::PyResult<()> {
        let modules = module.py().import("sys")?.getattr("modules")?;
        for name in [
            "amptools",
            "ccdb",
            "channels",
            "datasets",
            "generation",
            "io",
            "lumi",
            "moments",
            "pdg",
            "pwa",
            "rcdb",
            "systematics",
        ] {
            modules.set_item(format!("gluex.{name}"), module.getattr(name)?)?;
        }
        modules.set_item("gluex.gluex._plotting", module.getattr("_plotting")?)?;
        Ok(())
    }
}
