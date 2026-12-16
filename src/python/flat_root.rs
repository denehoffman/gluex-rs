use std::path::Path;

use pyo3::{
    exceptions::{PyRuntimeError, PyValueError},
    ffi::c_str,
    prelude::*,
    sync::PyOnceLock,
    types::IntoPyDict,
};

use crate::io::{FsRootLayout, ROOT_BATCH_ROWS, proton_mass, stage_output};

fn backend(py: Python<'_>) -> PyResult<&Bound<'_, PyModule>> {
    static MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
    let module = MODULE.get_or_try_init(py, || {
        PyModule::from_code(
            py,
            c_str!(include_str!("flat_root.py")),
            c"gluex/_flat_root.py",
            c"gluex._flat_root",
        )
        .map(Bound::unbind)
    })?;
    Ok(module.bind(py))
}

pub(super) fn amptools_reader<'py>(
    py: Python<'py>,
    names: Option<&[String]>,
    tree: &str,
    pol_in_beam: bool,
    weight_branch: Option<&str>,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    let module = backend(py)?;
    if !module.getattr("available")?.is_truthy()? {
        return Ok(None);
    }
    module
        .call_method(
            "AmpToolsReader",
            (tree, weight_branch, proton_mass(), ROOT_BATCH_ROWS, names),
            Some(&[("pol_in_beam", pol_in_beam)].into_py_dict(py)?),
        )
        .map(Some)
}

#[pyclass(frozen)]
struct FsRootNames(FsRootLayout);

#[pymethods]
impl FsRootNames {
    fn __call__(&self, branches: Vec<String>) -> PyResult<Vec<String>> {
        self.0
            .input_names(branches.iter().map(String::as_str))
            .map_err(PyValueError::new_err)
    }
}

pub(super) fn fsroot_reader<'py>(
    py: Python<'py>,
    layout: &FsRootLayout,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    let module = backend(py)?;
    if !module.getattr("available")?.is_truthy()? {
        return Ok(None);
    }
    module
        .call_method(
            "FsRootReader",
            (
                &layout.tree,
                layout.weight_branch.as_deref(),
                proton_mass(),
                ROOT_BATCH_ROWS,
                FsRootNames(layout.clone()),
            ),
            Some(&[("prefix", &layout.prefix)].into_py_dict(py)?),
        )
        .map(Some)
}

pub(super) fn write_amptools(
    path: &Path,
    batches: &Bound<'_, PyAny>,
    schema: &Bound<'_, PyAny>,
    names: Option<&[String]>,
    tree: &str,
    pol_in_beam: bool,
) -> PyResult<()> {
    let module = backend(batches.py())?;
    let temporary = stage_output(path, ".gluex-amptools-")
        .map_err(|error| PyRuntimeError::new_err(format!("{}: {error}", path.display())))?
        .into_temp_path();
    module.call_method(
        "write_tree",
        (temporary.as_ref() as &Path, batches, schema, names, tree),
        Some(&[("pol_in_beam", pol_in_beam)].into_py_dict(batches.py())?),
    )?;
    temporary
        .persist(path)
        .map_err(|error| PyRuntimeError::new_err(format!("{}: {error}", path.display())))?;
    Ok(())
}
