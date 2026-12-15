use std::path::Path;

use pyo3::{
    exceptions::PyRuntimeError, ffi::c_str, prelude::*, sync::PyOnceLock, types::IntoPyDict,
};

use crate::io::{ROOT_BATCH_ROWS, proton_mass, stage_output};

fn backend(py: Python<'_>) -> PyResult<&Bound<'_, PyModule>> {
    static MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
    let module = MODULE.get_or_try_init(py, || {
        PyModule::from_code(
            py,
            c_str!(include_str!("amptools_root.py")),
            c"gluex/_amptools_root.py",
            c"gluex._amptools_root",
        )
        .map(Bound::unbind)
    })?;
    Ok(module.bind(py))
}

pub(super) fn read(
    path: &Path,
    plan: &Bound<'_, PyAny>,
    names: Option<&[String]>,
    tree: &str,
    pol_in_beam: bool,
    weight_branch: Option<&str>,
) -> PyResult<Option<Py<PyAny>>> {
    let module = backend(plan.py())?;
    if !module.getattr("available")?.is_truthy()? {
        return Ok(None);
    }
    let chunk_size = plan
        .getattr("chunk_size")?
        .extract::<Option<usize>>()?
        .unwrap_or(ROOT_BATCH_ROWS)
        .clamp(1, ROOT_BATCH_ROWS);
    let kwargs = [("pol_in_beam", pol_in_beam)].into_py_dict(plan.py())?;
    kwargs.set_item("weight_branch", weight_branch)?;
    Ok(Some(
        module
            .call_method(
                "read_batches",
                (path, names, tree, chunk_size, proton_mass()),
                Some(&kwargs),
            )?
            .unbind(),
    ))
}

pub(super) fn write(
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
