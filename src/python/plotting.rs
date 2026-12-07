use std::collections::BTreeMap;

use laddu::prelude::Vec4;
use pyo3::{
    ffi::c_str,
    prelude::*,
    sync::PyOnceLock,
    types::{PyDict, PyDictMethods, PyModuleMethods},
};

use crate::python::{
    channels::channels::PyReaction,
    laddu_types::{from_json, value_error},
};

fn backend(py: Python<'_>) -> PyResult<&Bound<'_, PyModule>> {
    static MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
    let module = MODULE.get_or_try_init(py, || {
        let module = PyModule::from_code(
            py,
            c_str!(include_str!("plotting_impl.py")),
            c"gluex/_plotting.py",
            c"gluex._plotting",
        )?;
        module.add_function(wrap_pyfunction!(resolve_vectors, &module)?)?;
        Ok::<_, PyErr>(module.unbind())
    })?;
    Ok(module.bind(py))
}

#[pyfunction]
fn resolve_vectors<'py>(
    py: Python<'py>,
    reaction: &PyReaction,
    names: Vec<String>,
    available: Vec<String>,
) -> PyResult<Bound<'py, PyDict>> {
    let channel = if names.iter().any(|name| !available.contains(name)) {
        let bindings: BTreeMap<_, _> = reaction
            .0
            .slots()
            .iter()
            .map(|slot| slot.name())
            .filter(|name| available.iter().any(|column| column == name))
            .map(|name| (name.to_owned(), Vec4::event(name)))
            .collect();
        Some(reaction.0.to_laddu(&bindings).map_err(value_error)?)
    } else {
        None
    };
    let vectors = PyDict::new(py);
    for name in names {
        let vector = match &channel {
            Some(channel) => channel.p4(&name).map_err(value_error)?,
            None => Vec4::event(&name),
        };
        vectors.set_item(name, from_json::<Vec4>(py, &vector)?.into_pyobject(py)?)?;
    }
    Ok(vectors)
}

#[pyo3::pymodule(name = "_plotting", submodule)]
pub(crate) mod plotting {
    use pyo3::{inspect::PyStaticExpr, prelude::*, types::PyDict};

    use crate::python::{channels::channels::PyReaction, io::io::DatasetInput};

    struct Axes(Py<PyAny>);
    struct Figure(Py<PyAny>);

    impl<'py> FromPyObject<'_, 'py> for Axes {
        type Error = PyErr;
        const INPUT_TYPE: PyStaticExpr = pyo3::type_hint_identifier!("matplotlib.axes", "Axes");

        fn extract(value: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            Ok(Self(value.to_owned().unbind()))
        }
    }

    impl<'py> IntoPyObject<'py> for Axes {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;
        const OUTPUT_TYPE: PyStaticExpr = pyo3::type_hint_identifier!("matplotlib.axes", "Axes");

        fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
            Ok(self.0.into_bound(py))
        }
    }

    impl<'py> IntoPyObject<'py> for Figure {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;
        const OUTPUT_TYPE: PyStaticExpr =
            pyo3::type_hint_identifier!("matplotlib.figure", "Figure");

        fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
            Ok(self.0.into_bound(py))
        }
    }

    /// Plot kinematic-fit chi-squared per degree of freedom for Analysis Tree combinations.
    ///
    /// The optional cut is drawn as a line. By default each valid combination
    /// counts once. The legend shows invalid rows, underflow, and overflow.
    /// Install `gluex-rs[plots]` to use this function.
    #[pyfunction]
    #[pyo3(signature = (data, *, mc=None, cut=None, bins=60, range=None, weighted=false, normalize=false, ax=None))]
    #[allow(clippy::too_many_arguments)]
    fn plot_kinfit_quality(
        py: Python<'_>,
        data: DatasetInput,
        mc: Option<DatasetInput>,
        cut: Option<f64>,
        bins: usize,
        range: Option<(f64, f64)>,
        weighted: bool,
        normalize: bool,
        ax: Option<Axes>,
    ) -> PyResult<Axes> {
        let kwargs = PyDict::new(py);
        kwargs.set_item("cut", cut)?;
        kwargs.set_item("bins", bins)?;
        kwargs.set_item("limits", range)?;
        kwargs.set_item("weighted", weighted)?;
        kwargs.set_item("normalize", normalize)?;
        kwargs.set_item("ax", ax.map(|ax| ax.0))?;
        Ok(Axes(
            super::backend(py)?
                .call_method(
                    "plot_kinfit_quality",
                    (data.0, mc.map(|data| data.0)),
                    Some(&kwargs),
                )?
                .unbind(),
        ))
    }

    /// Plot invariant masses of selected final-state combinations in one figure.
    ///
    /// By default plot every subset of two or more final-state leaves. Select
    /// named slots with `particles` and combination sizes with `sizes`. An
    /// explicit `range` applies to every panel. Each legend shows invalid
    /// rows, underflow, and overflow. Install `gluex-rs[plots]` to use this
    /// function.
    #[pyfunction]
    #[pyo3(signature = (data, reaction, *, mc=None, particles=None, sizes=None, bins=60, range=None, beam_energy_max=None, weighted=false, normalize=false))]
    #[allow(clippy::too_many_arguments)]
    fn plot_mass_combinations(
        py: Python<'_>,
        data: DatasetInput,
        reaction: Py<PyReaction>,
        mc: Option<DatasetInput>,
        particles: Option<Vec<String>>,
        sizes: Option<Vec<usize>>,
        bins: usize,
        range: Option<(f64, f64)>,
        beam_energy_max: Option<f64>,
        weighted: bool,
        normalize: bool,
    ) -> PyResult<Figure> {
        let kwargs = PyDict::new(py);
        kwargs.set_item("particles", particles)?;
        kwargs.set_item("sizes", sizes)?;
        kwargs.set_item("bins", bins)?;
        kwargs.set_item("limits", range)?;
        kwargs.set_item("beam_energy_max", beam_energy_max)?;
        kwargs.set_item("weighted", weighted)?;
        kwargs.set_item("normalize", normalize)?;
        Ok(Figure(
            super::backend(py)?
                .call_method(
                    "plot_mass_combinations",
                    (data.0, reaction, mc.map(|data| data.0)),
                    Some(&kwargs),
                )?
                .unbind(),
        ))
    }
}
