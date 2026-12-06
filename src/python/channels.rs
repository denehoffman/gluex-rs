#[pyo3::pymodule(submodule)]
pub(crate) mod channels {
    use std::{collections::BTreeMap, path::PathBuf};

    use laddu::prelude::Vec4;
    use pyo3::{
        exceptions::{PyOSError, PyTypeError, PyValueError},
        inspect::{PyStaticExpr, PyStaticOperator},
        prelude::*,
    };

    use crate::{
        channels::{Reaction, ReactionError, ReactionSlot, ReactionStep},
        python::core::PyParticle,
    };

    struct ChannelResult(Py<PyAny>);

    impl<'py> IntoPyObject<'py> for ChannelResult {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;
        const OUTPUT_TYPE: PyStaticExpr = pyo3::type_hint_identifier!("laddu", "Channel");

        fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
            Ok(self.0.into_bound(py))
        }
    }

    struct Binding(Vec4);

    impl<'a, 'py> FromPyObject<'a, 'py> for Binding {
        type Error = PyErr;
        const INPUT_TYPE: PyStaticExpr = PyStaticExpr::BinOp {
            left: &pyo3::type_hint_identifier!("builtins", "str"),
            op: PyStaticOperator::BitOr,
            right: &pyo3::type_hint_identifier!("laddu", "Vec4"),
        };

        fn extract(value: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
            if let Ok(column) = value.extract::<String>() {
                return Ok(Self(Vec4::event(&column)));
            }
            let laddu = value.py().import("laddu")?;
            if !value.is_instance(&laddu.getattr("Vec4")?)? {
                return Err(PyTypeError::new_err(
                    "a momentum binding must be a column name or laddu.Vec4",
                ));
            }
            let json: String = value.call_method0("to_json")?.extract()?;
            serde_json::from_str(&json)
                .map(Self)
                .map_err(|error| PyValueError::new_err(error.to_string()))
        }
    }

    /// An inspectable GlueX reaction with resolved particle slots and decay steps.
    #[pyclass(name = "Reaction", module = "gluex.channels", frozen)]
    pub(crate) struct PyReaction(pub(crate) Reaction);

    #[pymethods]
    impl PyReaction {
        /// Construct one reaction from config text, a bare production string, or a file.
        #[new]
        #[pyo3(signature = (text=None, *, path=None, reaction=None))]
        fn new(
            text: Option<&str>,
            path: Option<PathBuf>,
            reaction: Option<usize>,
        ) -> PyResult<Self> {
            let result = match (text, path) {
                (Some(text), None) => Reaction::from_text(text, reaction),
                (None, Some(path)) => Reaction::from_path(path, reaction),
                _ => return Err(PyTypeError::new_err("supply exactly one of text or path")),
            };
            result.map(Self).map_err(reaction_error)
        }

        #[getter]
        fn number(&self) -> usize {
            self.0.number()
        }

        #[getter]
        fn name(&self) -> Option<&str> {
            self.0.name()
        }

        #[getter]
        fn flags(&self) -> Option<&str> {
            self.0.flags()
        }

        #[getter]
        fn source(&self) -> &str {
            self.0.source()
        }

        #[getter]
        fn source_path(&self) -> Option<PathBuf> {
            self.0.source_path().map(std::path::Path::to_owned)
        }

        #[getter]
        fn slots(&self) -> Vec<PyReactionSlot> {
            self.0.slots().iter().cloned().map(PyReactionSlot).collect()
        }

        #[getter]
        fn steps(&self) -> Vec<PyReactionStep> {
            self.0.steps().iter().cloned().map(PyReactionStep).collect()
        }

        /// Build a laddu analysis channel. Binding keys are reaction slot names.
        #[pyo3(signature = (*, bindings=None))]
        fn to_laddu(
            &self,
            py: Python<'_>,
            bindings: Option<BTreeMap<String, Binding>>,
        ) -> PyResult<ChannelResult> {
            let bindings = bindings
                .unwrap_or_default()
                .into_iter()
                .map(|(name, binding)| (name, binding.0))
                .collect();
            let channel = self.0.to_laddu(&bindings).map_err(reaction_error)?;
            let json = serde_json::to_string(&channel)
                .map_err(|error| PyValueError::new_err(error.to_string()))?;
            let channel = py
                .import("laddu")?
                .getattr("Channel")?
                .call_method1("from_json", (json,))?;
            Ok(ChannelResult(channel.unbind()))
        }

        fn __repr__(&self) -> String {
            format!(
                "Reaction(number={}, name={:?}, steps={})",
                self.0.number(),
                self.0.name(),
                self.0.steps().len()
            )
        }
    }

    /// A stable named particle slot in a GlueX reaction.
    #[pyclass(name = "ReactionSlot", module = "gluex.channels", frozen)]
    pub(crate) struct PyReactionSlot(ReactionSlot);

    #[pymethods]
    impl PyReactionSlot {
        #[getter]
        fn name(&self) -> &str {
            self.0.name()
        }

        #[getter]
        fn particle(&self) -> Option<PyParticle> {
            self.0.particle().map(PyParticle)
        }

        #[getter]
        fn missing(&self) -> bool {
            self.0.missing()
        }

        #[getter]
        fn position(&self) -> Option<(usize, usize)> {
            self.0.position()
        }
    }

    /// One production or decay step of a GlueX reaction.
    #[pyclass(name = "ReactionStep", module = "gluex.channels", frozen)]
    pub(crate) struct PyReactionStep(ReactionStep);

    #[pymethods]
    impl PyReactionStep {
        #[getter]
        fn parent(&self) -> Option<&str> {
            self.0.parent()
        }

        #[getter]
        fn products(&self) -> &[String] {
            self.0.products()
        }

        #[getter]
        fn default_decay(&self) -> bool {
            self.0.default_decay()
        }
    }

    fn reaction_error(error: ReactionError) -> PyErr {
        match error {
            ReactionError::Read { .. } => PyOSError::new_err(error.to_string()),
            _ => PyValueError::new_err(error.to_string()),
        }
    }
}
