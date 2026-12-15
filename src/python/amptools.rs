#[pyo3::pymodule(submodule)]
pub(crate) mod amptools {
    use std::{collections::HashMap, path::PathBuf};

    use laddu::prelude::CompiledModel;
    use pyo3::{
        inspect::{PyStaticExpr, PyStaticOperator},
        prelude::*,
        types::PyDict,
    };

    #[pymodule_export]
    use crate::amptools::{
        AmpToolsConfig, Amplitude, CoherentSum, Directive, Factor, Reaction, SourceLocation,
    };
    use crate::python::io::io::{FormatSpecResult, amptools_format};
    use crate::python::laddu_types::{LadduOutput, from_json, value_error};

    struct Models<'py>(Bound<'py, PyAny>);

    impl<'py> IntoPyObject<'py> for Models<'py> {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;
        const OUTPUT_TYPE: PyStaticExpr = PyStaticExpr::BinOp {
            left: &HashMap::<String, LadduOutput<CompiledModel>>::OUTPUT_TYPE,
            op: PyStaticOperator::BitOr,
            right: &LadduOutput::<CompiledModel>::OUTPUT_TYPE,
        };

        fn into_pyobject(self, _py: Python<'py>) -> PyResult<Self::Output> {
            Ok(self.0)
        }
    }

    #[pymethods]
    impl Reaction {
        /// Event format in this reaction's declared particle order (beam first in the config).
        ///
        /// The format enforces the declared count and uses the names expected
        /// by to_laddu. input_weight_branch selects a required Float_t branch
        /// on input. Output always uses Weight.
        #[pyo3(signature = (*, tree="kin", pol_in_beam=false, input_weight_branch=None))]
        fn event_format(
            &self,
            py: Python<'_>,
            tree: &str,
            pol_in_beam: bool,
            input_weight_branch: Option<String>,
        ) -> PyResult<FormatSpecResult> {
            let names = (1..self.particles.len())
                .map(|i| format!("final_{i}"))
                .collect();
            amptools_format(py, Some(names), tree, pol_in_beam, input_weight_branch)
        }
    }

    #[pymethods]
    impl AmpToolsConfig {
        /// Load an AmpTools config file and expand its includes, definitions and loops.
        #[new]
        fn new_py(path: PathBuf) -> PyResult<Self> {
            Self::new(path).map_err(value_error)
        }

        /// Return a reaction by name. Omit the name for a single-reaction config.
        ///
        /// Raises ValueError when the name is unknown or the config does not
        /// contain exactly one reaction and no name was given.
        #[pyo3(name = "reaction", signature = (name=None))]
        fn reaction_py(&self, name: Option<&str>) -> PyResult<Reaction> {
            self.reaction(name).cloned().map_err(value_error)
        }

        /// Build one native laddu model or a dict of models in reaction order.
        ///
        /// Include `reaction=` to select one model. The models use the `beam` and
        /// `final_1`, `final_2`, ... columns from the AmpTools reader. Parameter
        /// names are shared across models when the config constrains amplitudes.
        #[pyo3(name = "to_laddu", signature = (*, reaction=None))]
        fn to_laddu_py<'py>(
            &self,
            py: Python<'py>,
            reaction: Option<&str>,
        ) -> PyResult<Models<'py>> {
            let mut intensities = self.intensities(reaction).map_err(value_error)?.into_iter();
            if reaction.is_some() {
                let (source, intensity) = intensities.next().expect("requested one reaction");
                let model = from_json::<CompiledModel>(py, &intensity.to_graph())
                    .map_err(|error| value_error(format!("{}: {error}", source.location)))?;
                return Ok(Models(model.into_pyobject(py)?));
            }
            let models = PyDict::new(py);
            for (reaction, intensity) in intensities {
                let model = from_json::<CompiledModel>(py, &intensity.to_graph())
                    .map_err(|error| value_error(format!("{}: {error}", reaction.location)))?;
                models.set_item(&reaction.name, model)?;
            }
            Ok(Models(models.into_any()))
        }
    }
}
