#[pyo3::pymodule(submodule)]
pub(crate) mod moments {
    use laddu::prelude::{Channel, Expr};
    use pyo3::{
        exceptions::{PyImportError, PyModuleNotFoundError, PyTypeError, PyValueError},
        inspect::{PyStaticExpr, PyStaticOperator},
        prelude::*,
        types::PyDict,
    };

    use crate::{
        pwa::{TwoPseudoscalarOptions, daughter_pair, photoproduction_angles},
        python::{
            io::io::{DatasetInput, ExecutionInput},
            laddu_types::{LadduInput, Scalar, from_json, value_error},
            pwa::pwa::PyFrame,
            tuple::TypedTuple,
        },
    };

    struct EventsInput(Py<PyAny>);

    impl<'a, 'py> FromPyObject<'a, 'py> for EventsInput {
        type Error = PyErr;
        const INPUT_TYPE: PyStaticExpr = PyStaticExpr::BinOp {
            left: &PyStaticExpr::BinOp {
                left: &String::INPUT_TYPE,
                op: PyStaticOperator::BitOr,
                right: &TypedTuple::<String>::OUTPUT_TYPE,
            },
            op: PyStaticOperator::BitOr,
            right: &pyo3::type_hint_identifier!("momentous", "EventGrouping"),
        };

        fn extract(value: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
            Ok(Self(value.to_owned().unbind()))
        }
    }

    struct EventSampleResult(Py<PyAny>);

    impl<'py> IntoPyObject<'py> for EventSampleResult {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;
        const OUTPUT_TYPE: PyStaticExpr = pyo3::type_hint_identifier!("momentous", "EventSample");

        fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
            Ok(self.0.into_bound(py))
        }
    }

    fn default_events<'py>(dataset: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        let columns: Vec<String> = dataset.call_method0("column_names")?.extract()?;
        let scalars: Vec<String> = dataset.call_method0("scalar_names")?.extract()?;
        let has_exact = |name: &str| {
            columns.iter().any(|col| col == name) && !scalars.iter().any(|col| col == name)
        };
        let entry = ["generated_source_entry", "source_entry"]
            .into_iter()
            .find(|name| has_exact(name))
            .ok_or_else(|| {
                PyValueError::new_err(
                    "dataset has no exact generated_source_entry or source_entry column; supply events=",
                )
            })?;
        let py = dataset.py();
        if has_exact("run_number") {
            Ok(("run_number", entry).into_pyobject(py)?.into_any())
        } else {
            Ok(entry.into_pyobject(py)?.into_any())
        }
    }

    /// Snapshot a laddu dataset as a momentous angular sample for a two-body decay.
    ///
    /// The first daughter defines the decay direction. The default is the helicity
    /// frame with beam polarization from the event scalars. The sample preserves
    /// row weights and groups rows by exact source entry, with the run when available.
    /// Linked accepted rows use their generated parent's source entry. Supply
    /// events for a custom grouping or when the dataset lacks source-entry columns.
    #[pyfunction]
    #[pyo3(signature = (
        dataset, channel, *, daughters, recoil, beam="beam", frame=PyFrame::Helicity,
        events=None, polarized=true, polarization_magnitude=None, polarization_angle=None,
        execution=None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn event_sample(
        py: Python<'_>,
        dataset: DatasetInput,
        channel: LadduInput<Channel>,
        daughters: Vec<String>,
        recoil: &str,
        beam: &str,
        frame: PyFrame,
        events: Option<EventsInput>,
        polarized: bool,
        polarization_magnitude: Option<Scalar>,
        polarization_angle: Option<Scalar>,
        execution: Option<ExecutionInput>,
    ) -> PyResult<EventSampleResult> {
        let momentous = match py.import("momentous") {
            Ok(module) => module,
            Err(error)
                if error.is_instance_of::<PyModuleNotFoundError>(py)
                    && error.value(py).getattr("name")?.extract::<String>()? == "momentous" =>
            {
                return Err(PyImportError::new_err(
                    "gluex.moments requires momentous; install gluex-rs[moments] on Python 3.12 or newer",
                ));
            }
            Err(error) => return Err(error),
        };
        let dataset = dataset.0.into_bound(py);
        if !dataset.is_instance(&py.import("laddu")?.getattr("Dataset")?)? {
            return Err(PyTypeError::new_err("expected a laddu.Dataset"));
        }
        if !polarized && (polarization_angle.is_some() || polarization_magnitude.is_some()) {
            return Err(PyValueError::new_err(
                "polarization inputs require polarized=True",
            ));
        }
        let events = match events {
            Some(events) => events.0.into_bound(py),
            None => default_events(&dataset)?,
        };
        let daughters = daughter_pair(&daughters).map_err(value_error)?;
        let defaults = TwoPseudoscalarOptions::default();
        let angle = polarization_angle.map_or(defaults.polarization_angle, |value| value.0);
        let angles =
            photoproduction_angles(&channel.0, daughters, recoil, beam, frame.into(), &angle)
                .map_err(value_error)?;

        let kwargs = PyDict::new(py);
        kwargs.set_item("costheta", from_json::<Expr>(py, &angles.costheta)?)?;
        kwargs.set_item("phi", from_json::<Expr>(py, &angles.phi)?)?;
        kwargs.set_item("events", events)?;
        if polarized {
            let magnitude =
                polarization_magnitude.map_or(defaults.polarization_magnitude, |value| value.0);
            let pol_kwargs = PyDict::new(py);
            pol_kwargs.set_item("magnitude", from_json::<Expr>(py, &magnitude)?)?;
            pol_kwargs.set_item("angle", from_json::<Expr>(py, &angles.polarization_phi)?)?;
            kwargs.set_item(
                "polarization",
                momentous
                    .getattr("Polarization")?
                    .call((), Some(&pol_kwargs))?,
            )?;
        }
        if let Some(execution) = execution {
            kwargs.set_item("execution", execution.0)?;
        }
        let sample = momentous
            .getattr("EventSample")?
            .call((dataset,), Some(&kwargs))?;
        Ok(EventSampleResult(sample.unbind()))
    }
}
