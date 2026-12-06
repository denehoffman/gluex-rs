#[pyo3::pymodule(submodule)]
pub(crate) mod pwa {
    use std::marker::PhantomData;

    use laddu::prelude::{Channel, CompiledModel, Expr, L, M, Parity};
    use pyo3::{
        exceptions::{PyTypeError, PyValueError},
        inspect::{PyStaticExpr, PyStaticOperator},
        prelude::*,
    };
    use serde::{Serialize, de::DeserializeOwned};

    use crate::pwa::{
        Frame, TwoPseudoscalarOptions, TwoPseudoscalarWave, two_pseudoscalar_intensity,
    };

    trait LadduType {
        const NAME: &'static str;
        const HINT: PyStaticExpr;
    }

    macro_rules! laddu_type {
        ($type:ty, $name:literal) => {
            impl LadduType for $type {
                const NAME: &'static str = $name;
                const HINT: PyStaticExpr = pyo3::type_hint_identifier!("laddu", $name);
            }
        };
    }

    laddu_type!(Channel, "Channel");
    laddu_type!(CompiledModel, "Model");
    laddu_type!(Expr, "Expr");
    laddu_type!(L, "L");
    laddu_type!(M, "M");
    laddu_type!(Parity, "Parity");

    struct LadduInput<T>(T);

    impl<'a, 'py, T: LadduType + DeserializeOwned> FromPyObject<'a, 'py> for LadduInput<T> {
        type Error = PyErr;
        const INPUT_TYPE: PyStaticExpr = T::HINT;

        fn extract(value: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
            let class = value.py().import("laddu")?.getattr(T::NAME)?;
            if !value.is_instance(&class)? {
                return Err(PyTypeError::new_err(format!("expected laddu.{}", T::NAME)));
            }
            let json: String = value.call_method0("to_json")?.extract()?;
            serde_json::from_str(&json).map(Self).map_err(value_error)
        }
    }

    struct LadduOutput<T>(Py<PyAny>, PhantomData<T>);

    impl<'py, T: LadduType> IntoPyObject<'py> for LadduOutput<T> {
        type Target = PyAny;
        type Output = Bound<'py, PyAny>;
        type Error = PyErr;
        const OUTPUT_TYPE: PyStaticExpr = T::HINT;

        fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
            Ok(self.0.into_bound(py))
        }
    }

    fn from_json<T: LadduType>(py: Python<'_>, value: &impl Serialize) -> PyResult<LadduOutput<T>> {
        let json = serde_json::to_string(value).map_err(value_error)?;
        let value = py
            .import("laddu")?
            .getattr(T::NAME)?
            .call_method1("from_json", (json,))?;
        Ok(LadduOutput(value.unbind(), PhantomData))
    }

    fn value_error(error: impl std::fmt::Display) -> PyErr {
        PyValueError::new_err(error.to_string())
    }

    struct Scalar(Expr);

    impl<'a, 'py> FromPyObject<'a, 'py> for Scalar {
        type Error = PyErr;
        const INPUT_TYPE: PyStaticExpr = PyStaticExpr::BinOp {
            left: &Expr::HINT,
            op: PyStaticOperator::BitOr,
            right: &pyo3::type_hint_identifier!("builtins", "float"),
        };

        fn extract(value: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
            if let Ok(number) = value.extract::<f64>() {
                return Ok(Self(Expr::from(number)));
            }
            LadduInput::extract(value).map(|LadduInput(expr)| Self(expr))
        }
    }

    /// Rest-frame axis convention for the decay.
    #[pyclass(name = "Frame", module = "gluex.pwa", frozen, eq, from_py_object)]
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum PyFrame {
        #[pyo3(name = "HELICITY")]
        Helicity,
        #[pyo3(name = "GOTTFRIED_JACKSON")]
        GottfriedJackson,
    }

    /// A two-pseudoscalar production wave specified by l, m, and reflectivity.
    #[pyclass(
        name = "TwoPseudoscalarWave",
        module = "gluex.pwa",
        frozen,
        eq,
        hash,
        from_py_object
    )]
    #[derive(Clone, Copy, PartialEq, Eq, Hash)]
    struct PyTwoPseudoscalarWave(TwoPseudoscalarWave);

    #[pymethods]
    impl PyTwoPseudoscalarWave {
        #[new]
        #[pyo3(signature = (*, l, m, reflectivity))]
        fn new(
            l: LadduInput<L>,
            m: LadduInput<M>,
            reflectivity: LadduInput<Parity>,
        ) -> PyResult<Self> {
            TwoPseudoscalarWave::new(l.0, m.0, reflectivity.0)
                .map(Self)
                .map_err(value_error)
        }

        #[getter]
        fn l(&self, py: Python<'_>) -> PyResult<LadduOutput<L>> {
            from_json(py, &self.0.l())
        }

        #[getter]
        fn m(&self, py: Python<'_>) -> PyResult<LadduOutput<M>> {
            from_json(py, &self.0.m())
        }

        #[getter]
        fn reflectivity(&self, py: Python<'_>) -> PyResult<LadduOutput<Parity>> {
            from_json(py, &self.0.reflectivity())
        }

        /// Tag used to project this wave from a laddu model.
        #[getter]
        fn label(&self) -> String {
            self.0.label()
        }

        fn __repr__(&self) -> String {
            format!("TwoPseudoscalarWave({:?})", self.0.label())
        }
    }

    /// Build a native laddu model for polarized two-pseudoscalar photoproduction.
    #[pyfunction]
    #[pyo3(signature = (
        channel, *, daughters, recoil, waves, beam="beam", frame=PyFrame::Helicity,
        reference=None, polarization_magnitude=None, polarization_angle=None, intensity_scale=None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn two_pseudoscalar_photoproduction(
        py: Python<'_>,
        channel: LadduInput<Channel>,
        daughters: Vec<String>,
        recoil: &str,
        waves: Vec<PyTwoPseudoscalarWave>,
        beam: &str,
        frame: PyFrame,
        reference: Option<PyTwoPseudoscalarWave>,
        polarization_magnitude: Option<Scalar>,
        polarization_angle: Option<Scalar>,
        intensity_scale: Option<Scalar>,
    ) -> PyResult<LadduOutput<CompiledModel>> {
        let defaults = TwoPseudoscalarOptions::default();
        let options = TwoPseudoscalarOptions {
            beam: beam.to_owned(),
            frame: match frame {
                PyFrame::Helicity => Frame::Helicity,
                PyFrame::GottfriedJackson => Frame::GottfriedJackson,
            },
            reference: reference.map(|wave| wave.0),
            polarization_magnitude: polarization_magnitude
                .map_or(defaults.polarization_magnitude, |value| value.0),
            polarization_angle: polarization_angle
                .map_or(defaults.polarization_angle, |value| value.0),
            intensity_scale: intensity_scale.map(|value| value.0),
        };
        let waves: Vec<_> = waves.into_iter().map(|wave| wave.0).collect();
        let intensity =
            two_pseudoscalar_intensity(&channel.0, &daughters, recoil, &waves, &options)
                .map_err(value_error)?;
        from_json(py, &intensity.to_graph())
    }
}
