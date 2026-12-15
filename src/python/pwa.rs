#[pyo3::pymodule(submodule)]
pub(crate) mod pwa {
    use std::collections::HashMap;

    use laddu::prelude::{Channel, CompiledModel, Expr, L, M, Parity};
    use pyo3::{exceptions::PyImportError, prelude::*};

    use crate::{
        pwa::{
            Frame, TwoPseudoscalarOptions, TwoPseudoscalarWave,
            two_pseudoscalar_intensity_with_dynamics,
        },
        python::laddu_types::{LadduInput, LadduOutput, LadduTag, Scalar, from_json, value_error},
    };

    /// Rest-frame axis convention for the decay.
    #[pyclass(name = "Frame", module = "gluex.pwa", frozen, eq, from_py_object)]
    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(crate) enum PyFrame {
        #[pyo3(name = "HELICITY")]
        Helicity,
        #[pyo3(name = "GOTTFRIED_JACKSON")]
        GottfriedJackson,
    }

    impl From<PyFrame> for Frame {
        fn from(frame: PyFrame) -> Self {
            match frame {
                PyFrame::Helicity => Self::Helicity,
                PyFrame::GottfriedJackson => Self::GottfriedJackson,
            }
        }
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

        /// Spectroscopic label used in parameter names and string-based projections.
        #[getter]
        fn label(&self) -> String {
            self.0.label()
        }

        /// Native laddu tag for projections such as ``model.projection(wave.tag & resonance)``.
        /// Requires laddu 0.35 or later.
        #[getter]
        fn tag(&self, py: Python<'_>) -> PyResult<LadduOutput<LadduTag>> {
            let laddu = py.import("laddu")?;
            if !laddu.hasattr("Tag")? {
                return Err(PyImportError::new_err(
                    "wave.tag requires laddu 0.35 or later. On laddu 0.34, use model.projection([wave.label]) for a whole wave.",
                ));
            }
            Ok(LadduOutput::new(
                laddu.getattr("Tag")?.call1((self.label(),))?,
            ))
        }

        fn __repr__(&self) -> String {
            format!("TwoPseudoscalarWave({:?})", self.0.label())
        }
    }

    /// Build a native laddu model for polarized two-pseudoscalar photoproduction.
    ///
    /// Tag the individual terms in ``dynamics`` before adding them. With laddu 0.35,
    /// ``model.projection(resonance)`` selects that resonance across waves and
    /// ``model.projection(wave.tag & resonance)`` selects it within one wave.
    #[pyfunction]
    #[pyo3(signature = (
        channel, *, daughters, recoil, waves, beam="beam", frame=PyFrame::Helicity,
        reference=None, polarization_magnitude=None, polarization_angle=None, intensity_scale=None,
        dynamics=None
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
        dynamics: Option<HashMap<PyTwoPseudoscalarWave, LadduInput<Expr>>>,
    ) -> PyResult<LadduOutput<CompiledModel>> {
        let defaults = TwoPseudoscalarOptions::default();
        let options = TwoPseudoscalarOptions {
            beam: beam.to_owned(),
            frame: frame.into(),
            reference: reference.map(|wave| wave.0),
            polarization_magnitude: polarization_magnitude
                .map_or(defaults.polarization_magnitude, |value| value.0),
            polarization_angle: polarization_angle
                .map_or(defaults.polarization_angle, |value| value.0),
            intensity_scale: intensity_scale.map(|value| value.0),
        };
        let waves: Vec<_> = waves.into_iter().map(|wave| wave.0).collect();
        let dynamics: HashMap<_, _> = dynamics
            .unwrap_or_default()
            .into_iter()
            .map(|(wave, expr)| (wave.0, expr.0))
            .collect();
        let intensity = two_pseudoscalar_intensity_with_dynamics(
            &channel.0, &daughters, recoil, &waves, &options, &dynamics,
        )
        .map_err(value_error)?;
        from_json(py, &intensity.to_graph())
    }
}
