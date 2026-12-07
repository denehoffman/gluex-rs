#[pyo3::pymodule(submodule)]
pub(crate) mod systematics {
    use pyo3::{
        exceptions::PyValueError,
        inspect::PyStaticExpr,
        prelude::*,
        types::{PyListMethods, PyMapping, PyMappingMethods},
    };

    struct DrawEstimates<'py>(Bound<'py, PyMapping>);

    impl<'py> FromPyObject<'_, 'py> for DrawEstimates<'py> {
        type Error = PyErr;
        const INPUT_TYPE: PyStaticExpr = pyo3::type_hint_subscript!(
            pyo3::type_hint_identifier!("collections.abc", "Mapping"),
            pyo3::type_hint_identifier!("typing", "Any"),
            Option::<f64>::INPUT_TYPE
        );

        fn extract(value: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
            Ok(Self(value.cast::<PyMapping>()?.to_owned()))
        }
    }

    /// Method used to estimate the uncertainty of a nominal-to-variation shift.
    #[pyclass(
        name = "BarlowMethod",
        module = "gluex.systematics",
        frozen,
        eq,
        from_py_object
    )]
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum BarlowMethod {
        #[pyo3(name = "PAIRED_DRAWS")]
        PairedDraws,
        #[pyo3(name = "JOINT_COVARIANCE")]
        JointCovariance,
        #[pyo3(name = "DIFFERENCE_OF_VARIANCES")]
        DifferenceOfVariances,
    }

    /// Whether and how the standardized shift could be evaluated.
    #[pyclass(
        name = "BarlowStatus",
        module = "gluex.systematics",
        frozen,
        eq,
        from_py_object
    )]
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum BarlowStatus {
        #[pyo3(name = "EVALUATED")]
        Evaluated,
        #[pyo3(name = "IDENTICAL")]
        Identical,
        #[pyo3(name = "ZERO_UNCERTAINTY")]
        ZeroUncertainty,
        #[pyo3(name = "INSUFFICIENT_PAIRS")]
        InsufficientPairs,
    }

    /// Specify how to estimate the standard deviation of the shift.
    #[pyclass(name = "BarlowUncertainty", module = "gluex.systematics", frozen)]
    struct BarlowUncertainty {
        #[pyo3(get)]
        method: BarlowMethod,
        standard_deviation: Option<f64>,
        matched_draw_count: Option<usize>,
    }

    #[pymethods]
    impl BarlowUncertainty {
        /// Match bootstrap estimates by draw ID and use the sample standard deviation of their differences.
        ///
        /// Pass mappings from shared draw IDs to estimates. Missing, None, and nonfinite
        /// estimates are excluded. A sample standard deviation requires at least two pairs.
        #[staticmethod]
        fn from_paired_draws(
            nominal_draws: DrawEstimates<'_>,
            variation_draws: DrawEstimates<'_>,
        ) -> PyResult<Self> {
            let mut differences = Vec::new();
            for item in nominal_draws.0.items()?.iter() {
                let (draw_id, nominal) = item.extract::<(Bound<'_, PyAny>, Option<f64>)>()?;
                if let Some(nominal) = nominal.filter(|value| value.is_finite())
                    && variation_draws.0.contains(&draw_id)?
                    && let Some(variation) = variation_draws
                        .0
                        .get_item(&draw_id)?
                        .extract::<Option<f64>>()?
                        .filter(|value| value.is_finite())
                {
                    differences.push(finite_shift(nominal, variation)?);
                }
            }
            let standard_deviation = sample_standard_deviation(&differences);
            if standard_deviation.is_some_and(|value| !value.is_finite()) {
                return Err(PyValueError::new_err(
                    "paired shift uncertainty must be finite",
                ));
            }
            Ok(Self {
                method: BarlowMethod::PairedDraws,
                standard_deviation,
                matched_draw_count: Some(differences.len()),
            })
        }

        /// Use the supplied variances and covariance of the two estimates.
        #[staticmethod]
        #[pyo3(signature = (*, nominal_variance, variation_variance, covariance))]
        fn from_covariance(
            nominal_variance: f64,
            variation_variance: f64,
            covariance: f64,
        ) -> PyResult<Self> {
            validate_variances(nominal_variance, variation_variance)?;
            let bound = nominal_variance.sqrt() * variation_variance.sqrt();
            if !covariance.is_finite() || covariance.abs() - bound > 4.0 * f64::EPSILON * bound {
                return Err(PyValueError::new_err(
                    "covariance must be finite and form a positive semidefinite covariance matrix with the variances",
                ));
            }
            // Subtract first for nearly equal estimates, and scale if only the variance overflows.
            let variance = (nominal_variance - covariance) + (variation_variance - covariance);
            let standard_deviation = if variance.is_finite() {
                variance.max(0.0).sqrt()
            } else {
                let scaled = (0.25 * nominal_variance - 0.25 * covariance)
                    + (0.25 * variation_variance - 0.25 * covariance);
                2.0 * scaled.sqrt()
            };
            Ok(Self {
                method: BarlowMethod::JointCovariance,
                standard_deviation: Some(standard_deviation),
                matched_draw_count: None,
            })
        }

        /// Assume the covariance equals the smaller of the two variances.
        #[staticmethod]
        #[pyo3(signature = (*, nominal_variance, variation_variance))]
        fn difference_of_variances(
            nominal_variance: f64,
            variation_variance: f64,
        ) -> PyResult<Self> {
            validate_variances(nominal_variance, variation_variance)?;
            Ok(Self {
                method: BarlowMethod::DifferenceOfVariances,
                standard_deviation: Some((variation_variance - nominal_variance).abs().sqrt()),
                matched_draw_count: None,
            })
        }
    }

    /// Diagnostic comparison of one nominal estimate and one systematic variation.
    #[pyclass(name = "BarlowResult", module = "gluex.systematics", frozen, get_all)]
    struct BarlowResult {
        /// Signed shift, variation minus nominal.
        shift: f64,
        /// Standard deviation of the shift, or None if fewer than two pairs matched.
        shift_uncertainty: Option<f64>,
        /// Absolute standardized shift, or None if the comparison is unevaluable.
        standardized_shift: Option<f64>,
        /// Method used to estimate the shift uncertainty.
        method: BarlowMethod,
        /// Status of the diagnostic.
        status: BarlowStatus,
        /// Number of valid matched draws for the paired method, otherwise None.
        matched_draw_count: Option<usize>,
    }

    /// Compare one nominal estimate and one variation using the chosen uncertainty method.
    #[pyfunction]
    #[pyo3(signature = (nominal, variation, *, uncertainty))]
    fn barlow(
        nominal: f64,
        variation: f64,
        uncertainty: &BarlowUncertainty,
    ) -> PyResult<BarlowResult> {
        let shift = finite_shift(nominal, variation)?;
        let (status, standardized_shift) = match uncertainty.standard_deviation {
            None => (BarlowStatus::InsufficientPairs, None),
            Some(0.0) if shift == 0.0 => (BarlowStatus::Identical, Some(0.0)),
            Some(0.0) => (BarlowStatus::ZeroUncertainty, None),
            Some(sigma) => (BarlowStatus::Evaluated, Some(shift.abs() / sigma)),
        };
        Ok(BarlowResult {
            shift,
            shift_uncertainty: uncertainty.standard_deviation,
            standardized_shift,
            method: uncertainty.method,
            status,
            matched_draw_count: uncertainty.matched_draw_count,
        })
    }

    fn finite_shift(nominal: f64, variation: f64) -> PyResult<f64> {
        let shift = variation - nominal;
        if shift.is_finite() {
            Ok(shift)
        } else {
            Err(PyValueError::new_err(
                "nominal estimate, variation estimate, and their shift must be finite",
            ))
        }
    }

    fn validate_variances(nominal_variance: f64, variation_variance: f64) -> PyResult<()> {
        if [nominal_variance, variation_variance]
            .iter()
            .all(|variance| variance.is_finite() && *variance >= 0.0)
        {
            Ok(())
        } else {
            Err(PyValueError::new_err(
                "variances must be finite and nonnegative",
            ))
        }
    }

    fn sample_standard_deviation(values: &[f64]) -> Option<f64> {
        if values.len() < 2 {
            return None;
        }
        let (minimum, maximum) = values.iter().copied().fold(
            (f64::INFINITY, f64::NEG_INFINITY),
            |(minimum, maximum), value| (minimum.min(value), maximum.max(value)),
        );
        if minimum == maximum {
            return Some(0.0);
        }
        // Center before scaling to retain small differences and keep the squared terms finite.
        let center = minimum.midpoint(maximum);
        let scale = (maximum - center).max(center - minimum);
        let normalized = values.iter().map(|value| (value - center) / scale);
        let mean = normalized.clone().sum::<f64>() / values.len() as f64;
        let squares = normalized.map(|value| (value - mean).powi(2)).sum::<f64>();
        Some(scale * (squares / (values.len() - 1) as f64).sqrt())
    }
}
