use std::marker::PhantomData;

use laddu::prelude::{Channel, CompiledModel, Estimate, Expr, L, M, Parity, Vec4};
use pyo3::{
    exceptions::{PyTypeError, PyValueError},
    inspect::{PyStaticExpr, PyStaticOperator},
    prelude::*,
};
use serde::{Serialize, de::DeserializeOwned};

pub(super) trait LadduType {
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
laddu_type!(Estimate, "Estimate");
laddu_type!(Expr, "Expr");
laddu_type!(L, "L");
laddu_type!(M, "M");
laddu_type!(Parity, "Parity");
laddu_type!(Vec4, "Vec4");

// A Python-only output while the Rust dependency still supports laddu 0.34.
pub(super) struct LadduTag;
laddu_type!(LadduTag, "Tag");

pub(crate) struct LadduInput<T>(pub(crate) T);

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

pub(crate) struct LadduOutput<T>(Py<PyAny>, PhantomData<T>);

impl<T> LadduOutput<T> {
    pub(super) fn new(value: Bound<'_, PyAny>) -> Self {
        Self(value.unbind(), PhantomData)
    }
}

impl<'py, T: LadduType> IntoPyObject<'py> for LadduOutput<T> {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;
    const OUTPUT_TYPE: PyStaticExpr = T::HINT;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        Ok(self.0.into_bound(py))
    }
}

pub(super) fn from_json<T: LadduType>(
    py: Python<'_>,
    value: &impl Serialize,
) -> PyResult<LadduOutput<T>> {
    let json = serde_json::to_string(value).map_err(value_error)?;
    let value = py
        .import("laddu")?
        .getattr(T::NAME)?
        .call_method1("from_json", (json,))?;
    Ok(LadduOutput::new(value))
}

pub(super) fn value_error(error: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(error.to_string())
}

pub(crate) struct Scalar(pub(crate) Expr);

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
