use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use pyo3::{exceptions::PyValueError, ffi::c_str, prelude::*, sync::PyOnceLock, types::PyDict};

use super::analysis_tree::AnalysisTreeCuts;

const ENTRIES_PER_READ: u64 = 1024;

pub(super) fn invalid(message: impl Into<String>) -> PyErr {
    PyValueError::new_err(message.into())
}

pub(super) struct RootTree {
    file: Py<PyAny>,
    tree: Py<PyAny>,
    pub(super) name: String,
    pub(super) tree_names: Vec<String>,
    pub(super) entries: u64,
}

impl Drop for RootTree {
    fn drop(&mut self) {
        let _ = Python::try_attach(|py| self.file.bind(py).call_method0("close").map(|_| ()));
    }
}

fn analysis_root(py: Python<'_>) -> PyResult<&Bound<'_, PyModule>> {
    static MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
    let module = MODULE.get_or_try_init(py, || {
        PyModule::from_code(
            py,
            c_str!(include_str!("analysis_root.py")),
            c"gluex/_analysis_root.py",
            c"gluex._analysis_root",
        )
        .map(Bound::unbind)
    })?;
    Ok(module.bind(py))
}

impl RootTree {
    pub(super) fn open(
        py: Python<'_>,
        path: &Path,
        tree: Option<&str>,
        user_info: bool,
    ) -> PyResult<Self> {
        let file = analysis_root(py)?
            .call_method1("open_file", (path, user_info))
            .map_err(|error| invalid(format!("{}: {error}", path.display())))?;
        let result = Self::select_tree(&file, tree)
            .map_err(|error| invalid(format!("{}: {error}", path.display())));
        if result.is_err() {
            let _ = file.call_method0("close");
        }
        let (tree, name, tree_names, entries) = result?;
        Ok(Self {
            file: file.unbind(),
            tree,
            name,
            tree_names,
            entries,
        })
    }

    fn select_tree(
        file: &Bound<'_, PyAny>,
        tree: Option<&str>,
    ) -> PyResult<(Py<PyAny>, String, Vec<String>, u64)> {
        let options = PyDict::new(file.py());
        options.set_item("recursive", false)?;
        options.set_item("cycle", false)?;
        let classnames: BTreeMap<String, String> = file
            .call_method("classnames", (), Some(&options))?
            .extract()?;
        let tree_names: Vec<_> = classnames
            .into_iter()
            .filter_map(|(name, class)| (class == "TTree").then_some(name))
            .collect();
        let name = match (tree, tree_names.as_slice()) {
            (Some(name), _) => name.to_owned(),
            (None, [name]) => name.clone(),
            (None, []) => return Err(invalid("file has no TTree")),
            (None, _) => {
                return Err(invalid(format!(
                    "multiple TTrees: {}. Specify tree=.",
                    tree_names.join(", ")
                )));
            }
        };
        let tree = file.call_method1("get", (&name,))?;
        if tree.is_none() || tree.getattr("classname")?.extract::<String>()? != "TTree" {
            return Err(invalid(format!(
                "no TTree {name:?}. Available trees: {}",
                tree_names.join(", ")
            )));
        }
        let entries = tree.getattr("num_entries")?.extract::<u64>()?;
        Ok((tree.unbind(), name, tree_names, entries))
    }

    pub(super) fn branches(&self, py: Python<'_>) -> PyResult<BTreeSet<String>> {
        let options = PyDict::new(py);
        options.set_item("recursive", false)?;
        let names: Vec<String> = self
            .tree
            .bind(py)
            .call_method("keys", (), Some(&options))?
            .extract()?;
        Ok(names.into_iter().collect())
    }

    /// ROOT variable-length leaves carry a count branch. Object arrays such as
    /// TClonesArray may have no associated counter.
    pub(super) fn count_branch(&self, py: Python<'_>, branch: &str) -> PyResult<Option<String>> {
        let count = self
            .tree
            .bind(py)
            .get_item(branch)?
            .getattr("count_branch")?;
        if count.is_none() {
            return Ok(None);
        }
        count.getattr("name")?.extract().map(Some)
    }

    pub(super) fn target_center_z(&self, py: Python<'_>) -> PyResult<Option<f64>> {
        let text: Option<String> = analysis_root(py)?
            .call_method1("target_center_z", (self.tree.bind(py),))?
            .extract()?;
        let Some(text) = text else {
            return Ok(None);
        };
        text.parse::<f64>()
            .ok()
            .filter(|z| z.is_finite())
            .map(Some)
            .ok_or_else(|| invalid(format!("invalid Target__CenterZ {text:?}")))
    }

    pub(super) fn user_info<'py>(
        &self,
        py: Python<'py>,
        name: &str,
    ) -> PyResult<Option<Bound<'py, PyAny>>> {
        let object = analysis_root(py)?.call_method1("user_info", (self.tree.bind(py), name))?;
        Ok((!object.is_none()).then_some(object))
    }

    pub(super) fn user_info_string_map(
        &self,
        py: Python<'_>,
        name: &str,
    ) -> PyResult<Option<BTreeMap<String, String>>> {
        analysis_root(py)?
            .call_method1("user_info_string_map", (self.tree.bind(py), name))?
            .extract()
    }

    fn read_block(
        &self,
        py: Python<'_>,
        branches: &[String],
        start: u64,
        cuts: Option<AnalysisTreeCuts>,
    ) -> PyResult<TreeBlock> {
        let stop = start.saturating_add(ENTRIES_PER_READ).min(self.entries);
        if let Some(cuts) = cuts {
            let (arrays, combos) = analysis_root(py)?
                .call_method1(
                    "read_with_cuts",
                    (
                        self.tree.bind(py),
                        branches,
                        (start, stop),
                        cuts.max_chi2_ndf,
                        cuts.fitted_beam_energy,
                    ),
                )?
                .extract()?;
            return Ok(TreeBlock {
                start,
                arrays,
                combos: Some(combos),
            });
        }
        let options = PyDict::new(py);
        options.set_item("entry_start", start)?;
        options.set_item("entry_stop", stop)?;
        options.set_item("library", "np")?;
        options.set_item("how", py.get_type::<PyDict>())?;
        let arrays = self
            .tree
            .bind(py)
            .call_method("arrays", (branches,), Some(&options))?;
        Ok(TreeBlock {
            start,
            arrays: arrays.cast_into::<PyDict>()?.unbind(),
            combos: None,
        })
    }
}

struct TreeBlock {
    start: u64,
    arrays: Py<PyDict>,
    // Original combo indices per entry. None means every combo is retained.
    combos: Option<Vec<Vec<usize>>>,
}

pub(super) struct TreeScan {
    root: RootTree,
    branches: Vec<String>,
    block: Option<TreeBlock>,
    cuts: Option<AnalysisTreeCuts>,
}

impl TreeScan {
    pub(super) const fn new(root: RootTree, branches: Vec<String>) -> Self {
        Self {
            root,
            branches,
            block: None,
            cuts: None,
        }
    }

    pub(super) fn with_cuts(mut self, cuts: Option<AnalysisTreeCuts>) -> Self {
        self.cuts = cuts;
        self
    }

    pub(super) fn entry<'a, 'py>(
        &'a mut self,
        py: Python<'py>,
        entry: u64,
    ) -> PyResult<Entry<'a, 'py>> {
        let offset = (entry % ENTRIES_PER_READ) as usize;
        let start = entry - offset as u64;
        if self.block.as_ref().is_none_or(|block| block.start != start) {
            self.block = None;
            self.block = Some(self.root.read_block(py, &self.branches, start, self.cuts)?);
        }
        let block = self.block.as_ref().expect("block loaded above");
        let combos = match &block.combos {
            Some(indices) => Some(
                indices
                    .get(offset)
                    .ok_or_else(|| {
                        invalid(format!("missing combination selection for entry {entry}"))
                    })?
                    .as_slice(),
            ),
            None => None,
        };
        Ok(Entry {
            arrays: block.arrays.bind(py),
            offset,
            combos,
        })
    }
}

pub(super) struct Entry<'a, 'py> {
    arrays: &'a Bound<'py, PyDict>,
    offset: usize,
    pub(super) combos: Option<&'a [usize]>,
}

impl<'py> Entry<'_, 'py> {
    pub(super) fn value(&self, branch: &str) -> PyResult<Bound<'py, PyAny>> {
        self.arrays.as_any().get_item(branch)?.get_item(self.offset)
    }

    pub(super) fn array(
        &self,
        branch: &str,
        expected: usize,
        count_name: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let array = self.value(branch)?;
        let observed = array.len()?;
        if observed != expected {
            return Err(invalid(format!(
                "{branch} has {observed} values, expected {expected} {count_name}"
            )));
        }
        Ok(array)
    }
}

pub(super) fn lorentz_vector(vector: &Bound<'_, PyAny>) -> PyResult<[f64; 4]> {
    let spatial = vector.call_method1("member", ("fP",))?;
    Ok([
        vector.call_method1("member", ("fE",))?.extract()?,
        spatial.call_method1("member", ("fX",))?.extract()?,
        spatial.call_method1("member", ("fY",))?.extract()?,
        spatial.call_method1("member", ("fZ",))?.extract()?,
    ])
}
