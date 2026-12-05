use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
    vec,
};

use numpy::{IntoPyArray, ndarray::Array2};
use pyo3::{exceptions::PyValueError, ffi::c_str, prelude::*, sync::PyOnceLock, types::PyDict};

use super::io::io::DatasetResult;

const RUN: &str = "RunNumber";
const EVENT: &str = "EventNumber";
const COMBOS: &str = "NumCombos";
const BEAM_INDEX: &str = "ComboBeam__BeamIndex";
const BEAMS: &str = "NumBeam";
const CHI2: &str = "ChiSq_KinFit";
const NDF: &str = "NDF_KinFit";
const RF: &str = "RFTime_Measured";
const BEAM_X4: &str = "Beam__X4_Measured";
const ENTRIES_PER_READ: u64 = 1024;
const IDS: [(&str, &str); 5] = [
    ("run_number", "uint32"),
    ("event_number", "uint64"),
    ("source_entry", "uint64"),
    ("combo_index", "uint32"),
    ("beam_index", "uint32"),
];

fn invalid(message: impl Into<String>) -> PyErr {
    PyValueError::new_err(message.into())
}

/// A four-vector branch, optionally reached through a per-combination index branch.
#[pyclass(module = "gluex.io", frozen, skip_from_py_object)]
#[derive(Clone)]
pub(crate) struct AnalysisTreeP4 {
    #[pyo3(get)]
    branch: String,
    #[pyo3(get)]
    index_branch: Option<String>,
}

#[pymethods]
impl AnalysisTreeP4 {
    #[new]
    #[pyo3(signature = (branch, *, index_branch = None))]
    fn new(branch: String, index_branch: Option<String>) -> Self {
        Self {
            branch,
            index_branch,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "AnalysisTreeP4(branch={:?}, index_branch={:?})",
            self.branch, self.index_branch
        )
    }
}

/// Available kinematics for a particle slot in an Analysis Tree.
#[pyclass(module = "gluex.io", frozen, skip_from_py_object)]
#[derive(Clone)]
pub(crate) struct AnalysisTreeParticle {
    #[pyo3(get)]
    name: String,
    measured: Option<AnalysisTreeP4>,
    fitted: Option<AnalysisTreeP4>,
}

#[pymethods]
impl AnalysisTreeParticle {
    #[getter]
    fn has_measured(&self) -> bool {
        self.measured.is_some()
    }

    #[getter]
    fn has_fitted(&self) -> bool {
        self.fitted.is_some()
    }

    #[getter]
    fn measured(&self) -> PyResult<AnalysisTreeP4> {
        self.measured
            .clone()
            .ok_or_else(|| invalid(format!("no measured four-vector for {}", self.name)))
    }

    #[getter]
    fn fitted(&self) -> PyResult<AnalysisTreeP4> {
        self.fitted
            .clone()
            .ok_or_else(|| invalid(format!("no fitted four-vector for {}", self.name)))
    }
}

/// Optional standard columns in a flattened Analysis Tree.
#[pyclass(module = "gluex.io", frozen, eq, from_py_object)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AnalysisTreeStandardField {
    FitChi2,
    FitNdf,
    RfTime,
    BeamTime,
    BeamPosition,
    TargetCenterZ,
}

impl AnalysisTreeStandardField {
    const ALL: [Self; 6] = [
        Self::FitChi2,
        Self::FitNdf,
        Self::RfTime,
        Self::BeamTime,
        Self::BeamPosition,
        Self::TargetCenterZ,
    ];

    fn branch(self) -> Option<&'static str> {
        match self {
            Self::FitChi2 => Some(CHI2),
            Self::FitNdf => Some(NDF),
            Self::RfTime => Some(RF),
            Self::BeamTime | Self::BeamPosition => Some(BEAM_X4),
            Self::TargetCenterZ => None,
        }
    }

    fn scalar_names(self) -> &'static [&'static str] {
        match self {
            Self::FitChi2 => &["kinfit_chi2"],
            Self::FitNdf => &[],
            Self::RfTime => &["rf_time_measured"],
            Self::BeamTime => &["beam_time_measured"],
            Self::BeamPosition => &["beam_x_measured", "beam_y_measured", "beam_z_measured"],
            Self::TargetCenterZ => &["target_center_z"],
        }
    }
}

/// Explicit output projection for an Analysis Tree.
///
/// Use `inspect_tree` to find particle slots and their measured and fitted four-vectors.
/// Standard fields default to the available fit diagnostics, RF timing, and measured beam
/// position and time. Target-center Z is included when the tree records it.
#[pyclass(module = "gluex.io", frozen, skip_from_py_object)]
#[derive(Clone)]
pub(crate) struct AnalysisTreeSchema {
    p4s: Vec<(String, AnalysisTreeP4)>,
    #[pyo3(get)]
    standard_fields: Vec<AnalysisTreeStandardField>,
}

#[pymethods]
impl AnalysisTreeSchema {
    #[new]
    #[pyo3(signature = (p4s: "dict[str, AnalysisTreeP4]", *, standard_fields = None))]
    fn new(
        p4s: &Bound<'_, PyDict>,
        standard_fields: Option<Vec<AnalysisTreeStandardField>>,
    ) -> PyResult<Self> {
        let standard_fields =
            standard_fields.unwrap_or_else(|| AnalysisTreeStandardField::ALL.to_vec());
        let mut fields = Vec::with_capacity(p4s.len());
        for (name, field) in p4s.iter() {
            let name: String = name.extract()?;
            let field = field.extract::<PyRef<'_, AnalysisTreeP4>>()?;
            if IDS.iter().any(|(id, _)| *id == name)
                || name == "kinfit_ndf"
                || AnalysisTreeStandardField::ALL
                    .iter()
                    .any(|field| field.scalar_names().contains(&name.as_str()))
            {
                return Err(invalid(format!(
                    "{name:?} is a reserved Analysis Tree output name"
                )));
            }
            fields.push((name, field.clone()));
        }
        let mut unique_fields = Vec::new();
        for field in standard_fields {
            if !unique_fields.contains(&field) {
                unique_fields.push(field);
            }
        }
        Ok(Self {
            p4s: fields,
            standard_fields: unique_fields,
        })
    }

    #[getter]
    fn p4s(&self, py: Python<'_>) -> PyResult<BTreeMap<String, Py<AnalysisTreeP4>>> {
        self.p4s
            .iter()
            .map(|(name, p4)| Ok((name.clone(), Py::new(py, p4.clone())?)))
            .collect()
    }
}

/// Tree names, entry count, branches, and available particle kinematics.
#[pyclass(module = "gluex.io", frozen)]
pub(crate) struct AnalysisTreeInspection {
    #[pyo3(get)]
    name: String,
    #[pyo3(get)]
    tree_names: Vec<String>,
    #[pyo3(get)]
    entries: u64,
    #[pyo3(get)]
    branches: Vec<String>,
    #[pyo3(get)]
    available_standard_fields: Vec<AnalysisTreeStandardField>,
    #[pyo3(get)]
    target_center_z: Option<f64>,
    particles: BTreeMap<String, AnalysisTreeParticle>,
}

#[pymethods]
impl AnalysisTreeInspection {
    #[getter]
    fn beam(&self) -> PyResult<AnalysisTreeParticle> {
        self.particles
            .get("ComboBeam")
            .cloned()
            .ok_or_else(|| invalid("tree has no ComboBeam slot"))
    }

    #[getter]
    fn particles(&self, py: Python<'_>) -> PyResult<BTreeMap<String, Py<AnalysisTreeParticle>>> {
        self.particles
            .iter()
            .map(|(name, slot)| Ok((name.clone(), Py::new(py, slot.clone())?)))
            .collect()
    }
}

struct RootTree {
    file: Py<PyAny>,
    tree: Py<PyAny>,
    name: String,
    tree_names: Vec<String>,
    entries: u64,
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
    fn open(py: Python<'_>, path: &Path, tree: Option<&str>, user_info: bool) -> PyResult<Self> {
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

    fn branches(&self, py: Python<'_>) -> PyResult<BTreeSet<String>> {
        let options = PyDict::new(py);
        options.set_item("recursive", false)?;
        let names: Vec<String> = self
            .tree
            .bind(py)
            .call_method("keys", (), Some(&options))?
            .extract()?;
        Ok(names.into_iter().collect())
    }

    fn target_center_z(&self, py: Python<'_>) -> PyResult<Option<f64>> {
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

    fn user_info<'py>(&self, py: Python<'py>, name: &str) -> PyResult<Option<Bound<'py, PyAny>>> {
        let object = analysis_root(py)?.call_method1("user_info", (self.tree.bind(py), name))?;
        Ok((!object.is_none()).then_some(object))
    }

    fn read_block(&self, py: Python<'_>, branches: &[&str], start: u64) -> PyResult<Py<PyDict>> {
        let stop = start.saturating_add(ENTRIES_PER_READ).min(self.entries);
        let options = PyDict::new(py);
        options.set_item("entry_start", start)?;
        options.set_item("entry_stop", stop)?;
        options.set_item("library", "np")?;
        options.set_item("how", py.get_type::<PyDict>())?;
        let arrays = self
            .tree
            .bind(py)
            .call_method("arrays", (branches,), Some(&options))?;
        Ok(arrays.cast_into::<PyDict>()?.unbind())
    }
}

fn direct(branches: &BTreeSet<String>, branch: &str) -> Option<AnalysisTreeP4> {
    branches
        .contains(branch)
        .then(|| AnalysisTreeP4::new(branch.to_owned(), None))
}

fn indexed(branches: &BTreeSet<String>, branch: &str, index: &str) -> Option<AnalysisTreeP4> {
    if !branches.contains(index) {
        return None;
    }
    direct(branches, branch).map(|mut field| {
        field.index_branch = Some(index.to_owned());
        field
    })
}

fn standard_fields(
    branches: &BTreeSet<String>,
    target_z: Option<f64>,
    requested: &[AnalysisTreeStandardField],
) -> Vec<AnalysisTreeStandardField> {
    requested
        .iter()
        .copied()
        .filter(|field| {
            field
                .branch()
                .map_or_else(|| target_z.is_some(), |name| branches.contains(name))
        })
        .collect()
}

/// Inspect the selected TTree and discover its particle slots and branches.
#[pyfunction]
#[pyo3(signature = (path, *, tree = None))]
pub(crate) fn inspect_tree(
    py: Python<'_>,
    path: PathBuf,
    tree: Option<&str>,
) -> PyResult<AnalysisTreeInspection> {
    let root = RootTree::open(py, &path, tree, true)?;
    let branches = root.branches(py)?;
    let mut names = BTreeSet::new();
    if let Some(list) = root.user_info(py, "ParticleNameList")? {
        for item in list.try_iter()? {
            names.insert(item?.str()?.extract::<String>()?);
        }
    }
    for branch in &branches {
        if let Some((slot, suffix)) = branch.split_once("__")
            && matches!(
                suffix,
                "P4_KinFit" | "ChargedIndex" | "NeutralIndex" | "BeamIndex"
            )
        {
            names.insert(slot.to_owned());
        }
    }
    let particles = names
        .into_iter()
        .map(|name| {
            let fitted = direct(&branches, &format!("{name}__P4_KinFit"));
            let measured = direct(&branches, &format!("{name}__P4_Measured"))
                .or_else(|| {
                    indexed(
                        &branches,
                        "ChargedHypo__P4_Measured",
                        &format!("{name}__ChargedIndex"),
                    )
                })
                .or_else(|| {
                    indexed(
                        &branches,
                        "NeutralHypo__P4_Measured",
                        &format!("{name}__NeutralIndex"),
                    )
                })
                .or_else(|| {
                    if name == "ComboBeam" {
                        indexed(&branches, "Beam__P4_Measured", BEAM_INDEX)
                    } else {
                        None
                    }
                });
            (
                name.clone(),
                AnalysisTreeParticle {
                    name,
                    measured,
                    fitted,
                },
            )
        })
        .collect();
    let target_center_z = root
        .target_center_z(py)
        .map_err(|error| invalid(format!("{} ({}): {error}", path.display(), root.name)))?;
    let available_standard_fields =
        standard_fields(&branches, target_center_z, &AnalysisTreeStandardField::ALL);
    Ok(AnalysisTreeInspection {
        name: root.name.clone(),
        tree_names: root.tree_names.clone(),
        entries: root.entries,
        branches: branches.into_iter().collect(),
        available_standard_fields,
        target_center_z,
        particles,
    })
}

struct Plan {
    path: PathBuf,
    name: String,
    entries: u64,
    p4s: Vec<(String, AnalysisTreeP4)>,
    fields: Vec<AnalysisTreeStandardField>,
    need_beam_count: bool,
    target_z: Option<f64>,
}

impl Plan {
    fn describe<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let schema = PyDict::new(py);
        schema.set_item(
            "p4s",
            self.p4s
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
        )?;
        schema.set_item(
            "scalars",
            self.fields
                .iter()
                .flat_map(|field| field.scalar_names().iter().copied())
                .collect::<Vec<_>>(),
        )?;
        let columns = PyDict::new(py);
        for (name, dtype) in IDS {
            columns.set_item(name, dtype)?;
        }
        if self.fields.contains(&AnalysisTreeStandardField::FitNdf) {
            columns.set_item("kinfit_ndf", "uint32")?;
        }
        schema.set_item("columns", columns)?;
        Ok(schema)
    }

    fn selected_branches(&self) -> Vec<&str> {
        let mut branches: BTreeSet<&str> = [RUN, EVENT, COMBOS, BEAM_INDEX].into_iter().collect();
        if self.need_beam_count {
            branches.insert(BEAMS);
        }
        for (_, field) in &self.p4s {
            branches.insert(&field.branch);
            branches.extend(field.index_branch.as_deref());
        }
        branches.extend(self.fields.iter().filter_map(|field| field.branch()));
        branches.into_iter().collect()
    }

    fn context(&self, entry: u64, error: impl std::fmt::Display) -> PyErr {
        invalid(format!(
            "{} ({}) entry {entry}: {error}",
            self.path.display(),
            self.name
        ))
    }
}

/// Flatten a GlueX Analysis Tree into a lazy laddu Dataset with one row per combination.
#[pyfunction]
#[pyo3(signature = (path, *, schema, tree = None))]
pub(crate) fn read_analysis_tree(
    py: Python<'_>,
    path: PathBuf,
    schema: &AnalysisTreeSchema,
    tree: Option<&str>,
) -> PyResult<DatasetResult> {
    let path = std::fs::canonicalize(&path)
        .map_err(|error| invalid(format!("{}: {error}", path.display())))?;
    let read_target = schema
        .standard_fields
        .contains(&AnalysisTreeStandardField::TargetCenterZ);
    let root = RootTree::open(py, &path, tree, read_target)?;
    let branches = root.branches(py)?;
    for required in [RUN, EVENT, COMBOS, BEAM_INDEX] {
        if !branches.contains(required) {
            return Err(invalid(format!(
                "{} ({}): required Analysis Tree branch {required} is missing",
                path.display(),
                root.name
            )));
        }
    }
    for (slot, p4) in &schema.p4s {
        for branch in std::iter::once(p4.branch.as_str()).chain(p4.index_branch.as_deref()) {
            if !branches.contains(branch) {
                return Err(invalid(format!(
                    "{} ({}): slot {slot:?} needs missing branch {branch}",
                    path.display(),
                    root.name
                )));
            }
        }
    }
    let target_z = if read_target {
        root.target_center_z(py)
            .map_err(|error| invalid(format!("{} ({}): {error}", path.display(), root.name)))?
    } else {
        None
    };
    let plan = Arc::new(Plan {
        path,
        name: root.name.clone(),
        entries: root.entries,
        p4s: schema.p4s.clone(),
        fields: standard_fields(&branches, target_z, &schema.standard_fields),
        need_beam_count: branches.contains(BEAMS),
        target_z,
    });
    drop(root);
    let options = PyDict::new(py);
    options.set_item("schema", plan.describe(py)?)?;
    options.set_item("cache", "streaming")?;
    let factory = Py::new(py, BatchFactory(plan))?;
    let dataset = py.import("laddu")?.getattr("Dataset")?.call_method(
        "from_batches",
        (factory,),
        Some(&options),
    )?;
    Ok(DatasetResult(dataset.unbind()))
}

#[pyclass]
struct BatchFactory(Arc<Plan>);

#[pymethods]
impl BatchFactory {
    #[pyo3(signature = (*, chunk_size, rank, nranks))]
    fn __call__(
        &self,
        py: Python<'_>,
        chunk_size: Option<usize>,
        rank: usize,
        nranks: usize,
    ) -> PyResult<AnalysisBatches> {
        if nranks != 1 || rank != 0 {
            return Err(invalid(
                "Analysis Trees currently use laddu's generic partitioning",
            ));
        }
        let root = RootTree::open(py, &self.0.path, Some(&self.0.name), false)?;
        if root.entries != self.0.entries {
            return Err(invalid(format!(
                "{} ({}) changed entry count after opening the dataset",
                self.0.path.display(),
                self.0.name
            )));
        }
        Ok(AnalysisBatches {
            plan: Arc::clone(&self.0),
            root: Some(root),
            block: None,
            entry: 0,
            pending: Vec::new().into_iter(),
            chunk_size: chunk_size.unwrap_or(4096).max(1),
        })
    }
}

#[pyclass]
struct AnalysisBatches {
    plan: Arc<Plan>,
    root: Option<RootTree>,
    block: Option<Py<PyDict>>,
    entry: u64,
    pending: vec::IntoIter<Row>,
    chunk_size: usize,
}

struct Row {
    run: u32,
    event: u64,
    entry: u64,
    combo: u32,
    beam: u32,
    p4s: Vec<[f64; 4]>,
    scalars: Vec<f64>,
    ndf: u32,
}

struct Entry<'a, 'py> {
    arrays: &'a Bound<'py, PyDict>,
    offset: usize,
}

impl<'py> Entry<'_, 'py> {
    fn value(&self, branch: &str) -> PyResult<Bound<'py, PyAny>> {
        self.arrays.as_any().get_item(branch)?.get_item(self.offset)
    }

    fn combo_array(&self, branch: &str, expected: usize) -> PyResult<Bound<'py, PyAny>> {
        let array = self.value(branch)?;
        let observed = array.len()?;
        if observed != expected {
            return Err(invalid(format!(
                "{branch} has {observed} values, expected {expected} combinations"
            )));
        }
        Ok(array)
    }
}

fn get_vector(array: &Bound<'_, PyAny>, index: usize) -> PyResult<[f64; 4]> {
    let vector = array.get_item(index)?;
    let spatial = vector.call_method1("member", ("fP",))?;
    Ok([
        vector.call_method1("member", ("fE",))?.extract()?,
        spatial.call_method1("member", ("fX",))?.extract()?,
        spatial.call_method1("member", ("fY",))?.extract()?,
        spatial.call_method1("member", ("fZ",))?.extract()?,
    ])
}

fn shared_index(indices: &Bound<'_, PyAny>, combo: usize, limit: Option<usize>) -> PyResult<u32> {
    let index: i64 = indices.get_item(combo)?.extract()?;
    let index = u32::try_from(index)
        .map_err(|_| invalid(format!("combination {combo}: invalid shared index {index}")))?;
    if let Some(limit) = limit
        && index as usize >= limit
    {
        return Err(invalid(format!(
            "combination {combo}: shared index {index} is outside {limit} objects"
        )));
    }
    Ok(index)
}

fn read_entry(plan: &Plan, entry: &Entry<'_, '_>, source_entry: u64) -> PyResult<Vec<Row>> {
    let n = entry.value(COMBOS)?.extract::<u32>()? as usize;
    if n == 0 {
        return Ok(Vec::new());
    }
    let beam_indices = entry.combo_array(BEAM_INDEX, n)?;
    let beams = plan
        .need_beam_count
        .then(|| entry.value(BEAMS)?.extract::<usize>())
        .transpose()?;
    let run = entry.value(RUN)?.extract()?;
    let event = entry.value(EVENT)?.extract()?;
    let mut rows = Vec::with_capacity(n);
    for combo in 0..n {
        let beam = shared_index(&beam_indices, combo, beams)
            .map_err(|error| invalid(format!("{BEAM_INDEX}: {error}")))?;
        rows.push(Row {
            run,
            event,
            entry: source_entry,
            combo: combo as u32,
            beam,
            p4s: Vec::with_capacity(plan.p4s.len()),
            scalars: Vec::new(),
            ndf: 0,
        });
    }
    for (slot, p4) in &plan.p4s {
        let result = (|| {
            let (vectors, indices) = if let Some(index) = &p4.index_branch {
                (entry.value(&p4.branch)?, Some(entry.combo_array(index, n)?))
            } else {
                (entry.combo_array(&p4.branch, n)?, None)
            };
            let len = vectors.len()?;
            for (combo, row) in rows.iter_mut().enumerate() {
                let index = match &indices {
                    Some(indices) => shared_index(indices, combo, Some(len))? as usize,
                    None => combo,
                };
                row.p4s.push(
                    get_vector(&vectors, index)
                        .map_err(|error| invalid(format!("combination {combo}: {error}")))?,
                );
            }
            Ok::<_, PyErr>(())
        })();
        result.map_err(|error| invalid(format!("slot {slot:?}, branch {}: {error}", p4.branch)))?;
    }
    let mut beam_x4 = None;
    for field in &plan.fields {
        use AnalysisTreeStandardField::{
            BeamPosition, BeamTime, FitChi2, FitNdf, RfTime, TargetCenterZ,
        };
        match field {
            FitChi2 | RfTime => {
                let name = if *field == FitChi2 { CHI2 } else { RF };
                let values = entry.combo_array(name, n)?;
                for (combo, row) in rows.iter_mut().enumerate() {
                    row.scalars.push(values.get_item(combo)?.extract()?);
                }
            }
            FitNdf => {
                let values = entry.combo_array(NDF, n)?;
                for (combo, row) in rows.iter_mut().enumerate() {
                    row.ndf = values.get_item(combo)?.extract()?;
                }
            }
            BeamTime | BeamPosition => {
                if beam_x4.is_none() {
                    beam_x4 = Some(entry.value(BEAM_X4)?);
                }
                let branch = beam_x4.as_ref().expect("filled above");
                let limit = branch.len()?;
                for row in &mut rows {
                    if row.beam as usize >= limit {
                        return Err(invalid(format!(
                            "{BEAM_X4}: combination {} has a beam index {} outside {limit} objects",
                            row.combo, row.beam
                        )));
                    }
                    let vector = get_vector(branch, row.beam as usize)?;
                    if *field == BeamTime {
                        row.scalars.push(vector[0]);
                    } else {
                        row.scalars.extend_from_slice(&vector[1..]);
                    }
                }
            }
            TargetCenterZ => {
                for row in &mut rows {
                    row.scalars.push(
                        plan.target_z
                            .expect("metadata checked before selecting fields"),
                    );
                }
            }
        }
    }
    Ok(rows)
}

#[pymethods]
impl AnalysisBatches {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let mut rows = Vec::with_capacity(self.chunk_size);
        while rows.len() < self.chunk_size {
            rows.extend(self.pending.by_ref().take(self.chunk_size - rows.len()));
            if rows.len() == self.chunk_size || self.entry == self.plan.entries {
                break;
            }
            let Some(root) = &self.root else {
                break;
            };
            let offset = self.entry % ENTRIES_PER_READ;
            if self.block.is_none() || offset == 0 {
                match root.read_block(py, &self.plan.selected_branches(), self.entry) {
                    Ok(block) => self.block = Some(block),
                    Err(error) => {
                        self.block = None;
                        self.root = None;
                        return Err(self.plan.context(self.entry, error));
                    }
                }
            }
            let block = self.block.as_ref().expect("block loaded above");
            let entry = Entry {
                arrays: block.bind(py),
                offset: offset as usize,
            };
            let next = read_entry(&self.plan, &entry, self.entry);
            match next {
                Ok(decoded) => {
                    self.entry += 1;
                    self.pending = decoded.into_iter();
                }
                Err(error) => {
                    self.block = None;
                    self.root = None;
                    return Err(self.plan.context(self.entry, error));
                }
            }
        }
        if self.entry == self.plan.entries && self.pending.len() == 0 {
            self.block = None;
            self.root = None;
        }
        if rows.is_empty() {
            return Ok(None);
        }
        batch(py, &self.plan, &rows).map(Some)
    }
}

fn batch<'py>(py: Python<'py>, plan: &Plan, rows: &[Row]) -> PyResult<Bound<'py, PyDict>> {
    let p4s = PyDict::new(py);
    for (index, (name, _)) in plan.p4s.iter().enumerate() {
        let values = rows.iter().flat_map(|row| row.p4s[index]).collect();
        let array = Array2::from_shape_vec((rows.len(), 4), values)
            .map_err(|error| invalid(error.to_string()))?;
        p4s.set_item(name, array.into_pyarray(py))?;
    }
    let scalars = PyDict::new(py);
    for (index, name) in plan
        .fields
        .iter()
        .flat_map(|field| field.scalar_names())
        .enumerate()
    {
        scalars.set_item(
            *name,
            rows.iter()
                .map(|row| row.scalars[index])
                .collect::<Vec<_>>()
                .into_pyarray(py),
        )?;
    }
    let columns = PyDict::new(py);
    columns.set_item(
        IDS[0].0,
        rows.iter()
            .map(|row| row.run)
            .collect::<Vec<_>>()
            .into_pyarray(py),
    )?;
    columns.set_item(
        IDS[1].0,
        rows.iter()
            .map(|row| row.event)
            .collect::<Vec<_>>()
            .into_pyarray(py),
    )?;
    columns.set_item(
        IDS[2].0,
        rows.iter()
            .map(|row| row.entry)
            .collect::<Vec<_>>()
            .into_pyarray(py),
    )?;
    columns.set_item(
        IDS[3].0,
        rows.iter()
            .map(|row| row.combo)
            .collect::<Vec<_>>()
            .into_pyarray(py),
    )?;
    columns.set_item(
        IDS[4].0,
        rows.iter()
            .map(|row| row.beam)
            .collect::<Vec<_>>()
            .into_pyarray(py),
    )?;
    if plan.fields.contains(&AnalysisTreeStandardField::FitNdf) {
        columns.set_item(
            "kinfit_ndf",
            rows.iter()
                .map(|row| row.ndf)
                .collect::<Vec<_>>()
                .into_pyarray(py),
        )?;
    }
    let batch = PyDict::new(py);
    batch.set_item("p4s", p4s)?;
    batch.set_item("scalars", scalars)?;
    batch.set_item("columns", columns)?;
    Ok(batch)
}
