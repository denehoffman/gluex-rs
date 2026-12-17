use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
};

use froot::{PrimitiveType, RecordView, ScalarValue, Shape, TTree, io::FileSource};
use pyo3::{exceptions::PyValueError, prelude::*};

use super::analysis_tree::{AnalysisTreeCuts, CHI2, COMBOS, FITTED_BEAM, NDF};

const ENTRIES_PER_READ: u64 = 1024;

pub(super) fn invalid(message: impl Into<String>) -> PyErr {
    PyValueError::new_err(message.into())
}

fn error(e: impl std::fmt::Display) -> PyErr {
    invalid(e.to_string())
}

fn text(bytes: &[u8]) -> PyResult<String> {
    std::str::from_utf8(bytes).map(str::to_owned).map_err(error)
}

pub(super) struct RootTree {
    path: PathBuf,
    branches: BTreeSet<String>,
    counts: BTreeMap<String, String>,
    info: Option<froot::UserInfo>,
    pub(super) name: String,
    pub(super) tree_names: Vec<String>,
    pub(super) entries: u64,
}

impl RootTree {
    pub(super) fn open(path: &Path, requested: Option<&str>, user_info: bool) -> PyResult<Self> {
        Self::inspect(path, requested, user_info)
            .map_err(|e| invalid(format!("{}: {e}", path.display())))
    }

    fn inspect(path: &Path, requested: Option<&str>, user_info: bool) -> PyResult<Self> {
        let file = froot::open(path).map_err(error)?;
        let mut names = BTreeSet::new();
        for key in file.keys() {
            let key = key.map_err(error)?;
            if key.class_name() == b"TTree" {
                names.insert(text(key.name())?);
            }
        }
        let tree_names: Vec<_> = names.into_iter().collect();
        let name = match (requested, tree_names.as_slice()) {
            (Some(name), _) if tree_names.iter().any(|n| n == name) => name.to_owned(),
            (Some(name), _) => {
                return Err(invalid(format!(
                    "no TTree {name:?}. Available trees: {}",
                    tree_names.join(", ")
                )));
            }
            (None, [name]) => name.clone(),
            (None, []) => return Err(invalid("file has no TTree")),
            (None, _) => {
                return Err(invalid(format!(
                    "multiple TTrees: {}. Specify tree=.",
                    tree_names.join(", ")
                )));
            }
        };
        let tree = file.tree(&name).map_err(error)?;
        let branches = tree
            .branches()
            .map(|b| text(b.name()))
            .collect::<PyResult<_>>()?;
        let mut counts = BTreeMap::new();
        // group resolves the actual counter leaf, even when several arrays happen
        // to have the same length on every event.
        for field in tree.schema().fields() {
            if matches!(
                field.shape(),
                Some(Shape::Primitive(PrimitiveType::I32 | PrimitiveType::U32))
            ) && let Ok(group) = tree.group(field.name())
            {
                for array in group.schema().fields() {
                    counts.insert(text(array.name())?, text(field.name())?);
                }
            }
        }
        let info = if user_info {
            tree.load_user_info().map_err(error)?
        } else {
            None
        };
        Ok(Self {
            path: path.to_owned(),
            name,
            tree_names,
            entries: tree.entries(),
            branches,
            counts,
            info,
        })
    }

    pub(super) fn branches(&self) -> BTreeSet<String> {
        self.branches.clone()
    }

    pub(super) fn count_branch(&self, branch: &str) -> Option<&str> {
        self.counts.get(branch).map(String::as_str)
    }

    pub(super) fn target_center_z(&self) -> PyResult<Option<f64>> {
        let Some(map) = self.user_info_string_map("MiscInfoMap")? else {
            return Ok(None);
        };
        let Some(value) = map.get("Target__CenterZ") else {
            return Ok(None);
        };
        value
            .parse::<f64>()
            .ok()
            .filter(|z| z.is_finite())
            .map(Some)
            .ok_or_else(|| invalid(format!("invalid Target__CenterZ {value:?}")))
    }

    fn user_info(&self, name: &str) -> PyResult<Option<froot::UserInfoEntry<'_>>> {
        self.info
            .as_ref()
            .map(|info| info.find_unique_named(name.as_bytes()))
            .transpose()
            .map(Option::flatten)
            .map_err(error)
    }

    pub(super) fn particle_names(&self) -> PyResult<Vec<String>> {
        let Some(list) = self.user_info("ParticleNameList")? else {
            return Ok(Vec::new());
        };
        list.string_list()
            .ok_or_else(|| invalid("invalid ParticleNameList"))?
            .entries()
            .map(|item| text(item.value.ok_or_else(|| invalid("null particle name"))?))
            .collect()
    }

    pub(super) fn user_info_string_map(
        &self,
        name: &str,
    ) -> PyResult<Option<BTreeMap<String, String>>> {
        let Some(entry) = self.user_info(name)? else {
            return Ok(None);
        };
        let malformed = || invalid(format!("Invalid or duplicate entry in {name}"));
        let mut map = BTreeMap::new();
        for pair in entry.string_map().ok_or_else(malformed)?.pairs() {
            let key = text(pair.key.ok_or_else(malformed)?)?;
            let value = text(pair.value.ok_or_else(malformed)?)?;
            if map.insert(key, value).is_some() {
                return Err(malformed());
            }
        }
        Ok(Some(map))
    }
}

// froot views borrow a file and are thread-local. Keep only owned values across
// Python calls, which may be made by different threads of a streaming dataset.
pub(super) struct TreeScan {
    path: PathBuf,
    name: String,
    entries: u64,
    branches: Vec<String>,
    block: Vec<Entry>,
    start: u64,
    cuts: Option<AnalysisTreeCuts>,
    links: Option<Arc<[Option<u64>]>>,
}

impl TreeScan {
    pub(super) fn new(root: RootTree, branches: Vec<String>) -> Self {
        Self {
            path: root.path,
            name: root.name,
            entries: root.entries,
            branches,
            block: Vec::new(),
            start: 0,
            cuts: None,
            links: None,
        }
    }

    pub(super) fn with_links(mut self, links: Option<Arc<[Option<u64>]>>) -> Self {
        self.links = links;
        self
    }

    pub(super) fn includes(&self, entry: u64) -> bool {
        self.links
            .as_ref()
            .is_none_or(|links| links[entry as usize].is_some())
    }

    pub(super) fn with_cuts(mut self, cuts: Option<AnalysisTreeCuts>) -> Self {
        self.cuts = cuts;
        self
    }

    pub(super) fn entry(&mut self, py: Python<'_>, entry: u64) -> PyResult<&Entry> {
        if entry < self.start || entry - self.start >= self.block.len() as u64 {
            self.block.clear();
            self.start = entry;
            self.block = py.detach(|| self.read_block(entry))?;
        }
        self.block
            .get((entry - self.start) as usize)
            .ok_or_else(|| invalid(format!("missing entry {entry}")))
    }

    fn read_block(&self, start: u64) -> PyResult<Vec<Entry>> {
        let file = froot::open(&self.path).map_err(error)?;
        let tree = file.tree(&self.name).map_err(error)?;
        let mut keep: Vec<_> =
            (start..start.saturating_add(ENTRIES_PER_READ).min(self.entries)).collect();
        let mut rows: Vec<_> = (0..keep.len()).map(|_| Entry::default()).collect();
        // Preserve block offsets while avoiding the object branches of rejected MC.
        keep.retain(|&index| self.includes(index));
        let mut remaining: Vec<_> = self.branches.iter().map(String::as_str).collect();
        // Evaluate the inexpensive fit cut first. Fetch fitted beam vectors only
        // for surviving events and defer the other objects until both cuts pass.
        if let Some(cuts) = self.cuts {
            let mut fields = vec![COMBOS];
            if cuts.max_chi2_ndf.is_some() {
                fields.extend([CHI2, NDF]);
            }
            project(&tree, &fields, &keep, start, &mut rows)?;
            remaining.retain(|name| !fields.contains(name));
            for &i in &keep {
                let row = &mut rows[(i - start) as usize];
                row.combos = Some(row.fit_combos(cuts.max_chi2_ndf)?);
            }
            keep.retain(|&i| rows[(i - start) as usize].selected());
            if let Some((low, high)) = cuts.fitted_beam_energy {
                project(&tree, &[FITTED_BEAM], &keep, start, &mut rows)?;
                remaining.retain(|&name| name != FITTED_BEAM);
                for &i in &keep {
                    let row = &mut rows[(i - start) as usize];
                    let mut selected = Vec::new();
                    let beams = row.array(FITTED_BEAM, row.integer(COMBOS)?, "combinations")?;
                    for &index in row.combos.as_deref().unwrap_or_default() {
                        if (low..=high).contains(&beams.vector(index)?[0]) {
                            selected.push(index);
                        }
                    }
                    row.combos = Some(selected);
                }
                keep.retain(|&i| rows[(i - start) as usize].selected());
            }
        }
        project(&tree, &remaining, &keep, start, &mut rows)?;
        Ok(rows)
    }
}

fn project(
    tree: &TTree<'_, FileSource>,
    names: &[&str],
    keep: &[u64],
    start: u64,
    rows: &mut [Entry],
) -> PyResult<()> {
    if names.is_empty() || keep.is_empty() {
        return Ok(());
    }
    let selected = tree.select(names).map_err(error)?;
    for row in selected.rows_for(keep).map_err(error)? {
        let row = row.map_err(error)?;
        let entry = &mut rows[(row.entry() - start) as usize];
        for (&name, field) in names.iter().zip(row.schema().fields()) {
            let value = Value::read(&row, &field)
                .map_err(|e| invalid(format!("entry {} branch {name}: {e}", row.entry())))?;
            entry.values.insert(name.to_owned(), value);
        }
    }
    Ok(())
}

type Vector = [f64; 4];

fn vector(v: RecordView<'_>) -> Result<Vector, froot::Error> {
    Ok([
        v.get("fE")?,
        v.get(["fP", "fX"])?,
        v.get(["fP", "fY"])?,
        v.get(["fP", "fZ"])?,
    ])
}

enum Value {
    Scalar(ScalarValue),
    Vector(Vector),
    Array(Array),
}

impl Value {
    fn read(row: &froot::ScanRow, field: &froot::FieldHandle) -> PyResult<Self> {
        let view = row.view();
        match field.shape() {
            Some(Shape::Primitive(_)) => Ok(Self::Scalar(view.scalar(field).map_err(error)?)),
            Some(Shape::Sequence | Shape::FixedArray(_)) => {
                let values = if field.sequence_primitive().is_some() {
                    view.primitive_sequence(field).map_err(error)?.values()
                } else {
                    view.fixed_array(field).map_err(error)?.values()
                };
                Ok(Self::Array(Array::Numbers(
                    (0..values.len())
                        .map(|i| values.get(i).expect("valid scalar index"))
                        .collect(),
                )))
            }
            Some(Shape::Record) => {
                let record = view.record(field).map_err(error)?;
                if let Some(elements) = record.field_named(b"elements").map_err(error)? {
                    let slots = record.sequence(&elements).map_err(error)?;
                    let vectors = (0..slots.len())
                        .map(|i| slots.optional_row(i)?.map(vector).transpose())
                        .collect::<Result<_, froot::Error>>()
                        .map_err(error)?;
                    Ok(Self::Array(Array::Vectors(vectors)))
                } else {
                    vector(record).map(Self::Vector).map_err(error)
                }
            }
            shape => Err(invalid(format!("unsupported branch shape {shape:?}"))),
        }
    }
}

fn integer<T: TryFrom<i128>>(value: ScalarValue) -> PyResult<T> {
    let v: i128 = match value {
        ScalarValue::I8(v) => v.into(),
        ScalarValue::U8(v) => v.into(),
        ScalarValue::I16(v) => v.into(),
        ScalarValue::U16(v) => v.into(),
        ScalarValue::I32(v) => v.into(),
        ScalarValue::U32(v) => v.into(),
        ScalarValue::I64(v) => v.into(),
        ScalarValue::U64(v) => v.into(),
        _ => return Err(invalid(format!("expected integer, found {value:?}"))),
    };
    T::try_from(v).map_err(|_| invalid(format!("integer {v} out of range")))
}

#[allow(clippy::cast_precision_loss)]
fn number(value: ScalarValue) -> PyResult<f64> {
    Ok(match value {
        ScalarValue::F64(v) => v,
        ScalarValue::F32(v) => v.into(),
        ScalarValue::Bool(v) => f64::from(v),
        v => integer::<i128>(v)? as f64,
    })
}

pub(super) enum Array {
    Numbers(Vec<ScalarValue>),
    Vectors(Vec<Option<Vector>>),
}

impl Array {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Numbers(v) => v.len(),
            Self::Vectors(v) => v.len(),
        }
    }
    fn value(&self, index: usize) -> PyResult<ScalarValue> {
        let Self::Numbers(v) = self else {
            return Err(invalid("expected numeric array"));
        };
        v.get(index)
            .copied()
            .ok_or_else(|| invalid(format!("index {index} out of range")))
    }
    pub(super) fn integer<T: TryFrom<i128>>(&self, index: usize) -> PyResult<T> {
        integer(self.value(index)?)
    }
    pub(super) fn integers<T: TryFrom<i128>>(&self) -> PyResult<Vec<T>> {
        (0..self.len()).map(|i| self.integer(i)).collect()
    }
    pub(super) fn number(&self, index: usize) -> PyResult<f64> {
        number(self.value(index)?)
    }
    pub(super) fn vector(&self, index: usize) -> PyResult<Vector> {
        let Self::Vectors(v) = self else {
            return Err(invalid("expected TLorentzVector collection"));
        };
        v.get(index)
            .copied()
            .flatten()
            .ok_or_else(|| invalid(format!("missing TLorentzVector at index {index}")))
    }
}

#[derive(Default)]
pub(super) struct Entry {
    values: BTreeMap<String, Value>,
    pub(super) combos: Option<Vec<usize>>,
}

impl Entry {
    fn selected(&self) -> bool {
        self.combos.as_ref().is_none_or(|v| !v.is_empty())
    }
    fn fit_combos(&self, limit: Option<f64>) -> PyResult<Vec<usize>> {
        let n = self.integer::<u32>(COMBOS)? as usize;
        let Some(limit) = limit else {
            return Ok((0..n).collect());
        };
        let chi = self.array(CHI2, n, "combinations")?;
        let ndf = self.array(NDF, n, "combinations")?;
        let mut selected = Vec::new();
        for i in 0..n {
            let chi = chi.number(i)?;
            let ndf = ndf.number(i)?;
            if ndf > 0. && chi >= 0. && chi / ndf < limit {
                selected.push(i);
            }
        }
        Ok(selected)
    }
    fn scalar(&self, name: &str) -> PyResult<ScalarValue> {
        match self.values.get(name) {
            Some(Value::Scalar(v)) => Ok(*v),
            _ => Err(invalid(format!("expected scalar {name}"))),
        }
    }
    pub(super) fn integer<T: TryFrom<i128>>(&self, name: &str) -> PyResult<T> {
        integer(self.scalar(name)?)
    }
    pub(super) fn number(&self, name: &str) -> PyResult<f64> {
        number(self.scalar(name)?)
    }
    pub(super) fn vector(&self, name: &str) -> PyResult<Vector> {
        match self.values.get(name) {
            Some(Value::Vector(v)) => Ok(*v),
            _ => Err(invalid(format!("expected TLorentzVector {name}"))),
        }
    }
    pub(super) fn collection(&self, name: &str) -> PyResult<&Array> {
        match self.values.get(name) {
            Some(Value::Array(v)) => Ok(v),
            _ => Err(invalid(format!("expected array {name}"))),
        }
    }
    pub(super) fn array(&self, name: &str, expected: usize, count_name: &str) -> PyResult<&Array> {
        let array = self.collection(name)?;
        let observed = array.len();
        if observed != expected {
            return Err(invalid(format!(
                "{name} has {observed} values, expected {expected} {count_name}"
            )));
        }
        Ok(array)
    }
}
