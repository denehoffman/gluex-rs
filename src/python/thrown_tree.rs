use std::{collections::BTreeSet, path::PathBuf, sync::Arc};

use numpy::{IntoPyArray, ndarray::Array2};
use pyo3::{exceptions::PyTypeError, prelude::*, types::PyDict};

use super::{
    channels::channels::PyReaction,
    core::PyParticle,
    io::io::DatasetResult,
    root_tree::{Entry, RootTree, TreeScan, invalid, lorentz_vector},
};

const RUN: &str = "RunNumber";
const EVENT: &str = "EventNumber";
pub(super) const COUNT: &str = "NumThrown";
pub(super) const PID: &str = "Thrown__PID";
const PARENT: &str = "Thrown__ParentIndex";
pub(super) const PARTICLE_P4: &str = "Thrown__P4";
const BEAM_P4: &str = "ThrownBeam__P4";
const WEIGHT: &str = "MCWeight";
const IDENTIFIERS: [(&str, &str); 3] = [
    ("run_number", "uint32"),
    ("event_number", "uint64"),
    ("source_entry", "uint64"),
];

pub(super) fn has_thrown_kinematics(branches: &BTreeSet<String>) -> bool {
    [COUNT, PID, PARENT, PARTICLE_P4]
        .into_iter()
        .all(|name| branches.contains(name))
}

#[derive(Clone)]
enum Selection {
    Beam,
    Particle { pdg: isize, parent: Parent<String> },
}

#[derive(Clone, PartialEq, Eq)]
enum Parent<T> {
    Any,
    Primary,
    Slot(T),
}

/// A four-vector from the generated beam or an event's thrown particle list.
#[pyclass(module = "gluex.io", frozen, skip_from_py_object)]
#[derive(Clone)]
pub(crate) struct ThrownTreeP4(Selection);

#[pymethods]
impl ThrownTreeP4 {
    /// Select the stored beam four-vector (`ThrownBeam__P4`).
    #[staticmethod]
    fn beam() -> Self {
        Self(Selection::Beam)
    }

    /// Select a species. `parent` names another output slot in this schema.
    #[staticmethod]
    #[pyo3(signature = (particle, *, parent = None))]
    fn particle(particle: PyRef<'_, PyParticle>, parent: Option<String>) -> PyResult<Self> {
        Self::select(particle.to_pdg(), parent.map_or(Parent::Any, Parent::Slot))
    }

    /// Selected PDG ID. The beam selector has no particle-list PDG ID.
    #[getter]
    fn pdg_id(&self) -> Option<isize> {
        match &self.0 {
            Selection::Beam => None,
            Selection::Particle { pdg, .. } => Some(*pdg),
        }
    }

    /// Name of the required parent slot, when selected by parent.
    #[getter]
    fn parent(&self) -> Option<&str> {
        match &self.0 {
            Selection::Particle {
                parent: Parent::Slot(name),
                ..
            } => Some(name),
            _ => None,
        }
    }

    /// Whether the selected particle must have no stored parent.
    #[getter]
    fn primary(&self) -> bool {
        matches!(
            self.0,
            Selection::Particle {
                parent: Parent::Primary,
                ..
            }
        )
    }
}

impl ThrownTreeP4 {
    fn select(pdg: isize, parent: Parent<String>) -> PyResult<Self> {
        if pdg == 0 {
            return Err(invalid("thrown particle selection needs a known PDG ID"));
        }
        Ok(Self(Selection::Particle { pdg, parent }))
    }
}

#[derive(Clone)]
struct Group {
    pdg: isize,
    parent: Parent<usize>,
    slots: Vec<usize>,
}

/// Ordered named four-vectors for a Thrown Tree.
/// Repeated selections require one match per slot and use stored particle order.
#[pyclass(module = "gluex.io", frozen, skip_from_py_object)]
pub(crate) struct ThrownTreeSchema {
    slots: Vec<(String, ThrownTreeP4)>,
    groups: Vec<Group>,
}

#[pymethods]
impl ThrownTreeSchema {
    /// Supply explicit selectors or a ReactionFilter reaction.
    /// With a reaction, the tree must store the declared parents and children.
    #[new]
    #[pyo3(signature = (p4s: "dict[str, ThrownTreeP4] | None" = None, *, reaction=None))]
    fn new(p4s: Option<&Bound<'_, PyDict>>, reaction: Option<&PyReaction>) -> PyResult<Self> {
        let slots = match (p4s, reaction) {
            (Some(p4s), None) => explicit_slots(p4s)?,
            (None, Some(reaction)) => reaction_slots(reaction)?,
            _ => {
                return Err(PyTypeError::new_err(
                    "supply exactly one of p4s or reaction",
                ));
            }
        };
        let groups = particle_groups(&slots)?;
        Ok(Self { slots, groups })
    }

    #[getter]
    fn p4s<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let p4s = PyDict::new(py);
        for (name, selector) in &self.slots {
            p4s.set_item(name, Py::new(py, selector.clone())?)?;
        }
        Ok(p4s)
    }
}

fn explicit_slots(p4s: &Bound<'_, PyDict>) -> PyResult<Vec<(String, ThrownTreeP4)>> {
    p4s.iter()
        .map(|(name, selector)| {
            let name: String = name.extract()?;
            if IDENTIFIERS.iter().any(|(id, _)| *id == name) {
                return Err(invalid(format!(
                    "{name:?} is a reserved Thrown Tree output name"
                )));
            }
            let selector = selector.extract::<PyRef<'_, ThrownTreeP4>>()?;
            Ok((name, selector.clone()))
        })
        .collect()
}

fn reaction_slots(reaction: &PyReaction) -> PyResult<Vec<(String, ThrownTreeP4)>> {
    let mut slots = vec![("beam".to_owned(), ThrownTreeP4::beam())];
    for slot in reaction.0.slots() {
        let (Some((step, _)), Some(particle)) = (slot.position(), slot.particle()) else {
            continue;
        };
        let parent = reaction.0.steps()[step]
            .parent()
            .map_or(Parent::Primary, |parent| Parent::Slot(parent.to_owned()));
        let selector = ThrownTreeP4::select(particle.to_pdg(), parent)
            .map_err(|error| invalid(format!("slot {:?}: {error}", slot.name())))?;
        slots.push((slot.name().to_owned(), selector));
    }
    Ok(slots)
}

fn particle_groups(slots: &[(String, ThrownTreeP4)]) -> PyResult<Vec<Group>> {
    let mut groups: Vec<Group> = Vec::new();
    for (slot, (name, selector)) in slots.iter().enumerate() {
        let Selection::Particle { pdg, parent } = &selector.0 else {
            continue;
        };
        let parent_index = match parent {
            Parent::Any => Parent::Any,
            Parent::Primary => Parent::Primary,
            Parent::Slot(parent_name) => Parent::Slot(
                slots
                    .iter()
                    .position(|(candidate, selector)| {
                        candidate == parent_name && matches!(selector.0, Selection::Particle { .. })
                    })
                    .ok_or_else(|| {
                        invalid(format!(
                            "slot {name:?} needs a thrown particle slot named {parent_name:?}"
                        ))
                    })?,
            ),
        };
        if let Some(group) = groups
            .iter_mut()
            .find(|g| g.pdg == *pdg && g.parent == parent_index)
        {
            group.slots.push(slot);
        } else {
            groups.push(Group {
                pdg: *pdg,
                parent: parent_index,
                slots: vec![slot],
            });
        }
    }
    let mut resolved = vec![false; slots.len()];
    let mut ordered = Vec::with_capacity(groups.len());
    while !groups.is_empty() {
        let ready = groups
            .iter()
            .position(|g| match g.parent {
                Parent::Slot(index) => resolved[index],
                _ => true,
            })
            .ok_or_else(|| invalid("cycle in Thrown Tree schema parent slots"))?;
        let group = groups.remove(ready);
        for &slot in &group.slots {
            resolved[slot] = true;
        }
        ordered.push(group);
    }
    Ok(ordered)
}

impl Group {
    fn assign(
        &self,
        plan: &Plan,
        pids: &[isize],
        parents: &[i32],
        selected: &mut [Option<usize>],
    ) -> PyResult<()> {
        let parent = match self.parent {
            Parent::Any => Parent::Any,
            Parent::Primary => Parent::Primary,
            Parent::Slot(slot) => {
                Parent::Slot(selected[slot].expect("parent group resolves before its children"))
            }
        };
        let matches: Vec<_> = pids
            .iter()
            .copied()
            .zip(parents.iter().copied())
            .enumerate()
            .filter_map(|(index, (pid, stored_parent))| {
                let matches_parent = match parent {
                    Parent::Any => true,
                    Parent::Primary => stored_parent == -1,
                    Parent::Slot(parent) => usize::try_from(stored_parent) == Ok(parent),
                };
                (pid == self.pdg && matches_parent).then_some(index)
            })
            .collect();
        if matches.len() != self.slots.len() {
            let names = self
                .slots
                .iter()
                .map(|&slot| plan.names[slot].as_str())
                .collect::<Vec<_>>();
            let parent_description = match self.parent {
                Parent::Any => String::new(),
                Parent::Primary => " with no stored parent".to_owned(),
                Parent::Slot(slot) => format!(" with parent slot {:?}", plan.names[slot]),
            };
            return Err(invalid(format!(
                "slots {} for PDG ID {}{parent_description} need exactly {} matching particles, found {}",
                names.join(", "),
                self.pdg,
                self.slots.len(),
                matches.len()
            )));
        }
        for (&slot, index) in self.slots.iter().zip(matches) {
            if selected.contains(&Some(index)) {
                return Err(invalid(format!(
                    "slot {:?} reuses thrown particle index {index}",
                    plan.names[slot]
                )));
            }
            selected[slot] = Some(index);
        }
        Ok(())
    }
}

struct Plan {
    path: PathBuf,
    tree: String,
    entries: u64,
    names: Vec<String>,
    groups: Vec<Group>,
    has_beam: bool,
    has_weight: bool,
    branches: Vec<String>,
}

impl Plan {
    fn describe<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let schema = PyDict::new(py);
        let columns = PyDict::new(py);
        for (name, dtype) in IDENTIFIERS {
            columns.set_item(name, dtype)?;
        }
        schema.set_item("p4s", &self.names)?;
        schema.set_item("scalars", Vec::<String>::new())?;
        schema.set_item("columns", columns)?;
        schema.set_item("weights", self.has_weight)?;
        Ok(schema)
    }

    fn context(&self, entry: u64, error: impl std::fmt::Display) -> PyErr {
        invalid(format!(
            "{} ({}) entry {entry}: {error}",
            self.path.display(),
            self.tree
        ))
    }
}

/// Project a native GlueX Thrown Tree into a lazy laddu Dataset, one row per event.
#[pyfunction]
#[pyo3(signature = (path, *, schema, tree = None))]
pub(crate) fn read_thrown_tree(
    py: Python<'_>,
    path: PathBuf,
    schema: &ThrownTreeSchema,
    tree: Option<&str>,
) -> PyResult<DatasetResult> {
    let path = std::fs::canonicalize(&path)
        .map_err(|error| invalid(format!("{}: {error}", path.display())))?;
    let root = RootTree::open(py, &path, tree, false)?;
    let available = root.branches(py)?;
    let has_beam = schema
        .slots
        .iter()
        .any(|(_, selector)| matches!(selector.0, Selection::Beam));
    let has_weight = available.contains(WEIGHT);
    let branches = projected_branches(&available, !schema.groups.is_empty(), has_beam, has_weight)
        .map_err(|error| invalid(format!("{} ({}): {error}", path.display(), root.name)))?;
    let plan = Arc::new(Plan {
        path,
        tree: root.name.clone(),
        entries: root.entries,
        names: schema.slots.iter().map(|(name, _)| name.clone()).collect(),
        groups: schema.groups.clone(),
        has_beam,
        has_weight,
        branches,
    });
    drop(root);
    let options = PyDict::new(py);
    options.set_item("schema", plan.describe(py)?)?;
    options.set_item("cache", "streaming")?;
    let factory = Py::new(py, ThrownBatchFactory(plan))?;
    let dataset = py.import("laddu")?.getattr("Dataset")?.call_method(
        "from_batches",
        (factory,),
        Some(&options),
    )?;
    Ok(DatasetResult(dataset.unbind()))
}

fn projected_branches(
    available: &BTreeSet<String>,
    particles: bool,
    beam: bool,
    weights: bool,
) -> PyResult<Vec<String>> {
    let mut branches = vec![RUN, EVENT, COUNT];
    if particles {
        branches.extend([PID, PARENT, PARTICLE_P4]);
    }
    if beam {
        branches.push(BEAM_P4);
    }
    if weights {
        branches.push(WEIGHT);
    }
    branches
        .into_iter()
        .map(|name| {
            available
                .contains(name)
                .then(|| name.to_owned())
                .ok_or_else(|| invalid(format!("missing Thrown Tree branch {name}")))
        })
        .collect()
}

#[pyclass]
struct ThrownBatchFactory(Arc<Plan>);

#[pymethods]
impl ThrownBatchFactory {
    #[pyo3(signature = (*, chunk_size, rank, nranks))]
    fn __call__(
        &self,
        py: Python<'_>,
        chunk_size: Option<usize>,
        rank: usize,
        nranks: usize,
    ) -> PyResult<ThrownBatches> {
        if nranks != 1 || rank != 0 {
            return Err(invalid(
                "Thrown Trees currently use laddu's generic partitioning",
            ));
        }
        let root = RootTree::open(py, &self.0.path, Some(&self.0.tree), false)?;
        if root.entries != self.0.entries {
            return Err(self
                .0
                .context(0, "tree changed entry count after opening the dataset"));
        }
        Ok(ThrownBatches {
            plan: Arc::clone(&self.0),
            scan: Some(TreeScan::new(root, self.0.branches.clone())),
            entry: 0,
            chunk_size: chunk_size.unwrap_or(4096).max(1),
        })
    }
}

#[pyclass]
struct ThrownBatches {
    plan: Arc<Plan>,
    scan: Option<TreeScan>,
    entry: u64,
    chunk_size: usize,
}

struct Row {
    run: u32,
    event: u64,
    weight: f64,
    p4s: Vec<[f64; 4]>,
}

fn event_vectors(plan: &Plan, entry: &Entry<'_, '_>) -> PyResult<Vec<[f64; 4]>> {
    let mut selected = vec![None; plan.names.len()];
    let mut particles = None;
    if !plan.groups.is_empty() {
        let count = entry.value(COUNT)?.extract::<usize>()?;
        let pids = entry
            .array(PID, count, "thrown particles")?
            .extract::<Vec<isize>>()?;
        let parents = entry
            .array(PARENT, count, "thrown particles")?
            .extract::<Vec<i32>>()?;
        for (index, &parent) in parents.iter().enumerate() {
            if parent != -1 && usize::try_from(parent).map_or(true, |p| p >= count || p == index) {
                return Err(invalid(format!(
                    "{PARENT}: particle {index} has invalid parent index {parent}"
                )));
            }
        }
        for group in &plan.groups {
            group.assign(plan, &pids, &parents, &mut selected)?;
        }
        particles = Some(entry.array(PARTICLE_P4, count, "thrown particles")?);
    }
    let beam = if plan.has_beam {
        Some(
            lorentz_vector(&entry.value(BEAM_P4)?)
                .map_err(|error| invalid(format!("{BEAM_P4}: {error}")))?,
        )
    } else {
        None
    };
    selected
        .into_iter()
        .enumerate()
        .map(|(slot, index)| {
            let result = match index {
                Some(index) => lorentz_vector(
                    &particles
                        .as_ref()
                        .expect("selected particle array")
                        .get_item(index)?,
                ),
                None => Ok(beam.expect("selected beam")),
            };
            result.map_err(|error| invalid(format!("slot {:?}: {error}", plan.names[slot])))
        })
        .collect()
}

fn read_event(plan: &Plan, entry: &Entry<'_, '_>) -> PyResult<Row> {
    let weight = if plan.has_weight {
        entry.value(WEIGHT)?.extract::<f64>()?
    } else {
        1.0
    };
    if !weight.is_finite() {
        return Err(invalid(format!(
            "{WEIGHT}: expected a finite value, found {weight}"
        )));
    }
    Ok(Row {
        run: entry.value(RUN)?.extract()?,
        event: entry.value(EVENT)?.extract()?,
        weight,
        p4s: event_vectors(plan, entry)?,
    })
}

#[pymethods]
impl ThrownBatches {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(scan) = &mut self.scan else {
            return Ok(None);
        };
        let start = self.entry;
        let stop = start
            .saturating_add(self.chunk_size as u64)
            .min(self.plan.entries);
        let mut rows = Vec::with_capacity((stop - start) as usize);
        for entry in start..stop {
            match scan
                .entry(py, entry)
                .and_then(|value| read_event(&self.plan, &value))
            {
                Ok(row) => rows.push(row),
                Err(error) => {
                    self.scan = None;
                    return Err(self.plan.context(entry, error));
                }
            }
        }
        self.entry = stop;
        if stop == self.plan.entries {
            self.scan = None;
        }
        if rows.is_empty() {
            return Ok(None);
        }
        batch(py, &self.plan, start, &rows).map(Some)
    }
}

fn batch<'py>(
    py: Python<'py>,
    plan: &Plan,
    start: u64,
    rows: &[Row],
) -> PyResult<Bound<'py, PyDict>> {
    let p4s = PyDict::new(py);
    for (slot, name) in plan.names.iter().enumerate() {
        let values = rows.iter().flat_map(|row| row.p4s[slot]).collect();
        let array = Array2::from_shape_vec((rows.len(), 4), values)
            .map_err(|error| invalid(error.to_string()))?;
        p4s.set_item(name, array.into_pyarray(py))?;
    }
    let columns = PyDict::new(py);
    columns.set_item(
        "run_number",
        rows.iter()
            .map(|row| row.run)
            .collect::<Vec<_>>()
            .into_pyarray(py),
    )?;
    columns.set_item(
        "event_number",
        rows.iter()
            .map(|row| row.event)
            .collect::<Vec<_>>()
            .into_pyarray(py),
    )?;
    columns.set_item(
        "source_entry",
        (start..start + rows.len() as u64)
            .collect::<Vec<_>>()
            .into_pyarray(py),
    )?;
    let output = PyDict::new(py);
    output.set_item("p4s", p4s)?;
    output.set_item("scalars", PyDict::new(py))?;
    output.set_item("columns", columns)?;
    if plan.has_weight {
        output.set_item(
            "weights",
            rows.iter()
                .map(|row| row.weight)
                .collect::<Vec<_>>()
                .into_pyarray(py),
        )?;
    }
    Ok(output)
}
