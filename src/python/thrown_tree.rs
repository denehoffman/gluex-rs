use std::{collections::BTreeSet, path::PathBuf, sync::Arc};

use numpy::{IntoPyArray, ndarray::Array2};
use pyo3::{exceptions::PyTypeError, prelude::*, types::PyDict};

use super::{
    channels::channels::PyReaction,
    core::PyParticle,
    io::io::DatasetResult,
    root_tree::{Entry, RootTree, TreeScan, invalid},
};

const RUN: &str = "RunNumber";
const EVENT: &str = "EventNumber";
pub(super) const COUNT: &str = "NumThrown";
pub(super) const PID: &str = "Thrown__PID";
pub(super) const PARENT: &str = "Thrown__ParentIndex";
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
#[derive(Clone)]
pub(crate) struct ThrownTreeSchema {
    slots: Vec<(String, ThrownTreeP4)>,
    groups: Vec<Group>,
    output: Vec<usize>,
    #[pyo3(get)]
    pub(super) exclusive: bool,
}

#[pymethods]
impl ThrownTreeSchema {
    /// Supply explicit selectors or a ReactionFilter reaction.
    /// With a reaction, the tree must store the declared parents and children.
    /// Set exclusive=True to keep only complete matches of the reaction's
    /// primary particles and decays. Extra particles also exclude the event.
    /// Linked simulation excludes all combinations of every rejected parent.
    /// Use project to return a subset of four-vectors in the requested order.
    /// All reaction slots still participate in matching, even for project=[].
    #[new]
    #[pyo3(signature = (p4s: "dict[str, ThrownTreeP4] | None" = None, *, reaction=None, exclusive=false, project=None))]
    fn new(
        p4s: Option<&Bound<'_, PyDict>>,
        reaction: Option<&PyReaction>,
        exclusive: bool,
        project: Option<Vec<String>>,
    ) -> PyResult<Self> {
        if exclusive {
            let reaction = reaction.ok_or_else(|| invalid("exclusive=True requires a reaction"))?;
            if reaction.0.slots().iter().any(|s| s.particle().is_none()) {
                return Err(invalid(
                    "an exclusive reaction cannot contain an inclusive m0 slot",
                ));
            }
        }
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
        let output = if let Some(names) = project {
            let mut output = Vec::with_capacity(names.len());
            for name in names {
                let index = slots
                    .iter()
                    .position(|(slot, _)| *slot == name)
                    .ok_or_else(|| invalid(format!("unknown Thrown Tree output slot {name:?}")))?;
                if output.contains(&index) {
                    return Err(invalid(format!(
                        "duplicate Thrown Tree output slot {name:?}"
                    )));
                }
                output.push(index);
            }
            output
        } else {
            (0..slots.len()).collect()
        };
        Ok(Self {
            output,
            slots,
            groups,
            exclusive,
        })
    }

    #[getter]
    fn p4s<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let p4s = PyDict::new(py);
        for &i in &self.output {
            let (name, selector) = &self.slots[i];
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
        schema: &ThrownTreeSchema,
        pids: &[isize],
        parents: &[i32],
        selected: &mut [Option<usize>],
    ) -> PyResult<bool> {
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
            if schema.exclusive {
                return Ok(false);
            }
            let names = self
                .slots
                .iter()
                .map(|&slot| schema.slots[slot].0.as_str())
                .collect::<Vec<_>>();
            let parent_description = match self.parent {
                Parent::Any => String::new(),
                Parent::Primary => " with no stored parent".to_owned(),
                Parent::Slot(slot) => format!(" with parent slot {:?}", schema.slots[slot].0),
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
                    schema.slots[slot].0
                )));
            }
            selected[slot] = Some(index);
        }
        Ok(true)
    }
}

impl ThrownTreeSchema {
    // Resolve parent groups before daughters even when the daughters occur
    // first in the tree. A topology mismatch is distinct from corrupt input.
    pub(super) fn resolve(&self, entry: &Entry) -> PyResult<Option<Vec<Option<usize>>>> {
        let mut selected = vec![None; self.slots.len()];
        if !self.groups.is_empty() {
            let count = entry.integer::<usize>(COUNT)?;
            let pids = entry
                .array(PID, count, "thrown particles")?
                .integers::<isize>()?;
            let parents = entry
                .array(PARENT, count, "thrown particles")?
                .integers::<i32>()?;
            for (index, &parent) in parents.iter().enumerate() {
                if parent != -1
                    && usize::try_from(parent).map_or(true, |p| p >= count || p == index)
                {
                    return Err(invalid(format!(
                        "{PARENT}: particle {index} has invalid parent index {parent}"
                    )));
                }
            }
            // A reaction projects the beam and every stored final/decaying particle.
            if self.exclusive && count + 1 != self.slots.len() {
                return Ok(None);
            }
            for group in &self.groups {
                if !group.assign(self, &pids, &parents, &mut selected)? {
                    return Ok(None);
                }
            }
        }
        Ok(Some(selected))
    }
}

struct Plan {
    path: PathBuf,
    tree: String,
    entries: u64,
    names: Vec<String>,
    schema: ThrownTreeSchema,
    has_beam: bool,
    has_particles: bool,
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

/// Project a native GlueX Thrown Tree into a lazy laddu Dataset, one row per selected event.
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
    let root = RootTree::open(&path, tree, false)?;
    let available = root.branches();
    let has_beam = schema
        .output
        .iter()
        .any(|&i| matches!(schema.slots[i].1.0, Selection::Beam));
    let has_particles = schema
        .output
        .iter()
        .any(|&i| matches!(schema.slots[i].1.0, Selection::Particle { .. }));
    let has_weight = available.contains(WEIGHT);
    let branches = projected_branches(
        &available,
        !schema.groups.is_empty(),
        has_particles,
        has_beam,
        has_weight,
    )
    .map_err(|error| invalid(format!("{} ({}): {error}", path.display(), root.name)))?;
    let plan = Arc::new(Plan {
        path,
        tree: root.name.clone(),
        entries: root.entries,
        names: schema
            .output
            .iter()
            .map(|&i| schema.slots[i].0.clone())
            .collect(),
        has_particles,
        schema: schema.clone(),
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
    topology: bool,
    particles: bool,
    beam: bool,
    weights: bool,
) -> PyResult<Vec<String>> {
    let mut branches = vec![RUN, EVENT, COUNT];
    if topology {
        branches.extend([PID, PARENT]);
    }
    if particles {
        branches.push(PARTICLE_P4);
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
        chunk_size: Option<usize>,
        rank: usize,
        nranks: usize,
    ) -> PyResult<ThrownBatches> {
        if nranks != 1 || rank != 0 {
            return Err(invalid(
                "Thrown Trees currently use laddu's generic partitioning",
            ));
        }
        let root = RootTree::open(&self.0.path, Some(&self.0.tree), false)?;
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
    source_entry: u64,
    run: u32,
    event: u64,
    weight: f64,
    p4s: Vec<[f64; 4]>,
}

fn event_vectors(
    plan: &Plan,
    entry: &Entry,
    selected: &[Option<usize>],
) -> PyResult<Vec<[f64; 4]>> {
    let particles = if !plan.has_particles {
        None
    } else {
        Some(entry.array(PARTICLE_P4, entry.integer(COUNT)?, "thrown particles")?)
    };
    let beam = if plan.has_beam {
        Some(
            entry
                .vector(BEAM_P4)
                .map_err(|error| invalid(format!("{BEAM_P4}: {error}")))?,
        )
    } else {
        None
    };
    plan.schema
        .output
        .iter()
        .map(|&i| selected[i])
        .enumerate()
        .map(|(slot, index)| {
            let result = match index {
                Some(index) => particles
                    .as_ref()
                    .expect("selected particle array")
                    .vector(index),
                None => Ok(beam.expect("selected beam")),
            };
            result.map_err(|error| invalid(format!("slot {:?}: {error}", plan.names[slot])))
        })
        .collect()
}

fn read_event(plan: &Plan, entry: &Entry, source_entry: u64) -> PyResult<Option<Row>> {
    let Some(selected) = plan.schema.resolve(entry)? else {
        return Ok(None);
    };
    let weight = if plan.has_weight {
        entry.number(WEIGHT)?
    } else {
        1.0
    };
    if !weight.is_finite() {
        return Err(invalid(format!(
            "{WEIGHT}: expected a finite value, found {weight}"
        )));
    }
    Ok(Some(Row {
        source_entry,
        run: entry.integer(RUN)?,
        event: entry.integer(EVENT)?,
        weight,
        p4s: event_vectors(plan, entry, &selected)?,
    }))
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
        let mut rows = Vec::new();
        // An entire input chunk can fail the decay selection. Only EOF ends a stream.
        while self.entry < self.plan.entries && rows.len() < self.chunk_size {
            let entry = self.entry;
            self.entry += 1;
            match scan
                .entry(py, entry)
                .and_then(|value| read_event(&self.plan, &value, entry))
            {
                Ok(Some(row)) => rows.push(row),
                Ok(None) => (),
                Err(error) => {
                    self.scan = None;
                    return Err(self.plan.context(entry, error));
                }
            }
        }
        if self.entry == self.plan.entries {
            self.scan = None;
        }
        if rows.is_empty() {
            return Ok(None);
        }
        batch(py, &self.plan, &rows).map(Some)
    }
}

fn batch<'py>(py: Python<'py>, plan: &Plan, rows: &[Row]) -> PyResult<Bound<'py, PyDict>> {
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
        rows.iter()
            .map(|row| row.source_entry)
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
