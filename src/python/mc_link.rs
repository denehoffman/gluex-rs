use std::{
    collections::{HashMap, hash_map::Entry as MapEntry},
    path::PathBuf,
};

use pyo3::prelude::*;

use super::{
    analysis_tree::{AnalysisTreeSchema, analysis_tree_dataset},
    io::io::DatasetResult,
    root_tree::{Entry, RootTree, TreeScan, invalid},
    thrown_tree::{COUNT, PARENT, PARTICLE_P4, PID, ThrownTreeSchema, read_thrown_tree},
};

const RUN: &str = "RunNumber";
const EVENT: &str = "EventNumber";
const ABSOLUTE_TOLERANCE: f64 = 1e-5;
const RELATIVE_TOLERANCE: f64 = 1e-6;

type EventId = (u32, u64);

#[derive(Clone, Copy)]
enum MatchMethod {
    EventNumber,
    TruthKinematics,
}

/// How to identify the generated parent of an accepted ROOT event.
#[pyclass(module = "gluex.io", frozen, skip_from_py_object)]
pub(crate) struct MCMatch(MatchMethod);

#[pymethods]
impl MCMatch {
    /// Require a unique `(run_number, event_number)` in each input.
    #[staticmethod]
    fn by_event_number() -> Self {
        Self(MatchMethod::EventNumber)
    }

    /// Compare stored thrown products among candidates with the same run and event numbers.
    #[staticmethod]
    fn by_truth_kinematics() -> Self {
        Self(MatchMethod::TruthKinematics)
    }
}

/// Read an accepted and a thrown dataset with a shared generated source-entry identity.
/// Both matching policies resolve parents against the complete input before
/// applying an exclusive thrown reaction to both datasets.
/// The accepted dataset's `generated_source_entry` refers to `source_entry` in the thrown dataset.
#[pyfunction]
#[pyo3(signature = (*, accepted, thrown, accepted_schema, thrown_schema, match_by = None, accepted_tree = None, thrown_tree = None))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn read_linked_mc(
    py: Python<'_>,
    accepted: PathBuf,
    thrown: PathBuf,
    accepted_schema: &AnalysisTreeSchema,
    thrown_schema: &ThrownTreeSchema,
    match_by: Option<PyRef<'_, MCMatch>>,
    accepted_tree: Option<&str>,
    thrown_tree: Option<&str>,
) -> PyResult<(DatasetResult, DatasetResult)> {
    let method = match_by.map_or(MatchMethod::EventNumber, |policy| policy.0);
    let mut accepted = Input::open(accepted, accepted_tree, method, None)?;
    let mut thrown = Input::open(
        thrown,
        thrown_tree,
        method,
        thrown_schema.exclusive.then_some(thrown_schema),
    )?;
    let links = match method {
        MatchMethod::EventNumber => match_event_numbers(py, &mut accepted, &mut thrown)?,
        MatchMethod::TruthKinematics => match_truth(py, &mut accepted, &mut thrown)?,
    };
    // Never remove candidates from the identity match. In particular, an
    // ambiguous or missing parent is still an error for a rejected decay.
    let links = links
        .into_iter()
        .map(|parent| (thrown.decay.is_none() || thrown.keep[parent as usize]).then_some(parent))
        .collect();
    let accepted_dataset = analysis_tree_dataset(
        py,
        accepted.path,
        accepted_schema,
        Some(&accepted.tree),
        Some(links),
        None,
    )?;
    let thrown_dataset = read_thrown_tree(py, thrown.path, thrown_schema, Some(&thrown.tree))?;
    Ok((accepted_dataset, thrown_dataset))
}

struct Input<'a> {
    decay: Option<&'a ThrownTreeSchema>,
    keep: Vec<bool>,
    path: PathBuf,
    tree: String,
    entries: u64,
    scan: TreeScan,
}

impl<'a> Input<'a> {
    fn open(
        path: PathBuf,
        tree: Option<&str>,
        method: MatchMethod,
        decay: Option<&'a ThrownTreeSchema>,
    ) -> PyResult<Self> {
        let path = std::fs::canonicalize(&path)
            .map_err(|error| invalid(format!("{}: {error}", path.display())))?;
        let root = RootTree::open(&path, tree, false)?;
        let available = root.branches();
        let mut required = vec![RUN, EVENT];
        if matches!(method, MatchMethod::TruthKinematics) {
            required.extend([COUNT, PID, PARTICLE_P4]);
        } else if decay.is_some() {
            required.extend([COUNT, PID]);
        }
        if decay.is_some() {
            required.push(PARENT);
        }
        for branch in &required {
            if !available.contains(*branch) {
                return Err(invalid(format!(
                    "{} ({}): MC linking needs branch {branch}",
                    path.display(),
                    root.name
                )));
            }
        }
        Ok(Self {
            decay,
            keep: Vec::new(),
            path,
            tree: root.name.clone(),
            entries: root.entries,
            scan: TreeScan::new(root, required.into_iter().map(str::to_owned).collect()),
        })
    }

    fn context(&self, entry: u64, error: impl std::fmt::Display) -> PyErr {
        invalid(format!(
            "{} ({}) entry {entry}: {error}",
            self.path.display(),
            self.tree
        ))
    }

    fn read<T>(
        &mut self,
        py: Python<'_>,
        index: u64,
        read: impl FnOnce(&Entry) -> PyResult<T>,
    ) -> PyResult<T> {
        self.scan
            .entry(py, index)
            .and_then(|entry| {
                if let Some(schema) = self.decay {
                    // Both matchers visit generated entries in source order.
                    debug_assert_eq!(index as usize, self.keep.len());
                    self.keep.push(schema.resolve(entry)?.is_some());
                }
                read(entry)
            })
            .map_err(|error| self.context(index, error))
    }
}

fn event_id(entry: &Entry) -> PyResult<EventId> {
    Ok((entry.integer(RUN)?, entry.integer(EVENT)?))
}

fn match_event_numbers(
    py: Python<'_>,
    accepted: &mut Input<'_>,
    thrown: &mut Input<'_>,
) -> PyResult<Vec<u64>> {
    let mut generated = HashMap::new();
    for index in 0..thrown.entries {
        let id = thrown.read(py, index, event_id)?;
        match generated.entry(id) {
            MapEntry::Vacant(slot) => { slot.insert(index); }
            MapEntry::Occupied(slot) => return Err(thrown.context(index, format!(
                "duplicate generated run/event {id:?}, also present at entry {}. Use MCMatch.by_truth_kinematics() for duplicate event numbers",
                slot.get(),
            ))),
        }
    }
    let mut seen = HashMap::new();
    let mut links = Vec::new();
    for index in 0..accepted.entries {
        let id = accepted.read(py, index, event_id)?;
        if let Some(previous) = seen.insert(id, index) {
            return Err(accepted.context(index, format!(
                "duplicate accepted run/event {id:?}, also present at entry {previous}. Use MCMatch.by_truth_kinematics() for duplicate event numbers"
            )));
        }
        let parent = generated.get(&id).ok_or_else(|| {
            accepted.context(index, format!("no generated parent for run/event {id:?}"))
        })?;
        links.push(*parent);
    }
    Ok(links)
}

struct Product {
    pid: i32,
    p4: [f64; 4],
}

fn truth_event(entry: &Entry) -> PyResult<(EventId, Vec<Product>)> {
    let id = event_id(entry)?;
    let count = entry.integer::<usize>(COUNT)?;
    if count == 0 {
        return Err(invalid("no thrown products for kinematic matching"));
    }
    let pids = entry
        .array(PID, count, "thrown particles")?
        .integers::<i32>()?;
    let p4s = entry.array(PARTICLE_P4, count, "thrown particles")?;
    let mut products = Vec::with_capacity(count);
    for (index, pid) in pids.into_iter().enumerate() {
        let p4 = p4s.vector(index)?;
        if !p4.iter().all(|component| component.is_finite()) {
            return Err(invalid(format!(
                "{PARTICLE_P4}: product {index} has a nonfinite component"
            )));
        }
        products.push(Product { pid, p4 });
    }
    products.sort_unstable_by_key(|product| product.pid);
    Ok((id, products))
}

fn match_truth(
    py: Python<'_>,
    accepted: &mut Input<'_>,
    thrown: &mut Input<'_>,
) -> PyResult<Vec<u64>> {
    let mut generated: HashMap<EventId, Vec<(u64, Vec<Product>)>> = HashMap::new();
    for index in 0..thrown.entries {
        let (id, products) = thrown.read(py, index, truth_event)?;
        generated.entry(id).or_default().push((index, products));
    }
    let mut claimed = HashMap::new();
    let mut links = Vec::new();
    for index in 0..accepted.entries {
        let (id, products) = accepted.read(py, index, truth_event)?;
        let candidates = generated.get(&id).map_or(&[][..], Vec::as_slice);
        let mut matches = candidates
            .iter()
            .filter(|(_, candidate)| same_products(&products, candidate));
        let parent = matches.next().ok_or_else(|| accepted.context(index, format!(
            "no generated parent matches the truth kinematics for run/event {id:?} ({} candidates)", candidates.len()
        )))?.0;
        if let Some((second, _)) = matches.next() {
            return Err(accepted.context(index, format!(
                "ambiguous truth match for run/event {id:?}: generated entries {parent} and {second} both match"
            )));
        }
        if let Some(previous) = claimed.insert(parent, index) {
            return Err(accepted.context(index, format!(
                "generated parent entry {parent} was already matched to accepted entry {previous}"
            )));
        }
        links.push(parent);
    }
    Ok(links)
}

fn same_products(accepted: &[Product], thrown: &[Product]) -> bool {
    if accepted.len() != thrown.len() || !accepted.iter().zip(thrown).all(|(a, b)| a.pid == b.pid) {
        return false;
    }
    let by_pid = |a: &Product, b: &Product| a.pid == b.pid;
    accepted
        .chunk_by(by_pid)
        .zip(thrown.chunk_by(by_pid))
        .all(|(left, right)| match_species(left, right))
}

fn match_species(accepted: &[Product], thrown: &[Product]) -> bool {
    if accepted.len() == 1 {
        return same_vector(&accepted[0], &thrown[0]);
    }
    let mut matched = vec![None; thrown.len()];
    let mut visited = vec![false; thrown.len()];
    for index in 0..accepted.len() {
        visited.fill(false);
        if !assign_product(index, accepted, thrown, &mut matched, &mut visited) {
            return false;
        }
    }
    true
}

// Reassign a previous match when that frees a compatible product for this particle.
fn assign_product(
    index: usize,
    accepted: &[Product],
    thrown: &[Product],
    matched: &mut [Option<usize>],
    visited: &mut [bool],
) -> bool {
    for (candidate, product) in thrown.iter().enumerate() {
        if visited[candidate] || !same_vector(&accepted[index], product) {
            continue;
        }
        visited[candidate] = true;
        if matched[candidate]
            .is_none_or(|previous| assign_product(previous, accepted, thrown, matched, visited))
        {
            matched[candidate] = Some(index);
            return true;
        }
    }
    false
}

fn same_vector(accepted: &Product, thrown: &Product) -> bool {
    accepted.p4.iter().zip(thrown.p4).all(|(&left, right)| {
        (left - right).abs() <= ABSOLUTE_TOLERANCE + RELATIVE_TOLERANCE * right.abs()
    })
}
