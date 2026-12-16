//! AmpTools, FSRoot, and Pawian event interchange for laddu datasets.
//!
//! All four-vectors use `(E, px, py, pz)` internally. Pawian beam inference
//! assumes a stationary proton and a massless photon travelling along +z.
//! AmpTools and FSRoot ROOT readers, the Pawian text reader, and the
//! FSRoot writer stream event batches.

use std::{
    cell::RefCell,
    collections::{BTreeSet, HashSet},
    fs::File,
    io::{BufRead, BufReader, BufWriter, Write},
    panic::{AssertUnwindSafe, catch_unwind},
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Arc,
        mpsc::{self, Receiver, SyncSender},
    },
    thread::{self, JoinHandle},
};

use laddu::{
    LadduDataError,
    data::{
        RealVec4,
        data::{EventBatch, EventBatchBuilder, OwnedEvent},
        io::{EventBatchIter, EventSink, EventSource, ReadPlan, SourceCapabilities, WritePlan},
        schema::Schema,
    },
    prelude::LadduDataResult,
};
use oxyroot::{Branch, ReaderTree, RootFile, StateCallBack, UnmarshalerInto, WriterTree};
use tempfile::{NamedTempFile, TempPath};

pub(crate) fn proton_mass() -> f64 {
    laddu::physics::quantum::builtin::baryons::PROTON
        .mass()
        .expect("laddu's built-in proton has a mass")
}
const KINEMATIC_TOLERANCE: f64 = 1.0e-3;

/// Ordered final-state columns, specified by count or explicit names.
#[derive(Clone)]
pub enum FinalStateSpec {
    /// Generate `final_1`, `final_2`, and so on.
    Count(usize),
    /// Use these names in order.
    Names(Vec<String>),
}

impl From<usize> for FinalStateSpec {
    fn from(value: usize) -> Self {
        Self::Count(value)
    }
}

impl From<Vec<String>> for FinalStateSpec {
    fn from(value: Vec<String>) -> Self {
        Self::Names(value)
    }
}

impl FinalStateSpec {
    fn names(self) -> Vec<String> {
        match self {
            Self::Count(count) => (1..=count).map(|i| format!("final_{i}")).collect(),
            Self::Names(names) => names,
        }
    }
}

fn source_error(message: impl std::fmt::Display) -> LadduDataError {
    LadduDataError::Source(message.to_string())
}
pub(crate) fn sink_error(message: impl std::fmt::Display) -> LadduDataError {
    LadduDataError::Sink(message.to_string())
}

pub(crate) fn stage_output(path: &Path, prefix: &str) -> std::io::Result<NamedTempFile> {
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut staging = tempfile::Builder::new();
    staging.prefix(prefix);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        // Match File::create, subject to umask.
        staging.permissions(std::fs::Permissions::from_mode(0o666));
    }
    staging.tempfile_in(parent)
}

fn root_error(path: &Path, tree: &str, message: impl std::fmt::Display) -> LadduDataError {
    source_error(format!("{}: tree {tree:?}: {message}", path.display()))
}

fn open_tree(path: &Path, name: &str) -> LadduDataResult<ReaderTree> {
    catch_unwind(|| RootFile::open(path)?.get_tree(name))
        .map_err(|_| root_error(path, name, "ROOT layout unsupported by oxyroot"))?
        .map_err(|error| root_error(path, name, error))
}

fn root_entry_count(path: &Path, name: &str, tree: &ReaderTree) -> LadduDataResult<usize> {
    usize::try_from(tree.entries()).map_err(|_| {
        root_error(
            path,
            name,
            format!("invalid entry count {}", tree.entries()),
        )
    })
}

#[derive(Clone, Copy)]
struct RootRead<'a> {
    path: &'a Path,
    tree_name: &'a str,
    tree: &'a ReaderTree,
    entries: usize,
}

impl<'a> RootRead<'a> {
    fn branch_error(self, name: &str, message: impl std::fmt::Display) -> LadduDataError {
        root_error(
            self.path,
            self.tree_name,
            format_args!("branch {name:?}: {message}"),
        )
    }

    fn branch(self, name: &str) -> LadduDataResult<&'a Branch> {
        let branch = self
            .tree
            .branch(name)
            .ok_or_else(|| self.branch_error(name, "missing branch"))?;
        let entries = branch.entries();
        if usize::try_from(entries).ok() != Some(self.entries) {
            let first = usize::try_from(entries).unwrap_or(0).min(self.entries);
            return Err(self.branch_error(
                name,
                format_args!(
                    "expected {} entries, found {entries} (first affected entry {first})",
                    self.entries
                ),
            ));
        }
        Ok(branch)
    }

    fn column<T>(
        self,
        name: &str,
        values: impl Iterator<Item = Result<T, String>> + 'a,
    ) -> LadduDataResult<RootColumn<'a, T>> {
        let mut column = RootColumn {
            input: self,
            name: name.to_owned(),
            values: Box::new(values),
        };
        if self.entries == 0 {
            column.check_end()?;
        }
        Ok(column)
    }

    fn scalar<T: UnmarshalerInto<Item = T> + 'a>(
        self,
        name: &str,
        expected: &str,
        accepted: &[&str],
    ) -> LadduDataResult<RootColumn<'a, T>> {
        let branch = self.branch(name)?;
        let actual = branch.item_type_name();
        if !accepted.contains(&actual.as_str()) {
            return Err(
                self.branch_error(name, format_args!("expected {expected}, found {actual}"))
            );
        }
        self.column(name, decode_branch::<T>(branch))
    }

    fn fsroot_scalar(self, name: &str) -> LadduDataResult<RootColumn<'a, f64>> {
        let branch = self.branch(name)?;
        match branch.item_type_name().as_str() {
            "float" | "Float_t" | "f32" => {
                self.column(name, decode_branch::<f32>(branch).map(|v| v.map(f64::from)))
            }
            "double" | "Double_t" | "f64" => self.column(name, decode_branch::<f64>(branch)),
            actual => Err(self.branch_error(
                name,
                format_args!("expected Float_t or Double_t, found {actual}"),
            )),
        }
    }

    fn particle_count(self) -> LadduDataResult<RootColumn<'a, i32>> {
        self.scalar("NumFinalState", "Int_t", &["int32_t", "Int_t", "i32"])
    }

    fn float_array(
        self,
        name: &str,
        particles: usize,
    ) -> LadduDataResult<RootColumn<'a, Vec<f32>>> {
        let branch = self.branch(name)?;
        match branch.item_type_name().as_str() {
            "float[]" => self.column(name, decode_counted_floats(branch, particles)),
            "vector<float>" => self.column(name, decode_branch::<Vec<f32>>(branch)),
            actual => Err(self.branch_error(
                name,
                format_args!("expected a Float_t array, found {actual}"),
            )),
        }
    }
}

// oxyroot 0.1.25 sometimes presents a counted basket as one shared buffer
// with a callback per float. Only the offset-based buffers delimit a row.
fn decode_counted_floats(
    branch: &Branch,
    particles: usize,
) -> impl Iterator<Item = Result<Vec<f32>, String>> + '_ {
    std::iter::once_with(move || {
        branch.get_basket(move |buffer| {
            if buffer.skip_header().is_some() || particles == 0 {
                return Some(
                    buffer
                        .read_object_into::<oxyroot::Slice<f32>>()
                        .map(oxyroot::Slice::into_vec)
                        .map_err(|error| error.to_string()),
                );
            }
            if buffer.is_empty() {
                return None;
            }
            let mut row = Vec::new();
            while row.len() < particles && !buffer.is_empty() {
                match buffer.read_f32() {
                    Ok(value) => row.push(value),
                    Err(error) => return Some(Err(error.to_string())),
                }
            }
            Some(Ok(row))
        })
    })
    .flatten()
    .flatten()
}

fn decode_branch<'a, T: UnmarshalerInto<Item = T> + 'a>(
    branch: &'a Branch,
) -> impl Iterator<Item = Result<T, String>> + 'a {
    std::iter::once_with(move || {
        branch.get_basket(|buffer| {
            buffer
                .read_object_into::<T>()
                .map_err(|error| error.to_string())
        })
    })
    .flatten()
}

struct RootColumn<'a, T> {
    input: RootRead<'a>,
    name: String,
    values: Box<dyn Iterator<Item = Result<T, String>> + 'a>,
}

impl<T> RootColumn<'_, T> {
    fn next_value(&mut self, row: usize) -> LadduDataResult<Option<T>> {
        let decode_error = |error: &str| {
            self.input
                .branch_error(&self.name, format_args!("entry {row}: {error}"))
        };
        catch_unwind(AssertUnwindSafe(|| self.values.next()))
            .map_err(|_| decode_error("oxyroot could not decode the basket"))?
            .transpose()
            .map_err(|error| decode_error(&error))
    }

    fn check_end(&mut self) -> LadduDataResult<()> {
        let expected = self.input.entries;
        if self.next_value(expected)?.is_some() {
            return Err(self.input.branch_error(
                &self.name,
                format_args!(
                    "expected {expected} entries, found at least {} (first affected entry {expected})",
                    expected + 1
                ),
            ));
        }
        Ok(())
    }

    fn read(&mut self, row: usize) -> LadduDataResult<T> {
        let value = self.next_value(row)?.ok_or_else(|| {
            self.input.branch_error(
                &self.name,
                format_args!(
                    "expected {} entries, decoded {row} (first affected entry {row})",
                    self.input.entries,
                ),
            )
        })?;
        if row + 1 == self.input.entries {
            self.check_end()?;
        }
        Ok(value)
    }
}

fn p4_components<T>([e, px, py, pz]: [LadduDataResult<T>; 4]) -> LadduDataResult<[T; 4]> {
    Ok([e?, px?, py?, pz?])
}

fn root_p4<T: Into<f64>>(
    columns: &mut [RootColumn<'_, T>; 4],
    row: usize,
) -> LadduDataResult<RealVec4> {
    let [e, px, py, pz] = p4_components(columns.each_mut().map(|column| column.read(row)))?;
    Ok(RealVec4::new(e.into(), px.into(), py.into(), pz.into()))
}

pub(crate) const ROOT_BATCH_ROWS: usize = 4096;

fn send_root_batches(
    schema: &Arc<Schema>,
    entries: usize,
    chunk_size: Option<usize>,
    output: &SyncSender<EventBatch>,
    mut event: impl FnMut(usize) -> LadduDataResult<OwnedEvent>,
) -> LadduDataResult<()> {
    let size = chunk_size
        .unwrap_or(ROOT_BATCH_ROWS)
        .clamp(1, ROOT_BATCH_ROWS);
    for start in (0..entries).step_by(size) {
        let mut batch = EventBatchBuilder::new(Arc::clone(schema));
        for row in start..entries.min(start + size) {
            batch.push_event(event(row)?)?;
        }
        if output.send(batch.finish()?).is_err() {
            break;
        }
    }
    Ok(())
}

struct RootBatches {
    incoming: Option<Receiver<EventBatch>>,
    worker: Option<JoinHandle<LadduDataResult<()>>>,
    path: PathBuf,
    tree_name: String,
}

impl Iterator for RootBatches {
    type Item = LadduDataResult<EventBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Ok(batch) = self.incoming.as_ref()?.recv() {
            return Some(Ok(batch));
        }
        self.incoming.take();
        match self.worker.take()?.join() {
            Ok(result) => result.err().map(Err),
            Err(_) => Some(Err(root_error(
                &self.path,
                &self.tree_name,
                "ROOT reader thread panicked",
            ))),
        }
    }
}

impl Drop for RootBatches {
    fn drop(&mut self) {
        // Release a worker waiting to hand off its next batch before joining it.
        self.incoming.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn root_batches(
    path: &Path,
    tree_name: &str,
    read: impl FnOnce(&SyncSender<EventBatch>) -> LadduDataResult<()> + Send + 'static,
) -> LadduDataResult<EventBatchIter> {
    // The oxyroot tree and its borrowing iterators stay on the reader thread.
    let (output, incoming) = mpsc::sync_channel(0);
    let worker = thread::Builder::new()
        .name("gluex-root-reader".into())
        .spawn(move || read(&output))
        .map_err(|error| root_error(path, tree_name, error))?;
    Ok(Box::new(RootBatches {
        incoming: Some(incoming),
        worker: Some(worker),
        path: path.to_path_buf(),
        tree_name: tree_name.to_owned(),
    }))
}

const AMP_BEAM: [&str; 4] = ["E_Beam", "Px_Beam", "Py_Beam", "Pz_Beam"];
const AMP_FINAL_STATE: [&str; 4] = [
    "E_FinalState",
    "Px_FinalState",
    "Py_FinalState",
    "Pz_FinalState",
];

/// ROOT source for AmpTools `kin` trees.
#[derive(Clone, Debug)]
pub struct AmpToolsSource {
    path: PathBuf,
    tree: String,
    final_state_names: Option<Vec<String>>,
    weight_branch: Option<String>,
    pol_in_beam: bool,
}

impl AmpToolsSource {
    /// Infer final-state slots from the first entry's `NumFinalState`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            tree: "kin".into(),
            final_state_names: None,
            weight_branch: None,
            pol_in_beam: false,
        }
    }

    /// Set the ordered names for an empty sample or require that count on each entry.
    pub fn with_final_state_names(mut self, names: Vec<String>) -> Self {
        self.final_state_names = Some(names);
        self
    }

    /// Require a specific `Float_t` input weight branch. Without this setting,
    /// an absent `Weight` branch gives every event unit weight.
    pub fn with_weight_branch(mut self, name: impl Into<String>) -> Self {
        self.weight_branch = Some(name.into());
        self
    }

    /// Select a ROOT tree.
    pub fn with_tree(mut self, tree: impl Into<String>) -> Self {
        self.tree = tree.into();
        self
    }

    /// Decode Zlm's polarization-vector convention in beam `px` and `py`.
    pub fn with_pol_in_beam(mut self, enabled: bool) -> Self {
        self.pol_in_beam = enabled;
        self
    }

    fn input<'a>(&'a self, tree: &'a ReaderTree) -> LadduDataResult<RootRead<'a>> {
        Ok(RootRead {
            path: &self.path,
            tree_name: &self.tree,
            tree,
            entries: root_entry_count(&self.path, &self.tree, tree)?,
        })
    }

    fn weight_column<'a>(
        &self,
        input: RootRead<'a>,
    ) -> LadduDataResult<Option<RootColumn<'a, f32>>> {
        let name = self.weight_branch.as_deref().unwrap_or("Weight");
        if self.weight_branch.is_none() && input.tree.branch(name).is_none() {
            return Ok(None);
        }
        if name.trim().is_empty()
            || name == "NumFinalState"
            || AMP_BEAM.contains(&name)
            || AMP_FINAL_STATE.contains(&name)
        {
            return Err(input.branch_error(name, "expected a separate weight branch"));
        }
        input
            .scalar(name, "Float_t", &["float", "Float_t", "f32"])
            .map(Some)
    }

    fn schema_for_tree(
        &self,
        input: RootRead<'_>,
        has_weight: bool,
    ) -> LadduDataResult<Arc<Schema>> {
        let names = if let Some(names) = &self.final_state_names {
            names_for(names)
        } else {
            if input.entries == 0 {
                return Err(input.branch_error(
                    "NumFinalState",
                    "cannot infer particles from an empty tree. Supply final_state_names or a reaction format",
                ));
            }
            let declared = input.particle_count()?.read(0)?;
            if declared <= 0 {
                return Err(input.branch_error(
                    "NumFinalState",
                    format_args!("entry 0: expected a positive count, found {declared}"),
                ));
            }
            let count = usize::try_from(declared).map_err(source_error)?;
            // Check the first array before allocating labels from an untrusted count.
            let values = input.float_array("E_FinalState", count)?.read(0)?;
            if values.len() != count {
                return Err(input.branch_error(
                    "E_FinalState",
                    format_args!(
                        "entry 0: expected {declared} values from NumFinalState, found {}",
                        values.len()
                    ),
                ));
            }
            names_for(&FinalStateSpec::Count(count).names())
        };
        Ok(Arc::new(Schema::new(
            names,
            if self.pol_in_beam {
                vec!["polarization_fraction", "polarization_angle"]
            } else {
                vec![]
            },
            has_weight,
        )?))
    }

    fn read_batches(
        &self,
        chunk_size: Option<usize>,
        output: &SyncSender<EventBatch>,
    ) -> LadduDataResult<()> {
        let tree = open_tree(&self.path, &self.tree)?;
        let input = self.input(&tree)?;
        let mut weights = self.weight_column(input)?;
        let schema = self.schema_for_tree(input, weights.is_some())?;
        let particles = schema.n_p4s() - 2;
        let mut count = input.particle_count()?;
        let f32_types = ["float", "Float_t", "f32"];
        let mut beam =
            p4_components(AMP_BEAM.map(|name| input.scalar::<f32>(name, "Float_t", &f32_types)))?;
        let mut final_state =
            p4_components(AMP_FINAL_STATE.map(|name| input.float_array(name, particles)))?;
        let target = RealVec4::new(proton_mass(), 0.0, 0.0, 0.0);
        send_root_batches(&schema, input.entries, chunk_size, output, |row| {
            let declared = count.read(row)?;
            if usize::try_from(declared).ok() != Some(particles) {
                return Err(input.branch_error(
                    &count.name,
                    format_args!(
                        "entry {row}: expected {} configured final-state particles, found {declared}",
                        particles,
                    ),
                ));
            }
            let beam_value = root_p4(&mut beam, row)?;
            let (beam_value, scalars) = if self.pol_in_beam {
                let fraction = beam_value.px().hypot(beam_value.py());
                if !fraction.is_finite() || fraction > 1.0 {
                    return Err(root_error(
                        &self.path,
                        &self.tree,
                        format_args!("entry {row}: invalid Zlm polarization fraction"),
                    ));
                }
                (
                    RealVec4::new(beam_value.e(), 0.0, 0.0, beam_value.e()),
                    vec![fraction, beam_value.py().atan2(beam_value.px())],
                )
            } else {
                (beam_value, vec![])
            };
            let [e, px, py, pz] = p4_components(final_state.each_mut().map(|column| {
                let values = column.read(row)?;
                if values.len() != particles {
                    return Err(input.branch_error(
                        &column.name,
                        format_args!(
                            "entry {row}: expected {declared} values from NumFinalState, found {}",
                            values.len(),
                        ),
                    ));
                }
                Ok(values)
            }))?;
            let mut p4s = Vec::with_capacity(particles + 2);
            p4s.extend([beam_value, target]);
            p4s.extend(e.into_iter().zip(px).zip(py.into_iter().zip(pz)).map(
                |((e, px), (py, pz))| RealVec4::new(e.into(), px.into(), py.into(), pz.into()),
            ));
            Ok(match &mut weights {
                Some(weights) => OwnedEvent::weighted(p4s, scalars, weights.read(row)?.into()),
                None => OwnedEvent::new(p4s, scalars),
            })
        })
    }
}

impl EventSource for AmpToolsSource {
    fn schema(&self) -> LadduDataResult<Arc<Schema>> {
        let tree = open_tree(&self.path, &self.tree)?;
        let input = self.input(&tree)?;
        self.schema_for_tree(input, self.weight_column(input)?.is_some())
    }
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            exact_len: true,
            streaming: true,
            ..Default::default()
        }
    }
    fn num_events(&self) -> LadduDataResult<Option<u64>> {
        let tree = open_tree(&self.path, &self.tree)?;
        Ok(Some(root_entry_count(&self.path, &self.tree, &tree)? as u64))
    }
    fn batches(&self, plan: ReadPlan) -> LadduDataResult<EventBatchIter> {
        let source = self.clone();
        root_batches(&self.path, &self.tree, move |output| {
            source.read_batches(plan.chunk_size, output)
        })
    }
}

fn names_for(final_names: &[String]) -> Vec<String> {
    let mut result = vec!["beam".to_owned(), "target".to_owned()];
    result.extend_from_slice(final_names);
    result
}

const FSROOT_COMPONENTS: [&str; 4] = ["EnP", "PxP", "PyP", "PzP"];

fn fsroot_slot<'a>(name: &'a str, prefix: &str) -> Option<&'a str> {
    let field = name.strip_prefix(prefix)?;
    let slot = FSROOT_COMPONENTS
        .iter()
        .find_map(|key| field.strip_prefix(key))?;
    // FSRoot also labels daughters (e.g. P3a) and other derived four-vectors.
    (slot == "B" || (!slot.is_empty() && slot.bytes().all(|b| b.is_ascii_digit()))).then_some(slot)
}

#[derive(Clone, Debug)]
pub(crate) struct FsRootLayout {
    pub(crate) tree: String,
    pub(crate) prefix: String,
    pub(crate) final_state_names: Option<Vec<String>>,
    pub(crate) weight_branch: Option<String>,
}

impl Default for FsRootLayout {
    fn default() -> Self {
        Self {
            tree: "nt".into(),
            prefix: String::new(),
            final_state_names: None,
            weight_branch: None,
        }
    }
}

impl FsRootLayout {
    pub(crate) fn source(self, path: PathBuf) -> FsRootSource {
        FsRootSource { path, layout: self }
    }

    pub(crate) fn sink(self, path: PathBuf) -> FsRootSink {
        FsRootSink {
            path,
            layout: self,
            writing: None,
        }
    }

    pub(crate) fn weight_name(&self) -> Result<&str, String> {
        let name = self.weight_branch.as_deref().unwrap_or("weight");
        if name.trim().is_empty() || fsroot_slot(name, &self.prefix).is_some() {
            return Err(format!(
                "expected a separate nonempty FSRoot weight branch, got {name:?}"
            ));
        }
        Ok(name)
    }

    // Both ROOT readers must interpret numbered slots, prefixes and duplicates identically.
    pub(crate) fn input_names<'a>(
        &self,
        branches: impl Iterator<Item = &'a str>,
    ) -> Result<Vec<String>, String> {
        let weight = self.weight_name()?;
        let mut used = HashSet::new();
        let mut slots = BTreeSet::new();
        for name in branches {
            let slot = fsroot_slot(name, &self.prefix);
            if (slot.is_some() || name == weight) && !used.insert(name) {
                return Err(format!("branch {name:?}: duplicate branch name"));
            }
            let Some(slot) = slot else { continue };
            if slot == "B" {
                continue;
            }
            let index = slot
                .parse::<usize>()
                .ok()
                .filter(|_| !slot.starts_with('0'))
                .ok_or_else(|| {
                    format!("branch {name:?}: expected a final-state index starting at 1")
                })?;
            slots.insert(index);
        }
        if slots.is_empty() {
            return Err(format!(
                "no numbered FSRoot final-state branches with prefix {:?}",
                self.prefix
            ));
        }
        for (expected, &found) in (1..).zip(&slots) {
            if found != expected {
                return Err(format!(
                    "missing FSRoot particle P{expected} before P{found}"
                ));
            }
        }
        if let Some(names) = &self.final_state_names
            && names.len() != slots.len()
        {
            return Err(format!(
                "final_state_names has {} names, found {} FSRoot particles",
                names.len(),
                slots.len()
            ));
        }
        Ok(self
            .final_state_names
            .clone()
            .unwrap_or_else(|| FinalStateSpec::Count(slots.len()).names()))
    }
}

// Both text and scalar-tree output need an unambiguous ordering of final-state columns.
fn output_indices(
    schema: &Schema,
    names: Option<&[String]>,
    format: &str,
) -> LadduDataResult<Vec<usize>> {
    if let Some(names) = names {
        if names.is_empty() {
            return Err(sink_error(format!(
                "{format} requires at least one final-state vector"
            )));
        }
        return names
            .iter()
            .map(|name| {
                schema
                    .p4_index(name)
                    .ok_or_else(|| sink_error(format!("missing four-vector {name}")))
            })
            .collect();
    }
    let candidates = schema
        .p4s()
        .iter()
        .enumerate()
        .filter(|(_, name)| !matches!(name.as_ref(), "beam" | "target"))
        .collect::<Vec<_>>();
    if let [(index, name)] = candidates.as_slice()
        && !name
            .strip_prefix("final_")
            .is_some_and(|suffix| !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()))
    {
        return Ok(vec![*index]);
    }
    if !candidates.is_empty()
        && let Some(indices) = (1..=candidates.len())
            .map(|slot| schema.p4_index(&format!("final_{slot}")))
            .collect::<Option<Vec<_>>>()
    {
        return Ok(indices);
    }
    Err(sink_error(format!(
        "cannot infer the ordered {format} final state. Supply final_state_names"
    )))
}

struct FsRootColumns<'a> {
    schema: Arc<Schema>,
    entries: usize,
    beam: [RootColumn<'a, f64>; 4],
    momenta: Vec<[RootColumn<'a, f64>; 4]>,
    weights: Option<RootColumn<'a, f64>>,
}

/// ROOT source for FSRoot scalar-branch trees.
#[derive(Clone, Debug)]
pub struct FsRootSource {
    path: PathBuf,
    layout: FsRootLayout,
}

impl FsRootSource {
    /// Infer consecutive final-state slots from the tree's branch names.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        FsRootLayout::default().source(path.into())
    }
    /// Name each numbered particle in order, starting at P1.
    pub fn with_final_state_names(mut self, names: Vec<String>) -> Self {
        self.layout.final_state_names = Some(names);
        self
    }
    /// Select a ROOT tree.
    pub fn with_tree(mut self, tree: impl Into<String>) -> Self {
        self.layout.tree = tree.into();
        self
    }
    /// Prefix all four-momentum branch names.
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.layout.prefix = prefix.into();
        self
    }
    /// Require the named weight branch. By default, use `weight` when present.
    pub fn with_weight_branch(mut self, branch: impl Into<String>) -> Self {
        self.layout.weight_branch = Some(branch.into());
        self
    }

    fn columns<'a>(&'a self, tree: &'a ReaderTree) -> LadduDataResult<FsRootColumns<'a>> {
        let input = RootRead {
            path: &self.path,
            tree_name: &self.layout.tree,
            tree,
            entries: root_entry_count(&self.path, &self.layout.tree, tree)?,
        };
        let weight = self.layout.weight_name().map_err(source_error)?;
        let names = self
            .layout
            .input_names(tree.branches().map(Branch::name))
            .map_err(|message| root_error(&self.path, &self.layout.tree, message))?;
        let weights = (self.layout.weight_branch.is_some() || tree.branch(weight).is_some())
            .then(|| input.fsroot_scalar(weight))
            .transpose()?;
        let components = |suffix: &str| {
            p4_components(FSROOT_COMPONENTS.map(|component| {
                input.fsroot_scalar(&format!("{}{component}{suffix}", self.layout.prefix))
            }))
        };
        let beam = components("B")?;
        let momenta = (1..=names.len())
            .map(|index| components(&index.to_string()))
            .collect::<LadduDataResult<Vec<_>>>()?;
        let schema = Arc::new(Schema::new(
            names_for(&names),
            Vec::<String>::new(),
            weights.is_some(),
        )?);
        Ok(FsRootColumns {
            schema,
            entries: input.entries,
            beam,
            momenta,
            weights,
        })
    }

    fn read_batches(
        &self,
        chunk_size: Option<usize>,
        output: &SyncSender<EventBatch>,
    ) -> LadduDataResult<()> {
        let tree = open_tree(&self.path, &self.layout.tree)?;
        let FsRootColumns {
            schema,
            entries,
            mut beam,
            mut momenta,
            mut weights,
        } = self.columns(&tree)?;
        let target = RealVec4::new(proton_mass(), 0.0, 0.0, 0.0);
        send_root_batches(&schema, entries, chunk_size, output, |row| {
            let mut p4s = Vec::with_capacity(momenta.len() + 2);
            p4s.push(root_p4(&mut beam, row)?);
            p4s.push(target);
            for column in &mut momenta {
                p4s.push(root_p4(column, row)?);
            }
            Ok(match &mut weights {
                Some(weights) => OwnedEvent::weighted(p4s, vec![], weights.read(row)?),
                None => OwnedEvent::new(p4s, vec![]),
            })
        })
    }
}

impl EventSource for FsRootSource {
    fn schema(&self) -> LadduDataResult<Arc<Schema>> {
        let tree = open_tree(&self.path, &self.layout.tree)?;
        Ok(self.columns(&tree)?.schema)
    }
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            exact_len: true,
            streaming: true,
            ..Default::default()
        }
    }
    fn num_events(&self) -> LadduDataResult<Option<u64>> {
        let tree = open_tree(&self.path, &self.layout.tree)?;
        Ok(Some(
            root_entry_count(&self.path, &self.layout.tree, &tree)? as u64,
        ))
    }
    fn batches(&self, plan: ReadPlan) -> LadduDataResult<EventBatchIter> {
        let source = self.clone();
        root_batches(&self.path, &self.layout.tree, move |output| {
            source.read_batches(plan.chunk_size, output)
        })
    }
}

/// Pawian four-momentum field order.
#[derive(Clone, Copy, Debug, Default)]
pub enum PawianOrder {
    /// Momentum components before energy.
    #[default]
    PxPyPzE,
    /// Energy before momentum components.
    EPxPyPz,
}
/// Pawian energy unit.
#[derive(Clone, Copy, Debug, Default)]
pub enum PawianUnit {
    /// Gigaelectronvolts.
    #[default]
    GeV,
    /// Megaelectronvolts.
    MeV,
}
/// Text source for Pawian's default event reader format.
#[derive(Clone, Debug)]
pub struct PawianSource {
    path: PathBuf,
    final_state_names: Vec<String>,
    weights: bool,
    polarization: bool,
    order: PawianOrder,
    unit: PawianUnit,
}

impl PawianSource {
    /// Construct a source with a particle count or ordered final-state names.
    pub fn new(path: impl Into<PathBuf>, final_state: impl Into<FinalStateSpec>) -> Self {
        let final_state_names = final_state.into().names();
        Self {
            path: path.into(),
            final_state_names,
            weights: false,
            polarization: false,
            order: PawianOrder::default(),
            unit: PawianUnit::default(),
        }
    }
    /// Expect one leading weight per event.
    pub fn with_weights(mut self, enabled: bool) -> Self {
        self.weights = enabled;
        self
    }
    /// Expect polarization fraction and angle per event.
    pub fn with_polarization(mut self, enabled: bool) -> Self {
        self.polarization = enabled;
        self
    }
    /// Set four-momentum field order.
    pub fn with_order(mut self, order: PawianOrder) -> Self {
        self.order = order;
        self
    }
    /// Set momentum unit.
    pub fn with_unit(mut self, unit: PawianUnit) -> Self {
        self.unit = unit;
        self
    }

    fn require_finite(
        &self,
        row: usize,
        field: impl std::fmt::Display,
        value: f64,
    ) -> LadduDataResult<()> {
        if !value.is_finite() {
            return Err(source_error(format!(
                "{}: event {row}: nonfinite {field}: {value}",
                self.path.display()
            )));
        }
        Ok(())
    }

    fn decode_record(&self, row: usize, record: &[f64]) -> LadduDataResult<OwnedEvent> {
        let mut offset = 0;
        let weight = if self.weights {
            self.require_finite(row, "weight", record[0])?;
            offset += 1;
            Some(record[0])
        } else {
            None
        };
        let scalars = if self.polarization {
            let fraction = record[offset];
            let angle = record[offset + 1];
            offset += 2;
            if !fraction.is_finite() || !(0.0..=1.0).contains(&fraction) || !angle.is_finite() {
                return Err(source_error(format!("event {row}: invalid polarization")));
            }
            vec![fraction, angle]
        } else {
            vec![]
        };
        let scale = match self.unit {
            PawianUnit::GeV => 1.0,
            PawianUnit::MeV => 0.001,
        };
        let mut finals = Vec::new();
        for (part, particle) in self.final_state_names.iter().enumerate() {
            let q = &record[offset + part * 4..offset + part * 4 + 4];
            let (e, px, py, pz) = match self.order {
                PawianOrder::PxPyPzE => (q[3], q[0], q[1], q[2]),
                PawianOrder::EPxPyPz => (q[0], q[1], q[2], q[3]),
            };
            for (component, value) in [("E", e), ("Px", px), ("Py", py), ("Pz", pz)] {
                self.require_finite(
                    row,
                    format_args!("particle {particle:?} component {component}"),
                    value,
                )?;
            }
            finals.push(RealVec4::new(e * scale, px * scale, py * scale, pz * scale));
        }
        let energy: f64 = finals.iter().map(|v| v.e()).sum::<f64>() - proton_mass();
        let px: f64 = finals.iter().map(|v| v.px()).sum();
        let py: f64 = finals.iter().map(|v| v.py()).sum();
        let pz: f64 = finals.iter().map(|v| v.pz()).sum();
        if !energy.is_finite()
            || energy <= 0.0
            || px.abs() > KINEMATIC_TOLERANCE
            || py.abs() > KINEMATIC_TOLERANCE
            || (energy - pz).abs() > KINEMATIC_TOLERANCE
        {
            return Err(source_error(format!(
                "event {row}: final state is inconsistent with a z-axis photon and stationary proton (tolerance {KINEMATIC_TOLERANCE} GeV)"
            )));
        }
        let mut p4s = vec![
            RealVec4::new(energy, 0.0, 0.0, energy),
            RealVec4::new(proton_mass(), 0.0, 0.0, 0.0),
        ];
        p4s.extend(finals);
        Ok(match weight {
            Some(weight) => OwnedEvent::weighted(p4s, scalars, weight),
            None => OwnedEvent::new(p4s, scalars),
        })
    }
}

impl EventSource for PawianSource {
    fn schema(&self) -> LadduDataResult<Arc<Schema>> {
        Ok(Arc::new(Schema::new(
            names_for(&self.final_state_names),
            if self.polarization {
                vec!["polarization_fraction", "polarization_angle"]
            } else {
                vec![]
            },
            self.weights,
        )?))
    }
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            streaming: true,
            ..SourceCapabilities::default()
        }
    }

    fn batches(&self, plan: ReadPlan) -> LadduDataResult<EventBatchIter> {
        let file = File::open(&self.path)
            .map_err(|error| source_error(format!("{}: {error}", self.path.display())))?;
        Ok(Box::new(PawianBatches::new(
            self,
            BufReader::new(file),
            plan.chunk_size,
        )?))
    }
}

const PAWIAN_BATCH_ROWS: usize = 4096;

struct PawianBatches<R> {
    source: PawianSource,
    tokens: PawianTokens<R>,
    schema: Arc<Schema>,
    record: Vec<f64>,
    width: usize,
    row: usize,
    batch_size: usize,
    finished: bool,
}

impl<R: BufRead> PawianBatches<R> {
    fn new(source: &PawianSource, reader: R, chunk_size: Option<usize>) -> LadduDataResult<Self> {
        let width = usize::from(source.weights)
            + if source.polarization { 2 } else { 0 }
            + 4 * source.final_state_names.len();
        if width == 0 {
            return Err(source_error(format!(
                "{}: Pawian file has an incomplete event",
                source.path.display()
            )));
        }
        Ok(Self {
            source: source.clone(),
            tokens: PawianTokens::new(reader),
            schema: source.schema()?,
            record: Vec::with_capacity(width),
            width,
            row: 0,
            batch_size: chunk_size
                .unwrap_or(PAWIAN_BATCH_ROWS)
                .clamp(1, PAWIAN_BATCH_ROWS),
            finished: false,
        })
    }

    fn read_event(&mut self) -> LadduDataResult<Option<OwnedEvent>> {
        self.record.clear();
        for _ in 0..self.width {
            let Some((line, token)) = self.tokens.next_token().map_err(|error| {
                source_error(format!(
                    "{}: event {}: {error}",
                    self.source.path.display(),
                    self.row,
                ))
            })?
            else {
                if self.record.is_empty() {
                    return Ok(None);
                }
                return Err(source_error(format!(
                    "{}: event {}: Pawian file has an incomplete event, expected {} fields, found {}",
                    self.source.path.display(),
                    self.row,
                    self.width,
                    self.record.len(),
                )));
            };
            self.record.push(token.parse().map_err(|_| {
                source_error(format!(
                    "{}: event {}, line {line}: invalid Pawian number {token}",
                    self.source.path.display(),
                    self.row,
                ))
            })?);
        }
        self.source.decode_record(self.row, &self.record).map(Some)
    }

    fn read_batch(&mut self) -> LadduDataResult<Option<EventBatch>> {
        let mut batch = EventBatchBuilder::new(Arc::clone(&self.schema));
        let first_row = self.row;
        for _ in 0..self.batch_size {
            let Some(event) = self.read_event()? else {
                self.finished = true;
                break;
            };
            batch.push_event(event)?;
            self.row += 1;
        }
        if self.row == first_row {
            return Ok(None);
        }
        batch.finish().map(Some)
    }
}

impl<R: BufRead> Iterator for PawianBatches<R> {
    type Item = LadduDataResult<EventBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        let next = self.read_batch();
        self.finished |= next.is_err();
        next.transpose()
    }
}

// A line may hold any number of events. Decode UTF-8 incrementally so we can
// preserve Unicode whitespace without buffering the rest of the current line.
struct PawianTokens<R> {
    bytes: std::io::Bytes<R>,
    token: String,
    line: usize,
}

impl<R: BufRead> PawianTokens<R> {
    fn new(reader: R) -> Self {
        Self {
            bytes: reader.bytes(),
            token: String::new(),
            line: 1,
        }
    }

    fn next_token(&mut self) -> std::io::Result<Option<(usize, &str)>> {
        self.token.clear();
        let line = loop {
            let Some(character) = self.read_char()? else {
                return Ok(None);
            };
            if !character.is_whitespace() {
                self.token.push(character);
                break self.line;
            }
        };
        while let Some(character) = self.read_char()? {
            if character.is_whitespace() {
                break;
            }
            self.token.push(character);
        }
        Ok(Some((line, &self.token)))
    }

    fn read_char(&mut self) -> std::io::Result<Option<char>> {
        let Some(first) = self.bytes.next().transpose()? else {
            return Ok(None);
        };
        if first.is_ascii() {
            self.line += usize::from(first == b'\n');
            return Ok(Some(char::from(first)));
        }
        let invalid_utf8 = || {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("line {}: invalid UTF-8 in Pawian input", self.line),
            )
        };
        let width = match first {
            0xc2..=0xdf => 2,
            0xe0..=0xef => 3,
            0xf0..=0xf4 => 4,
            _ => return Err(invalid_utf8()),
        };
        let mut bytes = [first, 0, 0, 0];
        for byte in &mut bytes[1..width] {
            *byte = self.bytes.next().transpose()?.ok_or_else(invalid_utf8)?;
        }
        let text = std::str::from_utf8(&bytes[..width]).map_err(|_| invalid_utf8())?;
        Ok(text.chars().next())
    }
}

/// PAWIAN text sink. By default only unit weights may be omitted.
pub struct PawianSink {
    path: PathBuf,
    final_state: Option<FinalStateSpec>,
    weights: Option<bool>,
    polarization: bool,
    order: PawianOrder,
    unit: PawianUnit,
    writing: Option<PawianWrite>,
}

struct PawianWrite {
    writer: BufWriter<File>,
    temporary: TempPath,
    schema: Arc<Schema>,
    indices: Vec<usize>,
    polarization_indices: Option<[usize; 2]>,
    row: usize,
}

impl PawianSink {
    /// Infer consecutive numbered final-state columns or a single named particle.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            final_state: None,
            weights: None,
            polarization: false,
            order: PawianOrder::default(),
            unit: PawianUnit::default(),
            writing: None,
        }
    }
    /// Select ordered columns by name, or check the inferred count for a fixed layout.
    pub fn with_final_state(mut self, final_state: impl Into<FinalStateSpec>) -> Self {
        self.final_state = Some(final_state.into());
        self
    }
    /// Write one leading weight per event, or explicitly discard finite weights.
    pub fn with_weights(mut self, enabled: bool) -> Self {
        self.weights = Some(enabled);
        self
    }
    /// Write fraction and angle per event.
    pub fn with_polarization(mut self, enabled: bool) -> Self {
        self.polarization = enabled;
        self
    }
    /// Set four-momentum field order.
    pub fn with_order(mut self, order: PawianOrder) -> Self {
        self.order = order;
        self
    }
    /// Set momentum unit.
    pub fn with_unit(mut self, unit: PawianUnit) -> Self {
        self.unit = unit;
        self
    }

    fn write_events(&mut self, batch: &EventBatch) -> LadduDataResult<()> {
        let writing = self
            .writing
            .as_mut()
            .ok_or_else(|| sink_error("Pawian sink has not begun"))?;
        if writing.schema.as_ref() != batch.schema().as_ref() {
            return Err(sink_error(
                "Pawian batch schema differs from the sink schema",
            ));
        }
        let writer = &mut writing.writer;
        let scale = match self.unit {
            PawianUnit::GeV => 1.0,
            PawianUnit::MeV => 1000.0,
        };
        for event in batch.iter() {
            let error = |message: std::fmt::Arguments<'_>| {
                sink_error(format_args!(
                    "{}: event {}: {message}",
                    self.path.display(),
                    writing.row
                ))
            };
            let weight = event.weight();
            if !weight.is_finite() {
                return Err(error(format_args!("nonfinite weight: {weight}")));
            }
            match self.weights {
                Some(true) => writeln!(writer, "{weight}").map_err(sink_error)?,
                None if weight != 1.0 => {
                    return Err(error(format_args!(
                        "non-unit weight {weight} would be lost. Set weights=True to write weights or weights=False to discard them"
                    )));
                }
                _ => {}
            }
            if let Some([fraction_index, angle_index]) = writing.polarization_indices {
                let fraction = event.scalar(fraction_index);
                let angle = event.scalar(angle_index);
                if !fraction.is_finite() || !(0.0..=1.0).contains(&fraction) || !angle.is_finite() {
                    return Err(error(format_args!("invalid polarization value")));
                }
                writeln!(writer, "{fraction} {angle}").map_err(sink_error)?;
            }
            for &index in &writing.indices {
                let components = event.p4(index).components().map(|value| value * scale);
                for (component, value) in ["E", "Px", "Py", "Pz"].into_iter().zip(components) {
                    if !value.is_finite() {
                        let particle = &writing.schema.p4s()[index];
                        return Err(error(format_args!(
                            "nonfinite particle {particle:?} component {component}: {value}"
                        )));
                    }
                }
                let [e, px, py, pz] = components;
                match self.order {
                    PawianOrder::PxPyPzE => writeln!(writer, "{px} {py} {pz} {e}"),
                    PawianOrder::EPxPyPz => writeln!(writer, "{e} {px} {py} {pz}"),
                }
                .map_err(sink_error)?;
            }
            writing.row += 1;
        }
        Ok(())
    }
}

impl EventSink for PawianSink {
    fn begin(&mut self, schema: Arc<Schema>, _plan: WritePlan) -> LadduDataResult<()> {
        if self.writing.is_some() {
            return Err(sink_error("Pawian sink has already begun"));
        }
        let names = match &self.final_state {
            Some(FinalStateSpec::Names(names)) => Some(names.as_slice()),
            _ => None,
        };
        let indices = output_indices(&schema, names, "PAWIAN")?;
        if let Some(FinalStateSpec::Count(expected)) = self.final_state
            && indices.len() != expected
        {
            return Err(sink_error(format!(
                "PAWIAN final-state count mismatch: expected {expected}, found {}",
                indices.len()
            )));
        }
        let polarization_indices = if self.polarization {
            let scalar = |name: &str| {
                schema
                    .scalar_index(name)
                    .ok_or_else(|| sink_error(format!("missing scalar {name}")))
            };
            Some([
                scalar("polarization_fraction")?,
                scalar("polarization_angle")?,
            ])
        } else {
            None
        };
        let (file, temporary) = stage_output(&self.path, ".gluex-pawian-")
            .map_err(sink_error)?
            .into_parts();
        self.writing = Some(PawianWrite {
            writer: BufWriter::new(file),
            temporary,
            schema,
            indices,
            polarization_indices,
            row: 0,
        });
        Ok(())
    }
    fn write_batch(&mut self, batch: &EventBatch) -> LadduDataResult<()> {
        let result = self.write_events(batch);
        if result.is_err() {
            self.writing.take();
        }
        result
    }
    fn finish(&mut self) -> LadduDataResult<()> {
        let PawianWrite {
            mut writer,
            temporary,
            ..
        } = self
            .writing
            .take()
            .ok_or_else(|| sink_error("Pawian sink has not begun"))?;
        let flushed = writer.flush();
        drop(writer);
        flushed.map_err(sink_error)?;
        temporary
            .persist(&self.path)
            .map_err(|error| sink_error(error.error))
    }
    fn abort(&mut self) -> LadduDataResult<()> {
        self.writing.take();
        Ok(())
    }
}

/// FSRoot scalar-branch ROOT sink.
pub struct FsRootSink {
    path: PathBuf,
    layout: FsRootLayout,
    writing: Option<FsRootWrite>,
}

struct FsRootWrite {
    schema: Arc<Schema>,
    batches: SyncSender<EventBatch>,
    worker: JoinHandle<LadduDataResult<TempPath>>,
}

impl FsRootWrite {
    fn join(self) -> LadduDataResult<TempPath> {
        // Disconnect before joining so the worker can reach end of input.
        drop(self.batches);
        self.worker
            .join()
            .map_err(|_| sink_error("FSRoot writer thread panicked"))?
    }
}

impl FsRootSink {
    /// Infer the final state from numbered columns or a single named particle.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        FsRootLayout::default().sink(path.into())
    }
    /// Choose and order the four-vectors to write as P1, P2, and so on.
    pub fn with_final_state_names(mut self, names: Vec<String>) -> Self {
        self.layout.final_state_names = Some(names);
        self
    }
    /// Select the output tree name.
    pub fn with_tree(mut self, tree: impl Into<String>) -> Self {
        self.layout.tree = tree.into();
        self
    }
    /// Prefix momentum branch names.
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.layout.prefix = prefix.into();
        self
    }
    /// Select the weight branch name.
    pub fn with_weight_branch(mut self, name: impl Into<String>) -> Self {
        self.layout.weight_branch = Some(name.into());
        self
    }
}

impl EventSink for FsRootSink {
    fn begin(&mut self, schema: Arc<Schema>, _plan: WritePlan) -> LadduDataResult<()> {
        if self.writing.is_some() {
            return Err(sink_error("FSRoot sink has already begun"));
        }
        let weight_branch = self.layout.weight_name().map_err(sink_error)?.to_owned();
        let beam = schema
            .p4_index("beam")
            .ok_or_else(|| sink_error("missing four-vector beam"))?;
        let mut indices =
            output_indices(&schema, self.layout.final_state_names.as_deref(), "FSRoot")?;
        indices.insert(0, beam);
        let temporary = stage_output(&self.path, ".gluex-fsroot-")
            .map_err(sink_error)?
            .into_temp_path();
        let (batches, incoming) = mpsc::sync_channel(0);
        let tree = self.layout.tree.clone();
        let prefix = self.layout.prefix.clone();
        let worker = thread::Builder::new()
            .name("gluex-fsroot-writer".into())
            .spawn(move || {
                write_fsroot_tree(
                    &temporary,
                    &tree,
                    &prefix,
                    &weight_branch,
                    &indices,
                    incoming,
                )?;
                Ok(temporary)
            })
            .map_err(sink_error)?;
        self.writing = Some(FsRootWrite {
            schema,
            batches,
            worker,
        });
        Ok(())
    }
    fn write_batch(&mut self, batch: &EventBatch) -> LadduDataResult<()> {
        let writing = self
            .writing
            .as_ref()
            .ok_or_else(|| sink_error("FSRoot sink has not begun"))?;
        if writing.schema.as_ref() != batch.schema().as_ref() {
            let _ = self.abort();
            return Err(sink_error(
                "FSRoot batch schema differs from the sink schema",
            ));
        }
        if !batch.is_empty() && writing.batches.send(batch.clone()).is_err() {
            self.writing.take().unwrap().join()?;
            return Err(sink_error("FSRoot writer stopped accepting batches"));
        }
        Ok(())
    }
    fn finish(&mut self) -> LadduDataResult<()> {
        let writing = self
            .writing
            .take()
            .ok_or_else(|| sink_error("FSRoot sink has not begun"))?;
        writing
            .join()?
            .persist(&self.path)
            .map_err(|error| sink_error(error.error))
    }
    fn abort(&mut self) -> LadduDataResult<()> {
        if let Some(writing) = self.writing.take() {
            writing.join()?.close().map_err(sink_error)?;
        }
        Ok(())
    }
}

impl Drop for FsRootSink {
    fn drop(&mut self) {
        let _ = self.abort();
    }
}

fn write_fsroot_tree(
    path: &Path,
    tree_name: &str,
    prefix: &str,
    weight_branch: &str,
    indices: &[usize],
    batches: Receiver<EventBatch>,
) -> LadduDataResult<()> {
    let mut file = RootFile::create(path).map_err(sink_error)?;
    let mut tree = WriterTree::new(tree_name);
    let current_row = Rc::new(RefCell::new(None::<(EventBatch, usize)>));
    let row = Rc::clone(&current_row);
    // oxyroot calls Before once per entry, then advances each branch iterator.
    tree.add_callback(Box::new(move |phase| {
        if let StateCallBack::Before = phase {
            let mut row = row.borrow_mut();
            if let Some((batch, index)) = row.as_mut()
                && *index + 1 < batch.len()
            {
                *index += 1;
                return;
            }
            row.take();
            *row = batches.recv().ok().map(|batch| (batch, 0));
        }
    }));
    for (part, &index) in indices.iter().enumerate() {
        let suffix = if part == 0 {
            "B".to_owned()
        } else {
            part.to_string()
        };
        for (component, field) in FSROOT_COMPONENTS.into_iter().enumerate() {
            let row = Rc::clone(&current_row);
            let values = std::iter::from_fn(move || {
                row.borrow()
                    .as_ref()
                    .map(|(batch, entry)| batch.event(*entry).p4(index).components()[component])
            });
            tree.new_branch(format!("{prefix}{field}{suffix}"), values);
        }
    }
    tree.new_branch(
        weight_branch,
        std::iter::from_fn(move || {
            current_row
                .borrow()
                .as_ref()
                .map(|(batch, entry)| batch.event(*entry).weight())
        }),
    );
    tree.write(&mut file).map_err(sink_error)?;
    file.close().map_err(sink_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use laddu::prelude::Dataset;

    fn example() -> LadduDataResult<Dataset> {
        let schema = Arc::new(Schema::new(
            ["beam", "target", "final_1", "final_2"],
            ["polarization_fraction", "polarization_angle"],
            true,
        )?);
        let event = OwnedEvent::weighted(
            vec![
                RealVec4::new(5.0, 0.0, 0.0, 5.0),
                RealVec4::new(proton_mass(), 0.0, 0.0, 0.0),
                RealVec4::new(2.5, 0.0, 0.0, 2.0),
                RealVec4::new(3.438_272_088_16, 0.0, 0.0, 3.0),
            ],
            vec![0.4, 0.25],
            1.5,
        );
        Ok(Dataset::from_batch(EventBatch::from_events(
            schema,
            [event],
        )?))
    }

    #[test]
    fn pawian_round_trip_infers_beam_and_preserves_radian_angles() -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(sink_error)?;
        let path = dir.path().join("events.dat");
        example()?.write_to(
            &mut PawianSink::new(&path)
                .with_weights(true)
                .with_polarization(true)
                .with_order(PawianOrder::EPxPyPz)
                .with_unit(PawianUnit::MeV),
        )?;
        let source = PawianSource::new(&path, vec!["final_1".into(), "final_2".into()])
            .with_weights(true)
            .with_polarization(true)
            .with_order(PawianOrder::EPxPyPz)
            .with_unit(PawianUnit::MeV);
        let batch = source.batches(ReadPlan::default())?.next().unwrap()?;
        let event = batch.iter().next().unwrap();
        assert!((event.p4(0).e() - 5.0).abs() < 1e-10);
        assert!((event.scalar(1) - 0.25).abs() < 1e-10);
        assert!((event.weight() - 1.5).abs() < 1e-10);
        Ok(())
    }

    #[test]
    fn pawian_writer_requires_a_weight_choice_before_replacing_a_file() -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(sink_error)?;
        let path = dir.path().join("events.dat");
        std::fs::write(&path, "previous").map_err(sink_error)?;
        let data = example()?;
        let error = data
            .write_to(&mut PawianSink::new(&path))
            .unwrap_err()
            .to_string();
        assert!(error.contains("event 0: non-unit weight 1.5"), "{error}");
        assert_eq!(
            std::fs::read_to_string(&path).map_err(sink_error)?,
            "previous"
        );

        data.write_to(&mut PawianSink::new(&path).with_weights(false))?;
        let source = PawianSource::new(&path, 2);
        let batch = source.batches(ReadPlan::default())?.next().unwrap()?;
        assert_eq!(batch.event(0).weight(), 1.0);
        Ok(())
    }

    #[test]
    fn pawian_writer_reports_late_invalid_fields_and_can_restart() -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(sink_error)?;
        let path = dir.path().join("events.dat");
        let schema = Arc::new(Schema::new(["recoil"], Vec::<String>::new(), true)?);
        let batch = |weight, px| {
            let recoil = RealVec4::new(proton_mass() + 1.0, px, 0.0, 1.0);
            EventBatch::from_events(
                Arc::clone(&schema),
                [OwnedEvent::weighted(vec![recoil], vec![], weight)],
            )
        };
        let valid = batch(-0.5, 0.0)?;
        let mut sink = PawianSink::new(&path)
            .with_weights(true)
            .with_unit(PawianUnit::MeV);
        for (weight, px, field) in [
            (f64::NEG_INFINITY, 0.0, "weight"),
            (1.0, f64::NAN, "particle \"recoil\" component Px"),
            (1.0, f64::MAX, "particle \"recoil\" component Px"),
        ] {
            sink.begin(Arc::clone(&schema), WritePlan::default())?;
            sink.write_batch(&valid)?;
            let error = sink
                .write_batch(&batch(weight, px)?)
                .unwrap_err()
                .to_string();
            assert!(
                error.contains(&format!("events.dat: event 1: nonfinite {field}")),
                "{error}"
            );
            assert_eq!(
                std::fs::read_dir(dir.path()).map_err(sink_error)?.count(),
                0
            );
        }
        sink.begin(Arc::clone(&schema), WritePlan::default())?;
        sink.write_batch(&valid)?;
        sink.finish()?;
        assert!(
            std::fs::read_to_string(&path)
                .map_err(sink_error)?
                .starts_with("-0.5\n")
        );
        Ok(())
    }

    #[test]
    fn pawian_rejects_nonfinite_weights_and_momenta_by_field() -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(source_error)?;
        let path = dir.path().join("events.dat");
        let energy = proton_mass() + 1.0;
        let serialize = |values: &[f64]| {
            values
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        };
        for (order, valid, fields) in [
            (
                PawianOrder::PxPyPzE,
                [-1.5, 0.0, 0.0, 1.0, energy],
                ["weight", "Px", "Py", "Pz", "E"],
            ),
            (
                PawianOrder::EPxPyPz,
                [-1.5, energy, 0.0, 0.0, 1.0],
                ["weight", "E", "Px", "Py", "Pz"],
            ),
        ] {
            let source = PawianSource::new(&path, vec!["recoil".into()])
                .with_weights(true)
                .with_order(order);
            let valid_record = serialize(&valid);
            std::fs::write(&path, format!("{valid_record}\n")).map_err(source_error)?;
            let batch = source.batches(ReadPlan::default())?.next().unwrap()?;
            assert!((batch.iter().next().unwrap().weight() + 1.5).abs() < f64::EPSILON);

            for (column, field) in fields.into_iter().enumerate() {
                for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
                    let mut invalid = valid;
                    invalid[column] = value;
                    std::fs::write(&path, format!("{valid_record}\n{}\n", serialize(&invalid)))
                        .map_err(source_error)?;
                    let error = source
                        .batches(ReadPlan {
                            chunk_size: Some(1),
                            ..ReadPlan::default()
                        })?
                        .nth(1)
                        .expect("second Pawian event should produce a result")
                        .err()
                        .expect("nonfinite Pawian value should be rejected")
                        .to_string();
                    let expected = if column == 0 {
                        "nonfinite weight".to_owned()
                    } else {
                        format!("nonfinite particle \"recoil\" component {field}")
                    };
                    assert!(error.contains(path.to_str().unwrap()), "{error}");
                    assert!(error.contains("event 1"), "{error}");
                    assert!(error.contains(&expected), "{error}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn pawian_reads_only_a_buffer_ahead_of_the_requested_batch() -> LadduDataResult<()> {
        use std::{cell::Cell, io::Read};

        struct MeasuredRead<'a> {
            remaining: &'a [u8],
            bytes_read: &'a Cell<usize>,
        }

        impl Read for MeasuredRead<'_> {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                let read = self.remaining.read(buffer)?;
                self.bytes_read.set(self.bytes_read.get() + read);
                Ok(read)
            }
        }

        let energy = proton_mass() + 1.0;
        let first = format!("0 0\n1 {energy}");
        let separator = '\u{2003}';
        let mut input = first.clone();
        input.push_str(&format!("{separator}0 0 1 {energy}").repeat(10_000));
        let bytes_read = Cell::new(0);
        let capacity = 7;
        let reader = BufReader::with_capacity(
            capacity,
            MeasuredRead {
                remaining: input.as_bytes(),
                bytes_read: &bytes_read,
            },
        );
        let source = PawianSource::new("events.dat", 1);
        let mut batches = PawianBatches::new(&source, reader, Some(1))?;
        assert_eq!(bytes_read.get(), 0);
        assert_eq!(batches.next().unwrap()?.len(), 1);
        assert!(bytes_read.get() <= first.len() + separator.len_utf8() + capacity);
        assert_eq!(batches.next().unwrap()?.len(), 1);
        Ok(())
    }

    #[test]
    fn fsroot_round_trip_uses_double_scalar_branches() -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(sink_error)?;
        let path = dir.path().join("events.root");
        example()?.write_to(&mut FsRootSink::new(&path))?;
        let tree = open_tree(&path, "nt")?;
        assert!(
            tree.branches()
                .all(|branch| branch.item_type_name() == "double")
        );
        let source = FsRootSource::new(&path);
        let batch = source.batches(ReadPlan::default())?.next().unwrap()?;
        let event = batch.iter().next().unwrap();
        assert!((event.p4(0).e() - 5.0).abs() < 1e-10);
        assert!((event.weight() - 1.5).abs() < 1e-10);
        Ok(())
    }

    #[test]
    fn fsroot_rejects_duplicate_branches_and_weight_collisions() -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(sink_error)?;
        let path = dir.path().join("duplicate.root");
        for duplicate in ["weight", "EnP1"] {
            let mut file = RootFile::create(&path).map_err(sink_error)?;
            let mut tree = WriterTree::new("nt");
            for suffix in ["B", "1"] {
                for component in FSROOT_COMPONENTS {
                    tree.new_branch(format!("{component}{suffix}"), [1.0_f32].into_iter());
                }
            }
            tree.new_branch("weight", [-0.5_f64].into_iter());
            tree.new_branch(duplicate, [2.5_f64].into_iter());
            tree.write(&mut file).map_err(sink_error)?;
            file.close().map_err(sink_error)?;
            drop(file);
            let error = FsRootSource::new(&path).schema().unwrap_err().to_string();
            assert!(
                error.contains(duplicate) && error.contains("duplicate branch name"),
                "{error}"
            );
        }

        let before = std::fs::read(&path).map_err(sink_error)?;
        let mut sink = FsRootSink::new(&path)
            .with_prefix("K")
            .with_weight_branch("KEnP1");
        let error = example()?.write_to(&mut sink).unwrap_err();
        assert!(error.to_string().contains("KEnP1"));
        assert_eq!(std::fs::read(&path).map_err(sink_error)?, before);
        Ok(())
    }

    #[test]
    fn fsroot_streams_batches_before_publication() -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(sink_error)?;
        let path = dir.path().join("events.root");
        std::fs::write(&path, b"previous output").map_err(sink_error)?;
        let schema = Arc::new(Schema::new(
            ["beam", "final_1"],
            std::iter::empty::<&str>(),
            true,
        )?);
        let make_batch = |rows: std::ops::Range<i32>| {
            EventBatch::from_events(
                Arc::clone(&schema),
                rows.map(|row| {
                    let value = f64::from(row);
                    OwnedEvent::weighted(
                        vec![
                            RealVec4::new(5.0, 0.0, 0.0, 5.0),
                            RealVec4::new(6.0, value, -value, 3.0),
                        ],
                        vec![],
                        -value,
                    )
                }),
            )
        };
        let first = make_batch(1..8193)?;
        let second = make_batch(8193..8197)?;
        let mut sink = FsRootSink::new(&path);
        sink.begin(Arc::clone(&schema), WritePlan::default())?;
        sink.write_batch(&first)?;
        // The second handoff waits until the writer has consumed the first batch.
        sink.write_batch(&second)?;
        let files = std::fs::read_dir(dir.path()).map_err(sink_error)?;
        assert!(files.filter_map(Result::ok).any(|entry| {
            entry.path() != path && entry.metadata().is_ok_and(|meta| meta.len() > 64 * 1024)
        }));
        assert_eq!(
            std::fs::read(&path).map_err(sink_error)?,
            b"previous output"
        );
        sink.abort()?;
        assert_eq!(
            std::fs::read(&path).map_err(sink_error)?,
            b"previous output"
        );
        assert_eq!(
            std::fs::read_dir(dir.path()).map_err(sink_error)?.count(),
            1
        );

        sink.begin(schema, WritePlan::default())?;
        sink.write_batch(&first)?;
        sink.write_batch(&second)?;
        sink.finish()?;
        let tree = open_tree(&path, "nt")?;
        let read_column = |name| {
            tree.branch(name)
                .unwrap()
                .as_iter::<f64>()
                .map(|values| values.collect::<Vec<_>>())
                .map_err(source_error)
        };
        let values: Vec<_> = (1..8197).map(f64::from).collect();
        let negatives: Vec<_> = values.iter().map(|value| -value).collect();
        assert_eq!(read_column("PxP1")?, values);
        assert_eq!(read_column("PyP1")?, negatives);
        assert_eq!(read_column("weight")?, negatives);
        assert_eq!(
            std::fs::read_dir(dir.path()).map_err(sink_error)?.count(),
            1
        );
        Ok(())
    }

    #[test]
    fn fsroot_worker_failure_leaves_destination_untouched() -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(sink_error)?;
        let path = dir.path().join("events.root");
        std::fs::write(&path, b"previous output").map_err(sink_error)?;
        let mut sink = FsRootSink::new(&path).with_tree("invalid/tree");
        let error = example()?.write_to(&mut sink).unwrap_err();
        assert!(error.to_string().contains("invalid/tree"), "{error}");
        assert_eq!(
            std::fs::read(&path).map_err(sink_error)?,
            b"previous output"
        );
        assert_eq!(
            std::fs::read_dir(dir.path()).map_err(sink_error)?.count(),
            1
        );
        Ok(())
    }

    #[test]
    fn amptools_float_columns_decode_pol_in_beam() -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(sink_error)?;
        let path = dir.path().join("amptools.root");
        let mut file = RootFile::create(&path).map_err(sink_error)?;
        let mut tree = WriterTree::new("kin");
        tree.new_branch("NumFinalState", [2_i32].into_iter());
        tree.new_branch("sWeight", [-0.75_f32].into_iter());
        tree.new_branch("doubleWeight", [0.25_f64].into_iter());
        for (name, value) in [
            ("E_Beam", 5.0_f32),
            ("Px_Beam", 0.4),
            ("Py_Beam", 0.0),
            ("Pz_Beam", 5.0),
            ("Weight", 1.5),
        ] {
            tree.new_branch(name, [value].into_iter());
        }
        for (name, values) in [
            ("E_FinalState", vec![2.5_f32, 3.438_272]),
            ("Px_FinalState", vec![0.0, 0.0]),
            ("Py_FinalState", vec![0.0, 0.0]),
            ("Pz_FinalState", vec![2.0, 3.0]),
        ] {
            tree.new_branch(name, [values].into_iter());
        }
        tree.write(&mut file).map_err(sink_error)?;
        file.close().map_err(sink_error)?;
        drop(file);
        let source = AmpToolsSource::new(&path).with_pol_in_beam(true);
        let batch = source.batches(ReadPlan::default())?.next().unwrap()?;
        let event = batch.iter().next().unwrap();
        assert!((event.scalar(0) - 0.4).abs() < 1e-6);
        assert_eq!(event.p4(0).px(), 0.0);
        assert!((event.weight() - 1.5).abs() < 1e-6);

        let alternate = source.clone().with_weight_branch("sWeight");
        let batch = alternate.batches(ReadPlan::default())?.next().unwrap()?;
        assert_eq!(batch.iter().next().unwrap().weight(), -0.75);
        for (name, reason) in [
            ("missing", "missing branch"),
            ("doubleWeight", "expected Float_t"),
            ("E_Beam", "separate weight branch"),
        ] {
            let error = source
                .clone()
                .with_weight_branch(name)
                .schema()
                .unwrap_err()
                .to_string();
            assert!(error.contains(name) && error.contains(reason), "{error}");
        }
        Ok(())
    }

    #[test]
    fn root_column_checks_decoded_length_even_with_matching_metadata() -> LadduDataResult<()> {
        let tree = ReaderTree::default();
        let input = RootRead {
            path: Path::new("events.root"),
            tree_name: "nt",
            tree: &tree,
            entries: 2,
        };
        let mut short = input.column("EnPB", [Ok(1.0)].into_iter())?;
        assert!((short.read(0)? - 1.0_f64).abs() < f64::EPSILON);
        let error = short.read(1).unwrap_err().to_string();
        assert!(error.contains("events.root: tree \"nt\": branch \"EnPB\""));
        assert!(error.contains("expected 2 entries, decoded 1 (first affected entry 1)"));

        let mut long = input.column("EnPB", [Ok(1.0), Ok(2.0), Ok(3.0)].into_iter())?;
        assert!((long.read(0)? - 1.0_f64).abs() < f64::EPSILON);
        let error = long.read(1).unwrap_err().to_string();
        assert!(error.contains("expected 2 entries, found at least 3 (first affected entry 2)"));
        Ok(())
    }

    #[test]
    fn fsroot_distinguishes_missing_and_short_weight_branches() -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(sink_error)?;
        for short_weight in [false, true] {
            let path = dir.path().join(format!("short-weight-{short_weight}.root"));
            let mut file = RootFile::create(&path).map_err(sink_error)?;
            let mut tree = WriterTree::new("nt");
            for suffix in ["PB", "P1"] {
                for branch in ["En", "Px", "Py", "Pz"] {
                    tree.new_branch(format!("{branch}{suffix}"), [1.0_f64, 2.0].into_iter());
                }
            }
            if short_weight {
                tree.new_branch("weight", [0.5_f64].into_iter());
            }
            tree.write(&mut file).map_err(sink_error)?;
            file.close().map_err(sink_error)?;
            drop(file);
            let source = FsRootSource::new(&path);
            let mut batches = source.batches(ReadPlan::default())?;
            let first = batches.next().unwrap();
            if short_weight {
                let error = first.unwrap_err().to_string();
                assert!(error.contains("short-weight-true.root: tree \"nt\": branch \"weight\""));
                assert!(error.contains("expected 2 entries, found 1 (first affected entry 1)"));
            } else {
                let batch = first?;
                assert!(!batch.schema().has_weight());
                assert!(
                    batch
                        .iter()
                        .all(|event| (event.weight() - 1.0).abs() < f64::EPSILON)
                );
            }
            assert!(batches.next().is_none());
        }
        Ok(())
    }

    #[test]
    fn amptools_validates_arrays_on_zero_particle_entries_after_streaming_earlier_batches()
    -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(sink_error)?;
        let path = dir.path().join("amp-arrays.root");
        let mut file = RootFile::create(&path).map_err(sink_error)?;
        let mut tree = WriterTree::new("kin");
        tree.new_branch("NumFinalState", [0_i32, 0, 0].into_iter());
        for name in ["E_Beam", "Px_Beam", "Py_Beam", "Pz_Beam"] {
            tree.new_branch(name, [1.0_f32, 2.0, 3.0].into_iter());
        }
        for name in [
            "E_FinalState",
            "Px_FinalState",
            "Py_FinalState",
            "Pz_FinalState",
        ] {
            let invalid = if name == "Pz_FinalState" {
                vec![1.0_f32]
            } else {
                vec![]
            };
            tree.new_branch(name, [vec![], vec![], invalid].into_iter());
        }
        tree.write(&mut file).map_err(sink_error)?;
        file.close().map_err(sink_error)?;
        drop(file);

        let source = AmpToolsSource::new(&path).with_final_state_names(vec![]);
        let mut plan = ReadPlan::serial();
        plan.chunk_size = Some(1);
        let mut batches = source.batches(plan)?;
        for energy in [1.0, 2.0] {
            let batch = batches.next().unwrap()?;
            assert_eq!(batch.len(), 1);
            assert!((batch.event(0).p4(0).e() - energy).abs() < f64::EPSILON);
        }
        let error = batches.next().unwrap().unwrap_err().to_string();
        assert!(error.contains("amp-arrays.root: tree \"kin\": branch \"Pz_FinalState\""));
        assert!(error.contains("entry 2: expected 0 values from NumFinalState, found 1"));
        assert!(batches.next().is_none());
        Ok(())
    }
}
