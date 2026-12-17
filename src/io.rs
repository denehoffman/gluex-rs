//! AmpTools, FSRoot, and Pawian event interchange for laddu datasets.
//!
//! All four-vectors use `(E, px, py, pz)` internally. Pawian beam inference
//! assumes a stationary proton and a massless photon travelling along +z.
//! AmpTools and FSRoot ROOT readers, the Pawian text reader, and the
//! AmpTools and FSRoot writers stream event batches.

use std::{
    collections::{BTreeSet, HashSet},
    fs::File,
    io::{BufRead, BufReader, BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        mpsc::{self, Receiver, SyncSender},
    },
    thread::{self, JoinHandle},
};

use froot::{PrimitiveSlice, PrimitiveType, Shape, io::FileSource};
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

mod amptools;
pub use amptools::AmpToolsSink;
type ReaderTree<'a> = froot::TTree<'a, FileSource>;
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

fn open_file(path: &Path, name: &str) -> LadduDataResult<froot::RootFile<FileSource>> {
    froot::open(path).map_err(|error| root_error(path, name, error))
}

fn open_tree<'a>(
    file: &'a froot::RootFile<FileSource>,
    path: &Path,
    name: &str,
) -> LadduDataResult<ReaderTree<'a>> {
    file.tree(name)
        .map_err(|error| root_error(path, name, error))
}

fn root_entry_count(path: &Path, name: &str, tree: &ReaderTree<'_>) -> LadduDataResult<usize> {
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
    tree: &'a ReaderTree<'a>,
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

    fn has_branch(self, name: &str) -> bool {
        self.tree.branches().any(|b| b.name() == name.as_bytes())
    }

    fn field(self, name: &str) -> LadduDataResult<froot::FieldHandle> {
        let mut matches = self
            .tree
            .branches()
            .filter(|branch| branch.name() == name.as_bytes());
        let branch = matches
            .next()
            .ok_or_else(|| self.branch_error(name, "missing branch"))?;
        if matches.next().is_some() {
            return Err(self.branch_error(name, "duplicate branch name"));
        }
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
        self.tree
            .schema()
            .field_named(name.as_bytes())
            .map_err(|e| self.branch_error(name, e))?
            .ok_or_else(|| self.branch_error(name, "missing branch"))
    }

    fn amp_field(self, name: &str) -> LadduDataResult<froot::FieldHandle> {
        let field = self.field(name)?;
        let expected = if AMP_FINAL_STATE.contains(&name) {
            if field.sequence_primitive() == Some(PrimitiveType::F32) {
                return Ok(field);
            }
            "a Float_t array"
        } else if name == "NumFinalState" {
            if field.shape() == Some(Shape::Primitive(PrimitiveType::I32)) {
                return Ok(field);
            }
            "Int_t"
        } else {
            if field.shape() == Some(Shape::Primitive(PrimitiveType::F32)) {
                return Ok(field);
            }
            "Float_t"
        };
        let actual = match field.shape() {
            Some(Shape::Primitive(PrimitiveType::F64)) => "double".to_owned(),
            other => format!("{other:?}"),
        };
        Err(self.branch_error(name, format_args!("expected {expected}, found {actual}")))
    }

    fn fsroot_field(self, name: &str) -> LadduDataResult<froot::FieldHandle> {
        let field = self.field(name)?;
        match field.shape() {
            Some(Shape::Primitive(PrimitiveType::F32 | PrimitiveType::F64)) => Ok(field),
            actual => Err(self.branch_error(
                name,
                format_args!("expected Float_t or Double_t, found {actual:?}"),
            )),
        }
    }

    fn first_count(self) -> LadduDataResult<i32> {
        let name = "NumFinalState";
        self.amp_field(name)?;
        let err = |e| self.branch_error(name, e);
        self.tree
            .branch::<i32>(name)
            .map_err(err)?
            .into_iter()
            .next()
            .transpose()
            .map_err(err)?
            .ok_or_else(|| self.branch_error(name, "missing first entry"))
    }

    fn stream(
        self,
        fields: &[froot::FieldHandle],
        chunk_size: Option<usize>,
        output: &SyncSender<EventBatch>,
        decode: impl Fn(&froot::EventBatch) -> LadduDataResult<EventBatch>,
    ) -> LadduDataResult<()> {
        let err = |e| root_error(self.path, self.tree_name, e);
        let size = chunk_size
            .unwrap_or(ROOT_BATCH_ROWS)
            .clamp(1, ROOT_BATCH_ROWS);
        let projection = self.tree.prepare_projection(fields).map_err(err)?;
        let mut reader = projection
            .reader_with_cache(0..self.tree.entries(), size, usize::MAX, 16 * 1024 * 1024)
            .map_err(err)?;
        let mut rows = 0;
        for batch in reader.batches() {
            let batch = batch.map_err(err)?;
            let decoded = decode(&batch)?;
            rows += decoded.len();
            if output.send(decoded).is_err() {
                return Ok(());
            }
        }
        self.check_length(rows)
    }

    fn check_length(self, decoded: usize) -> LadduDataResult<()> {
        if decoded != self.entries {
            return Err(root_error(
                self.path,
                self.tree_name,
                format_args!(
                    "expected {} entries, decoded {decoded} (first affected entry {})",
                    self.entries,
                    self.entries.min(decoded)
                ),
            ));
        }
        Ok(())
    }

    fn first_array_len(self, name: &str) -> LadduDataResult<usize> {
        self.amp_field(name)?;
        let selected = self
            .tree
            .select([name])
            .map_err(|e| self.branch_error(name, e))?;
        let field = selected.schema().field_at(0).expect("one selected branch");
        let row = selected
            .rows_for(&[0])
            .map_err(|e| self.branch_error(name, e))?
            .next()
            .transpose()
            .map_err(|e| self.branch_error(name, e))?
            .ok_or_else(|| self.branch_error(name, "missing first entry"))?;
        let values = row
            .view()
            .primitive_sequence(&field)
            .map_err(|e| self.branch_error(name, e))?;
        Ok(values.len())
    }
}

fn p4_components<T>([e, px, py, pz]: [LadduDataResult<T>; 4]) -> LadduDataResult<[T; 4]> {
    Ok([e?, px?, py?, pz?])
}

pub(crate) const ROOT_BATCH_ROWS: usize = 4096;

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
    // The froot file and its borrowing iterators stay on the reader thread.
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

    fn input<'a>(&'a self, tree: &'a ReaderTree<'a>) -> LadduDataResult<RootRead<'a>> {
        Ok(RootRead {
            path: &self.path,
            tree_name: &self.tree,
            tree,
            entries: root_entry_count(&self.path, &self.tree, tree)?,
        })
    }

    fn weight_name(&self, input: RootRead<'_>) -> LadduDataResult<Option<&str>> {
        let name = self.weight_branch.as_deref().unwrap_or("Weight");
        if self.weight_branch.is_none() && !input.has_branch(name) {
            return Ok(None);
        }
        if name.trim().is_empty()
            || name == "NumFinalState"
            || AMP_BEAM.contains(&name)
            || AMP_FINAL_STATE.contains(&name)
        {
            return Err(input.branch_error(name, "expected a separate weight branch"));
        }
        input.amp_field(name)?;
        Ok(Some(name))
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
            let declared = input.first_count()?;
            if declared <= 0 {
                return Err(input.branch_error(
                    "NumFinalState",
                    format_args!("entry 0: expected a positive count, found {declared}"),
                ));
            }
            let count = usize::try_from(declared).map_err(source_error)?;
            // Check the first array before allocating labels from an untrusted count.
            let length = input.first_array_len("E_FinalState")?;
            if length != count {
                return Err(input.branch_error(
                    "E_FinalState",
                    format_args!(
                        "entry 0: expected {declared} values from NumFinalState, found {length}"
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
        let file = open_file(&self.path, &self.tree)?;
        let tree = open_tree(&file, &self.path, &self.tree)?;
        let input = self.input(&tree)?;
        let weight = self.weight_name(input)?;
        let schema = self.schema_for_tree(input, weight.is_some())?;
        let fields = AMP_BEAM
            .into_iter()
            .chain(["NumFinalState"])
            .chain(AMP_FINAL_STATE)
            .chain(weight)
            .map(|name| input.amp_field(name))
            .collect::<LadduDataResult<Vec<_>>>()?;
        input.stream(&fields, chunk_size, output, |batch| {
            self.decode_batch(input, batch, Arc::clone(&schema), weight)
        })
    }

    fn decode_batch(
        &self,
        input: RootRead<'_>,
        batch: &froot::EventBatch,
        schema: Arc<Schema>,
        weight: Option<&str>,
    ) -> LadduDataResult<EventBatch> {
        let column = |name: &str| {
            let field = batch
                .schema()
                .field_named(name.as_bytes())
                .map_err(|e| input.branch_error(name, e))?
                .ok_or_else(|| input.branch_error(name, "missing projected branch"))?;
            batch
                .column(&field)
                .map_err(|e| input.branch_error(name, e))
        };
        let floats = |name: &str| {
            column(name)?
                .as_f32()
                .map_err(|e| input.branch_error(name, e))
        };
        let counts = column("NumFinalState")?
            .as_i32()
            .map_err(|e| input.branch_error("NumFinalState", e))?;
        let [e, px, py, pz] = p4_components(AMP_BEAM.map(floats))?;
        let arrays = p4_components(AMP_FINAL_STATE.map(|name| {
            let values = column(name)?
                .as_primitive_sequence()
                .map_err(|e| input.branch_error(name, e))?;
            let PrimitiveSlice::F32(data) = values.values() else {
                return Err(input.branch_error(name, "expected a Float_t array"));
            };
            if !values.inner_dimensions().is_empty() {
                return Err(input.branch_error(name, "expected a one-dimensional Float_t array"));
            }
            Ok((values.offsets(), data))
        }))?;
        let n = batch.len();
        let particles = schema.n_p4s() - 2;
        let mut beam = Vec::with_capacity(n);
        let mut fractions = Vec::new();
        let mut angles = Vec::new();
        for (i, &declared) in counts.iter().enumerate() {
            let row = batch.entry_range().start + i as u64;
            if usize::try_from(declared).ok() != Some(particles) {
                return Err(input.branch_error("NumFinalState",
                    format_args!("entry {row}: expected {particles} configured final-state particles, found {declared}")));
            }
            for (name, (offsets, _)) in AMP_FINAL_STATE.iter().zip(&arrays) {
                let len = offsets[i + 1] - offsets[i];
                if len != particles {
                    return Err(input.branch_error(name,
                        format_args!("entry {row}: expected {declared} values from NumFinalState, found {len}")));
                }
            }
            let energy = f64::from(e[i]);
            let x = f64::from(px[i]);
            let y = f64::from(py[i]);
            if self.pol_in_beam {
                let fraction = x.hypot(y);
                if !fraction.is_finite() || fraction > 1.0 {
                    return Err(root_error(
                        &self.path,
                        &self.tree,
                        format_args!("entry {row}: invalid Zlm polarization fraction"),
                    ));
                }
                fractions.push(fraction);
                angles.push(y.atan2(x));
                beam.push(RealVec4::new(energy, 0., 0., energy));
            } else {
                beam.push(RealVec4::new(energy, x, y, pz[i].into()));
            }
        }
        let target = RealVec4::new(proton_mass(), 0., 0., 0.);
        let mut p4s = vec![Arc::from(beam), Arc::from(vec![target; n])];
        // All offsets have now been checked against the fixed event schema.
        let [(_, e), (_, px), (_, py), (_, pz)] = arrays;
        for particle in 0..particles {
            p4s.push(
                (0..n)
                    .map(|row| {
                        let i = row * particles + particle;
                        RealVec4::new(e[i].into(), px[i].into(), py[i].into(), pz[i].into())
                    })
                    .collect(),
            );
        }
        let scalars = if self.pol_in_beam {
            vec![Arc::from(fractions), Arc::from(angles)]
        } else {
            vec![]
        };
        let weights = weight
            .map(floats)
            .transpose()?
            .map(|v| v.iter().copied().map(f64::from).collect());
        EventBatch::new_with_len(schema, p4s, scalars, weights, n)
    }
}

impl EventSource for AmpToolsSource {
    fn schema(&self) -> LadduDataResult<Arc<Schema>> {
        let file = open_file(&self.path, &self.tree)?;
        let tree = open_tree(&file, &self.path, &self.tree)?;
        let input = self.input(&tree)?;
        self.schema_for_tree(input, self.weight_name(input)?.is_some())
    }
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            exact_len: true,
            streaming: true,
            ..Default::default()
        }
    }
    fn num_events(&self) -> LadduDataResult<Option<u64>> {
        let file = open_file(&self.path, &self.tree)?;
        let tree = open_tree(&file, &self.path, &self.tree)?;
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

struct FsRootColumns {
    schema: Arc<Schema>,
    fields: Vec<froot::FieldHandle>,
}

impl FsRootColumns {
    fn decode(&self, batch: &froot::EventBatch) -> LadduDataResult<EventBatch> {
        // The projection stores beam components first, followed by each
        // final-state four-vector in slot order, then the optional weight.
        let fields = batch.schema().fields().collect::<Vec<_>>();
        let mut vectors = Vec::with_capacity(self.schema.n_p4s());
        let mut components = fields.chunks_exact(4);
        let values = |field: &froot::FieldHandle| -> LadduDataResult<std::borrow::Cow<'_, [f64]>> {
            match batch
                .column(field)
                .and_then(|c| c.as_primitive())
                .map_err(source_error)?
            {
                PrimitiveSlice::F64(v) => Ok(std::borrow::Cow::Borrowed(v)),
                PrimitiveSlice::F32(v) => Ok(std::borrow::Cow::Owned(
                    v.iter().copied().map(f64::from).collect(),
                )),
                _ => Err(source_error("expected Float_t or Double_t")),
            }
        };
        for fields in &mut components {
            let [e, px, py, pz] = p4_components(std::array::from_fn(|i| values(&fields[i])))?;
            vectors.push(
                (0..batch.len())
                    .map(|i| RealVec4::new(e[i], px[i], py[i], pz[i]))
                    .collect(),
            );
        }
        let target = RealVec4::new(proton_mass(), 0., 0., 0.);
        vectors.insert(1, Arc::from(vec![target; batch.len()]));
        let weights = components
            .remainder()
            .first()
            .map(values)
            .transpose()?
            .map(Arc::from);
        EventBatch::new_with_len(
            Arc::clone(&self.schema),
            vectors,
            vec![],
            weights,
            batch.len(),
        )
    }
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

    fn input<'a>(&'a self, tree: &'a ReaderTree<'a>) -> LadduDataResult<RootRead<'a>> {
        Ok(RootRead {
            path: &self.path,
            tree_name: &self.layout.tree,
            tree,
            entries: root_entry_count(&self.path, &self.layout.tree, tree)?,
        })
    }

    fn columns(&self, input: RootRead<'_>) -> LadduDataResult<FsRootColumns> {
        let weight = self.layout.weight_name().map_err(source_error)?;
        let names = self
            .layout
            .input_names(
                input
                    .tree
                    .branches()
                    .filter_map(|branch| std::str::from_utf8(branch.name()).ok()),
            )
            .map_err(|message| root_error(&self.path, &self.layout.tree, message))?;
        let has_weight = self.layout.weight_branch.is_some() || input.has_branch(weight);
        let mut fields = Vec::new();
        let slots = std::iter::once("B".to_owned()).chain((1..=names.len()).map(|i| i.to_string()));
        for slot in slots {
            for component in FSROOT_COMPONENTS {
                fields
                    .push(input.fsroot_field(&format!("{}{component}{slot}", self.layout.prefix))?);
            }
        }
        if has_weight {
            fields.push(input.fsroot_field(weight)?);
        }
        let schema = Arc::new(Schema::new(
            names_for(&names),
            Vec::<String>::new(),
            has_weight,
        )?);
        Ok(FsRootColumns { schema, fields })
    }

    fn read_batches(
        &self,
        chunk_size: Option<usize>,
        output: &SyncSender<EventBatch>,
    ) -> LadduDataResult<()> {
        let file = open_file(&self.path, &self.layout.tree)?;
        let tree = open_tree(&file, &self.path, &self.layout.tree)?;
        let input = self.input(&tree)?;
        let columns = self.columns(input)?;
        input.stream(&columns.fields, chunk_size, output, |batch| {
            columns.decode(batch)
        })
    }
}

impl EventSource for FsRootSource {
    fn schema(&self) -> LadduDataResult<Arc<Schema>> {
        let file = open_file(&self.path, &self.layout.tree)?;
        let tree = open_tree(&file, &self.path, &self.layout.tree)?;
        Ok(self.columns(self.input(&tree)?)?.schema)
    }
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            exact_len: true,
            streaming: true,
            ..Default::default()
        }
    }
    fn num_events(&self) -> LadduDataResult<Option<u64>> {
        let file = open_file(&self.path, &self.layout.tree)?;
        let tree = open_tree(&file, &self.path, &self.layout.tree)?;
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
    writing: Option<RootWrite>,
}

struct RootWrite {
    schema: Arc<Schema>,
    batches: SyncSender<EventBatch>,
    worker: JoinHandle<LadduDataResult<TempPath>>,
}

impl RootWrite {
    fn start(
        schema: Arc<Schema>,
        path: &Path,
        write: impl FnOnce(&Path, Receiver<EventBatch>) -> LadduDataResult<()> + Send + 'static,
    ) -> LadduDataResult<Self> {
        let temporary = stage_output(path, ".gluex-root-")
            .map_err(sink_error)?
            .into_temp_path();
        let (batches, incoming) = mpsc::sync_channel(0);
        let worker = thread::Builder::new()
            .name("gluex-root-writer".into())
            .spawn(move || {
                write(&temporary, incoming)?;
                Ok(temporary)
            })
            .map_err(sink_error)?;
        Ok(Self {
            schema,
            batches,
            worker,
        })
    }

    fn send(state: &mut Option<Self>, batch: &EventBatch) -> LadduDataResult<()> {
        let writing = state
            .as_ref()
            .ok_or_else(|| sink_error("ROOT sink has not begun"))?;
        if writing.schema.as_ref() != batch.schema().as_ref() {
            Self::abort(state)?;
            return Err(sink_error("ROOT batch schema differs from the sink schema"));
        }
        if !batch.is_empty() && writing.batches.send(batch.clone()).is_err() {
            state.take().expect("active writer").join()?;
            return Err(sink_error("ROOT writer stopped accepting batches"));
        }
        Ok(())
    }

    fn finish(state: &mut Option<Self>, path: &Path) -> LadduDataResult<()> {
        state
            .take()
            .ok_or_else(|| sink_error("ROOT sink has not begun"))?
            .join()?
            .persist(path)
            .map_err(|e| sink_error(e.error))
    }

    fn abort(state: &mut Option<Self>) -> LadduDataResult<()> {
        if let Some(writing) = state.take() {
            writing.join()?.close().map_err(sink_error)?;
        }
        Ok(())
    }

    fn join(self) -> LadduDataResult<TempPath> {
        // Disconnect before joining so the worker can reach end of input.
        drop(self.batches);
        self.worker
            .join()
            .map_err(|_| sink_error("ROOT writer thread panicked"))?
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
        let tree = self.layout.tree.clone();
        let prefix = self.layout.prefix.clone();
        self.writing = Some(RootWrite::start(
            schema,
            &self.path,
            move |path, incoming| {
                write_fsroot_tree(path, &tree, &prefix, &weight_branch, &indices, incoming)
            },
        )?);
        Ok(())
    }
    fn write_batch(&mut self, batch: &EventBatch) -> LadduDataResult<()> {
        RootWrite::send(&mut self.writing, batch)
    }
    fn finish(&mut self) -> LadduDataResult<()> {
        RootWrite::finish(&mut self.writing, &self.path)
    }
    fn abort(&mut self) -> LadduDataResult<()> {
        RootWrite::abort(&mut self.writing)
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
    let mut file = root_writer(path, froot::WriteCompression::Raw)?;
    if tree_name.contains('/') {
        return Err(sink_error(format!(
            "invalid FSRoot tree name {tree_name:?}"
        )));
    }
    let mut branches = Vec::new();
    for part in 0..indices.len() {
        let suffix = if part == 0 {
            "B".to_owned()
        } else {
            part.to_string()
        };
        for field in FSROOT_COMPONENTS {
            branches.push((format!("{prefix}{field}{suffix}"), PrimitiveType::F64));
        }
    }
    branches.push((weight_branch.to_owned(), PrimitiveType::F64));
    let mut tree = file
        .create_scalar_tree(tree_name, &branches)
        .map_err(|e| sink_error(format!("tree {tree_name:?}: {e}")))?;
    for batch in batches {
        let mut columns = Vec::with_capacity(branches.len());
        for &index in indices {
            for component in 0..4 {
                columns.push(
                    batch
                        .vec4_column(index)
                        .iter()
                        .map(|p| p.components()[component])
                        .collect::<Vec<_>>(),
                );
            }
        }
        columns.push((0..batch.len()).map(|row| batch.weights_at(row)).collect());
        let slices = columns
            .iter()
            .map(|v| PrimitiveSlice::F64(v))
            .collect::<Vec<_>>();
        tree.append_columns(&slices).map_err(sink_error)?;
    }
    file.finish().map_err(sink_error)?;
    Ok(())
}

fn root_writer(
    path: &Path,
    compression: froot::WriteCompression,
) -> LadduDataResult<froot::PathWriter> {
    let options = froot::WriteOptions::automatic(ROOT_BATCH_ROWS)
        .map_err(sink_error)?
        .with_compression(compression);
    froot::PathWriter::create(
        path,
        froot::PathWriteOptions::new(options)
            .with_replace_policy(froot::ReplacePolicy::ReplaceExisting),
    )
    .map_err(sink_error)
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
        let file = open_file(&path, "nt")?;
        let tree = open_tree(&file, &path, "nt")?;
        assert!(
            tree.branches()
                .all(|branch| branch.primitive() == Some(PrimitiveType::F64))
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
            let error = FsRootLayout::default()
                .input_names(["EnPB", "EnP1", "weight", duplicate].into_iter())
                .unwrap_err();
            assert!(
                error.contains(duplicate) && error.contains("duplicate branch name"),
                "{error}"
            );
        }
        std::fs::write(&path, b"previous output").map_err(sink_error)?;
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
        let file = open_file(&path, "nt")?;
        let tree = open_tree(&file, &path, "nt")?;
        let read_column = |name: &str| {
            tree.branch::<f64>(name)
                .map_err(source_error)?
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .map_err(source_error)
        };
        let values: Vec<_> = (1..8197).map(f64::from).collect();
        let negatives: Vec<_> = values.iter().map(|value| -value).collect();
        assert_eq!(read_column("PxP1")?, values);
        assert_eq!(read_column("PyP1")?, negatives);
        assert_eq!(read_column("weight")?, negatives);
        let chunks = FsRootSource::new(&path)
            .batches(ReadPlan {
                chunk_size: Some(3000),
                ..Default::default()
            })?
            .collect::<LadduDataResult<Vec<_>>>()?;
        assert_eq!(
            chunks.iter().map(EventBatch::len).collect::<Vec<_>>(),
            [3000, 3000, 2196]
        );
        let read = EventBatch::concat(&chunks)?;
        assert_eq!(read.weights_column().unwrap(), negatives);
        assert_eq!(read.p4_at(2, 8192).px(), 8193.);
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
        use froot::{CountedValues, TreeBranchTarget as T, TreeBranchValues as V};
        let mut file = root_writer(&path, froot::WriteCompression::Raw)?;
        let mut targets = vec![
            ("NumFinalState", T::Scalar(PrimitiveType::I32)),
            ("sWeight", T::Scalar(PrimitiveType::F32)),
            ("doubleWeight", T::Scalar(PrimitiveType::F64)),
        ];
        targets.extend(
            AMP_BEAM
                .into_iter()
                .chain(["Weight"])
                .map(|name| (name, T::Scalar(PrimitiveType::F32))),
        );
        targets.extend(AMP_FINAL_STATE.map(|name| {
            (
                name,
                T::Counted {
                    counter: 0,
                    primitive: PrimitiveType::F32,
                    inner_dimensions: &[],
                },
            )
        }));
        let mut tree = file
            .create_tree_from_branches("kin", &targets)
            .map_err(sink_error)?;
        let mut columns = vec![
            V::Scalar(PrimitiveSlice::I32(&[2])),
            V::Scalar(PrimitiveSlice::F32(&[-0.75])),
            V::Scalar(PrimitiveSlice::F64(&[0.25])),
        ];
        let beam = [5.0, 0.4, 0.0, 5.0, 1.5];
        columns.extend(
            beam.iter()
                .map(|v| V::Scalar(PrimitiveSlice::F32(std::slice::from_ref(v)))),
        );
        let final_state = [[2.5, 3.438_272], [0., 0.], [0., 0.], [2., 3.]];
        columns.extend(final_state.iter().map(|v| {
            V::Counted(CountedValues {
                offsets: &[0, 2],
                inner_dimensions: &[],
                values: PrimitiveSlice::F32(v),
            })
        }));
        tree.append_branch_columns(&columns).map_err(sink_error)?;
        file.finish().map_err(sink_error)?;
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
    fn root_projection_checks_decoded_length_even_with_matching_metadata() -> LadduDataResult<()> {
        let path = Path::new("tests/fixtures/root640/events.root");
        let file = open_file(path, "nt")?;
        let tree = open_tree(&file, path, "nt")?;
        let input = RootRead {
            path: Path::new("events.root"),
            tree_name: "nt",
            tree: &tree,
            entries: 2,
        };
        input.check_length(2)?;
        let short = input.check_length(1).unwrap_err().to_string();
        assert!(short.contains("events.root: tree \"nt\""));
        assert!(short.contains("expected 2 entries, decoded 1 (first affected entry 1)"));
        let long = input.check_length(3).unwrap_err().to_string();
        assert!(long.contains("expected 2 entries, decoded 3 (first affected entry 2)"));
        Ok(())
    }

    #[test]
    fn fsroot_distinguishes_missing_and_short_weight_branches() -> LadduDataResult<()> {
        let path = Path::new("tests/fixtures/root640/events.root");
        let source = FsRootSource::new(path);
        let missing = source
            .clone()
            .with_weight_branch("absent")
            .schema()
            .unwrap_err();
        assert!(missing.to_string().contains("missing branch"));
        let mut batches = source
            .with_weight_branch("shortWeight")
            .batches(ReadPlan::default())?;
        let error = batches.next().unwrap().unwrap_err().to_string();
        assert!(error.contains("shortWeight"));
        assert!(error.contains("expected 2 entries, found 1 (first affected entry 1)"));
        assert!(batches.next().is_none());
        Ok(())
    }

    #[test]
    fn amptools_sink_shares_one_count_leaf_and_round_trips_polarization() -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(sink_error)?;
        let path = dir.path().join("kin.root");
        example()?.write_to(&mut AmpToolsSink::new(&path).with_pol_in_beam(true))?;
        let file = open_file(&path, "kin")?;
        let tree = open_tree(&file, &path, "kin")?;
        let group = tree.group("NumFinalState").map_err(source_error)?;
        assert_eq!(
            group
                .schema()
                .fields()
                .map(|f| f.name().to_vec())
                .collect::<Vec<_>>(),
            AMP_FINAL_STATE.map(|n| n.as_bytes().to_vec())
        );
        for field in tree.schema().fields() {
            if field.name() == b"NumFinalState" {
                assert_eq!(field.shape(), Some(Shape::Primitive(PrimitiveType::I32)));
            } else if field.name().ends_with(b"_FinalState") {
                assert_eq!(field.sequence_primitive(), Some(PrimitiveType::F32));
            } else {
                assert_eq!(field.shape(), Some(Shape::Primitive(PrimitiveType::F32)));
            }
        }
        let batch = AmpToolsSource::new(&path)
            .with_pol_in_beam(true)
            .batches(ReadPlan::default())?
            .next()
            .unwrap()?;
        assert!((batch.scalar_at(0, 0) - 0.4).abs() < 1e-6);
        assert!((batch.scalar_at(1, 0) - 0.25).abs() < 1e-6);
        Ok(())
    }

    #[test]
    fn amptools_validates_arrays_on_zero_particle_entries_after_streaming_earlier_batches()
    -> LadduDataResult<()> {
        let dir = tempfile::tempdir().map_err(sink_error)?;
        let path = dir.path().join("amp-arrays.root");
        use froot::{CountedValues, TreeBranchTarget as T, TreeBranchValues as V};
        let mut file = root_writer(&path, froot::WriteCompression::Raw)?;
        let mut targets = vec![
            ("NumFinalState", T::Scalar(PrimitiveType::I32)),
            ("Other", T::Scalar(PrimitiveType::I32)),
        ];
        targets.extend(AMP_BEAM.map(|name| (name, T::Scalar(PrimitiveType::F32))));
        targets.extend(AMP_FINAL_STATE.map(|name| {
            (
                name,
                T::Counted {
                    counter: usize::from(name == "Pz_FinalState"),
                    primitive: PrimitiveType::F32,
                    inner_dimensions: &[],
                },
            )
        }));
        let mut tree = file
            .create_tree_from_branches("kin", &targets)
            .map_err(sink_error)?;
        let mut columns = vec![
            V::Scalar(PrimitiveSlice::I32(&[0, 0, 0])),
            V::Scalar(PrimitiveSlice::I32(&[0, 0, 1])),
        ];
        columns.extend([V::Scalar(PrimitiveSlice::F32(&[1., 2., 3.])); 4]);
        columns.extend(
            [V::Counted(CountedValues {
                offsets: &[0; 4],
                inner_dimensions: &[],
                values: PrimitiveSlice::F32(&[]),
            }); 3],
        );
        columns.push(V::Counted(CountedValues {
            offsets: &[0, 0, 0, 1],
            inner_dimensions: &[],
            values: PrimitiveSlice::F32(&[1.]),
        }));
        tree.append_branch_columns(&columns).map_err(sink_error)?;
        file.finish().map_err(sink_error)?;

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
