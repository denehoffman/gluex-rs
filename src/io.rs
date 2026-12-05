//! AmpTools, FSRoot, and Pawian event interchange for laddu datasets.
//!
//! All four-vectors use `(E, px, py, pz)` internally. Pawian beam inference
//! assumes a stationary proton and a massless photon travelling along +z.
//! Pawian reads and FSRoot writes stream batches. ROOT sources materialize
//! a file before yielding batches.

use std::{
    cell::RefCell,
    fs::File,
    io::{BufRead, BufReader, BufWriter, Write},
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
use oxyroot::{ReaderTree, RootFile, StateCallBack, WriterTree};
use tempfile::{NamedTempFile, TempPath};

fn proton_mass() -> f64 {
    laddu::physics::quantum::builtin::baryons::PROTON
        .mass()
        .expect("laddu's built-in proton has a mass")
}
const KINEMATIC_TOLERANCE: f64 = 1.0e-3;

/// Ordered final-state columns, specified by count or explicit names.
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

fn batches(
    schema: Arc<Schema>,
    events: Vec<OwnedEvent>,
    chunk_size: Option<usize>,
) -> LadduDataResult<EventBatchIter> {
    let size = chunk_size.unwrap_or(4096).max(1);
    let result = events
        .chunks(size)
        .map(|chunk| EventBatch::from_events(Arc::clone(&schema), chunk.to_vec()))
        .collect::<Vec<_>>();
    Ok(Box::new(result.into_iter()))
}

fn open_tree(path: &PathBuf, name: &str) -> LadduDataResult<ReaderTree> {
    std::panic::catch_unwind(|| {
        let mut file = RootFile::open(path).map_err(source_error)?;
        file.get_tree(name).map_err(source_error)
    })
    .map_err(|_| {
        source_error(format!(
            "{} uses a ROOT layout unsupported by oxyroot",
            path.display()
        ))
    })?
}

fn branch_f64(tree: &ReaderTree, name: &str) -> LadduDataResult<Vec<f64>> {
    let branch = tree
        .branch(name)
        .ok_or_else(|| source_error(format!("missing ROOT branch {name}")))?;
    if !matches!(
        branch.item_type_name().as_str(),
        "double" | "Double_t" | "f64"
    ) {
        return Err(source_error(format!(
            "ROOT branch {name} must be Double_t, found {}",
            branch.item_type_name()
        )));
    }
    branch
        .as_iter::<f64>()
        .map_err(source_error)
        .map(|values| values.collect())
}

fn branch_f32(tree: &ReaderTree, name: &str) -> LadduDataResult<Vec<f32>> {
    let branch = tree
        .branch(name)
        .ok_or_else(|| source_error(format!("missing ROOT branch {name}")))?;
    if !matches!(
        branch.item_type_name().as_str(),
        "float" | "Float_t" | "f32"
    ) {
        return Err(source_error(format!(
            "ROOT branch {name} must be Float_t, found {}",
            branch.item_type_name()
        )));
    }
    branch
        .as_iter::<f32>()
        .map_err(source_error)
        .map(|values| values.collect())
}

/// ROOT source for AmpTools `kin` trees.
#[derive(Clone, Debug)]
pub struct AmpToolsSource {
    path: PathBuf,
    tree: String,
    particles: usize,
    final_state_names: Vec<String>,
    pol_in_beam: bool,
}

impl AmpToolsSource {
    /// Construct a source with a particle count or ordered final-state names.
    pub fn new(path: impl Into<PathBuf>, final_state: impl Into<FinalStateSpec>) -> Self {
        let final_state_names = final_state.into().names();
        Self {
            path: path.into(),
            tree: "kin".into(),
            particles: final_state_names.len(),
            final_state_names,
            pol_in_beam: false,
        }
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
    fn read(&self) -> LadduDataResult<Vec<OwnedEvent>> {
        let tree = open_tree(&self.path, &self.tree)?;
        let count = tree
            .branch("NumFinalState")
            .ok_or_else(|| source_error("missing NumFinalState"))?
            .as_iter::<i32>()
            .map_err(source_error)?
            .collect::<Vec<_>>();
        let beam = ["E_Beam", "Px_Beam", "Py_Beam", "Pz_Beam"]
            .map(|n| branch_f32(&tree, n))
            .into_iter()
            .collect::<LadduDataResult<Vec<_>>>()?;
        let final_state = [
            "E_FinalState",
            "Px_FinalState",
            "Py_FinalState",
            "Pz_FinalState",
        ]
        .map(|name| {
            let branch = tree
                .branch(name)
                .ok_or_else(|| source_error(format!("missing ROOT branch {name}")))?;
            match branch.item_type_name().as_str() {
                "float[]" => branch
                    .as_iter::<oxyroot::Slice<f32>>()
                    .map_err(source_error)
                    .map(|values| values.map(oxyroot::Slice::into_vec).collect::<Vec<_>>()),
                "vector<float>" => branch
                    .as_iter::<Vec<f32>>()
                    .map_err(source_error)
                    .map(|values| values.collect::<Vec<_>>()),
                other => Err(source_error(format!(
                    "ROOT branch {name} must contain Float_t, found {other}"
                ))),
            }
        })
        .into_iter()
        .collect::<LadduDataResult<Vec<_>>>()?;
        let weights = if tree.branch("Weight").is_some() {
            Some(branch_f32(&tree, "Weight")?)
        } else {
            None
        };
        let mut events = Vec::with_capacity(count.len());
        for row in 0..count.len() {
            if count[row] < 0 || count[row] as usize != self.particles {
                return Err(source_error(format!(
                    "event {row}: NumFinalState does not match configured particle count"
                )));
            }
            let beam_value = RealVec4::new(
                beam[0][row] as f64,
                beam[1][row] as f64,
                beam[2][row] as f64,
                beam[3][row] as f64,
            );
            let (beam_value, scalars) = if self.pol_in_beam {
                let fraction = beam_value.px().hypot(beam_value.py());
                if !fraction.is_finite() || fraction > 1.0 {
                    return Err(source_error(format!(
                        "event {row}: invalid Zlm polarization fraction"
                    )));
                }
                (
                    RealVec4::new(beam_value.e(), 0.0, 0.0, beam_value.e()),
                    vec![fraction, beam_value.py().atan2(beam_value.px())],
                )
            } else {
                (beam_value, vec![])
            };
            let mut p4s = vec![beam_value, RealVec4::new(proton_mass(), 0.0, 0.0, 0.0)];
            for part in 0..self.particles {
                if final_state
                    .iter()
                    .any(|column| column[row].len() != self.particles)
                {
                    return Err(source_error(format!(
                        "event {row}: final-state array length mismatch"
                    )));
                }
                p4s.push(RealVec4::new(
                    final_state[0][row][part] as f64,
                    final_state[1][row][part] as f64,
                    final_state[2][row][part] as f64,
                    final_state[3][row][part] as f64,
                ));
            }
            events.push(match &weights {
                Some(weights) => OwnedEvent::weighted(p4s, scalars, weights[row] as f64),
                None => OwnedEvent::new(p4s, scalars),
            });
        }
        Ok(events)
    }
}

impl EventSource for AmpToolsSource {
    fn schema(&self) -> LadduDataResult<Arc<Schema>> {
        let tree = open_tree(&self.path, &self.tree)?;
        let weighted = tree.branch("Weight").is_some();
        Ok(Arc::new(Schema::new(
            names_for(&self.final_state_names),
            if self.pol_in_beam {
                vec!["polarization_fraction", "polarization_angle"]
            } else {
                vec![]
            },
            weighted,
        )?))
    }
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            exact_len: true,
            ..Default::default()
        }
    }
    fn num_events(&self) -> LadduDataResult<Option<u64>> {
        Ok(Some(open_tree(&self.path, &self.tree)?.entries() as u64))
    }
    fn batches(&self, plan: ReadPlan) -> LadduDataResult<EventBatchIter> {
        batches(self.schema()?, self.read()?, plan.chunk_size)
    }
}

fn names_for(final_names: &[String]) -> Vec<String> {
    let mut result = vec!["beam".to_owned(), "target".to_owned()];
    result.extend_from_slice(final_names);
    result
}

/// ROOT source for FSRoot scalar-branch trees.
#[derive(Clone, Debug)]
pub struct FsRootSource {
    path: PathBuf,
    tree: String,
    final_state_names: Vec<String>,
    prefix: String,
    weight_branch: String,
}

impl FsRootSource {
    /// Construct a source with a particle count or ordered final-state names.
    pub fn new(path: impl Into<PathBuf>, final_state: impl Into<FinalStateSpec>) -> Self {
        let final_state_names = final_state.into().names();
        Self {
            path: path.into(),
            tree: "nt".into(),
            final_state_names,
            prefix: String::new(),
            weight_branch: "weight".into(),
        }
    }
    /// Select a ROOT tree.
    pub fn with_tree(mut self, tree: impl Into<String>) -> Self {
        self.tree = tree.into();
        self
    }
    /// Prefix all four-momentum branch names.
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }
    /// Select the weight branch name.
    pub fn with_weight_branch(mut self, branch: impl Into<String>) -> Self {
        self.weight_branch = branch.into();
        self
    }
    fn read(&self) -> LadduDataResult<Vec<OwnedEvent>> {
        let tree = open_tree(&self.path, &self.tree)?;
        let n = tree.entries() as usize;
        let mut columns = Vec::new();
        for suffix in std::iter::once("PB".to_owned())
            .chain((1..=self.final_state_names.len()).map(|i| format!("P{i}")))
        {
            columns.push(
                ["En", "Px", "Py", "Pz"]
                    .map(|component| {
                        branch_f64(&tree, &format!("{}{component}{suffix}", self.prefix))
                    })
                    .into_iter()
                    .collect::<LadduDataResult<Vec<_>>>()?,
            );
        }
        let weights = if tree.branch(&self.weight_branch).is_some() {
            Some(branch_f64(&tree, &self.weight_branch)?)
        } else {
            None
        };
        let mut events = Vec::with_capacity(n);
        for row in 0..n {
            let mut p4s = Vec::with_capacity(columns.len() + 1);
            let beam = &columns[0];
            p4s.push(RealVec4::new(
                beam[0][row],
                beam[1][row],
                beam[2][row],
                beam[3][row],
            ));
            p4s.push(RealVec4::new(proton_mass(), 0.0, 0.0, 0.0));
            for column in columns.iter().skip(1) {
                p4s.push(RealVec4::new(
                    column[0][row],
                    column[1][row],
                    column[2][row],
                    column[3][row],
                ));
            }
            events.push(match &weights {
                Some(weights) => OwnedEvent::weighted(p4s, vec![], weights[row]),
                None => OwnedEvent::new(p4s, vec![]),
            });
        }
        Ok(events)
    }
}

impl EventSource for FsRootSource {
    fn schema(&self) -> LadduDataResult<Arc<Schema>> {
        let tree = open_tree(&self.path, &self.tree)?;
        let weighted = tree.branch(&self.weight_branch).is_some();
        Ok(Arc::new(Schema::new(
            names_for(&self.final_state_names),
            Vec::<String>::new(),
            weighted,
        )?))
    }
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            exact_len: true,
            ..Default::default()
        }
    }
    fn num_events(&self) -> LadduDataResult<Option<u64>> {
        Ok(Some(open_tree(&self.path, &self.tree)?.entries() as u64))
    }
    fn batches(&self, plan: ReadPlan) -> LadduDataResult<EventBatchIter> {
        batches(self.schema()?, self.read()?, plan.chunk_size)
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

/// Pawian text sink.
pub struct PawianSink {
    path: PathBuf,
    final_state_names: Vec<String>,
    weights: bool,
    polarization: bool,
    order: PawianOrder,
    unit: PawianUnit,
    writing: Option<PawianWrite>,
    indices: Vec<usize>,
    polarization_indices: Option<[usize; 2]>,
}

struct PawianWrite {
    writer: BufWriter<File>,
    temporary: TempPath,
    schema: Arc<Schema>,
}

impl PawianSink {
    /// Construct a text sink with a particle count or ordered final-state names.
    pub fn new(path: impl Into<PathBuf>, final_state: impl Into<FinalStateSpec>) -> Self {
        let final_state_names = final_state.into().names();
        Self {
            path: path.into(),
            final_state_names,
            weights: false,
            polarization: false,
            order: PawianOrder::default(),
            unit: PawianUnit::default(),
            writing: None,
            indices: vec![],
            polarization_indices: None,
        }
    }
    /// Write one leading weight per event.
    pub fn with_weights(mut self, enabled: bool) -> Self {
        self.weights = enabled;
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
        for event in batch.iter() {
            if self.weights {
                writeln!(writer, "{}", event.weight()).map_err(sink_error)?;
            }
            if let Some([fraction_index, angle_index]) = self.polarization_indices {
                let fraction = event.scalar(fraction_index);
                let angle = event.scalar(angle_index);
                if !fraction.is_finite() || !(0.0..=1.0).contains(&fraction) || !angle.is_finite() {
                    return Err(sink_error("invalid polarization value"));
                }
                writeln!(writer, "{fraction} {angle}").map_err(sink_error)?;
            }
            for &index in &self.indices {
                let v = event.p4(index);
                let s = match self.unit {
                    PawianUnit::GeV => 1.0,
                    PawianUnit::MeV => 1000.0,
                };
                let q = match self.order {
                    PawianOrder::PxPyPzE => [v.px(), v.py(), v.pz(), v.e()],
                    PawianOrder::EPxPyPz => v.components(),
                };
                writeln!(
                    writer,
                    "{} {} {} {}",
                    q[0] * s,
                    q[1] * s,
                    q[2] * s,
                    q[3] * s
                )
                .map_err(sink_error)?;
            }
        }
        Ok(())
    }
}

impl EventSink for PawianSink {
    fn begin(&mut self, schema: Arc<Schema>, _plan: WritePlan) -> LadduDataResult<()> {
        if self.writing.is_some() {
            return Err(sink_error("Pawian sink has already begun"));
        }
        self.indices = self
            .final_state_names
            .iter()
            .map(|name| {
                schema
                    .p4_index(name)
                    .ok_or_else(|| sink_error(format!("missing four-vector {name}")))
            })
            .collect::<LadduDataResult<_>>()?;
        self.polarization_indices = if self.polarization {
            Some(
                ["polarization_fraction", "polarization_angle"]
                    .map(|name| {
                        schema
                            .scalar_index(name)
                            .ok_or_else(|| sink_error(format!("missing scalar {name}")))
                    })
                    .into_iter()
                    .collect::<LadduDataResult<Vec<_>>>()?
                    .try_into()
                    .unwrap(),
            )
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
    tree: String,
    final_state_names: Vec<String>,
    prefix: String,
    weight_branch: String,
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
    /// Construct a sink with a particle count or ordered final-state names.
    pub fn new(path: impl Into<PathBuf>, final_state: impl Into<FinalStateSpec>) -> Self {
        let final_state_names = final_state.into().names();
        Self {
            path: path.into(),
            tree: "nt".into(),
            final_state_names,
            prefix: String::new(),
            weight_branch: "weight".into(),
            writing: None,
        }
    }
    /// Select the output tree name.
    pub fn with_tree(mut self, tree: impl Into<String>) -> Self {
        self.tree = tree.into();
        self
    }
    /// Prefix momentum branch names.
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }
    /// Select the weight branch name.
    pub fn with_weight_branch(mut self, name: impl Into<String>) -> Self {
        self.weight_branch = name.into();
        self
    }
}

impl EventSink for FsRootSink {
    fn begin(&mut self, schema: Arc<Schema>, _plan: WritePlan) -> LadduDataResult<()> {
        if self.writing.is_some() {
            return Err(sink_error("FSRoot sink has already begun"));
        }
        if self.final_state_names.is_empty() {
            return Err(sink_error(
                "FSRoot requires at least one final-state vector",
            ));
        }
        let indices = std::iter::once("beam")
            .chain(self.final_state_names.iter().map(String::as_str))
            .map(|name| {
                schema
                    .p4_index(name)
                    .ok_or_else(|| sink_error(format!("missing four-vector {name}")))
            })
            .collect::<LadduDataResult<Vec<_>>>()?;
        let temporary = stage_output(&self.path, ".gluex-fsroot-")
            .map_err(sink_error)?
            .into_temp_path();
        let (batches, incoming) = mpsc::sync_channel(0);
        let (tree, prefix, weight_branch) = (
            self.tree.clone(),
            self.prefix.clone(),
            self.weight_branch.clone(),
        );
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
            "PB".to_owned()
        } else {
            format!("P{part}")
        };
        for (component, field) in ["En", "Px", "Py", "Pz"].into_iter().enumerate() {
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
            &mut PawianSink::new(&path, vec!["final_1".into(), "final_2".into()])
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
        example()?.write_to(&mut FsRootSink::new(
            &path,
            vec!["final_1".into(), "final_2".into()],
        ))?;
        let source = FsRootSource::new(&path, vec!["final_1".into(), "final_2".into()]);
        let batch = source.batches(ReadPlan::default())?.next().unwrap()?;
        let event = batch.iter().next().unwrap();
        assert!((event.p4(0).e() - 5.0).abs() < 1e-10);
        assert!((event.weight() - 1.5).abs() < 1e-10);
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
        let mut sink = FsRootSink::new(&path, 1);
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
        let values: Vec<_> = (1..8197).map(f64::from).collect();
        let negatives: Vec<_> = values.iter().map(|value| -value).collect();
        assert_eq!(branch_f64(&tree, "PxP1")?, values);
        assert_eq!(branch_f64(&tree, "PyP1")?, negatives);
        assert_eq!(branch_f64(&tree, "weight")?, negatives);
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
        let mut sink = FsRootSink::new(&path, 2).with_tree("invalid/tree");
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
        let source = AmpToolsSource::new(&path, 2).with_pol_in_beam(true);
        let batch = source.batches(ReadPlan::default())?.next().unwrap()?;
        let event = batch.iter().next().unwrap();
        assert!((event.scalar(0) - 0.4).abs() < 1e-6);
        assert_eq!(event.p4(0).px(), 0.0);
        assert!((event.weight() - 1.5).abs() < 1e-6);
        Ok(())
    }
}
