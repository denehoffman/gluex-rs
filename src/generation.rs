use std::{
    collections::HashMap,
    fs::File,
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::{
    core::{Particle as GlueXParticle, RunNumber},
    io::{sink_error, stage_output},
};
use fastrand::Rng;
use hddm::{HddmWrite, HddmWriter};
use laddu::{
    LadduDataError,
    data::{Name, RealVec4, io::EventSink},
    physics::{
        channel::{Channel, EdgeHandle},
        vectors::RealVec3,
    },
    prelude::{
        EnvelopeMode, EnvelopeOverflow, EventBatch, GenerationReport, LadduDataResult,
        MemoryBudget, Schema, UnweightedConfig, WritePlan,
    },
};
use tempfile::{NamedTempFile, TempPath};
use thiserror::Error;

use crate::generation::hddm_s::{
    Beam, Hddm, Momentum, Origin, PhysicsEvent, Product, Properties, Random, Reaction, Target,
    Vertex,
};

/// Strict standalone-generation configuration and validation.
pub mod config;
pub(crate) mod hddm_s;
mod run_plan;
pub mod species;
pub use run_plan::{
    GeneratedRun, RunAllocation, RunPlan, RunPlanEntry, RunPlanError, RunPlanOptions,
};

/// Runtime options for standalone Monte Carlo generation.
#[derive(Clone, Debug)]
pub struct GenerationRunOptions {
    /// Number of accepted events to generate.
    pub events: usize,
    /// Run number stored in the HDDM output.
    pub run_number: RunNumber,
    /// Deterministic generation and HDDM seed.
    pub seed: u64,
    /// First event number stored in the HDDM output.
    pub first_event_number: i32,
    /// Optional generation memory cap in bytes.
    pub memory: Option<u64>,
    /// Optional production proposal limit.
    pub max_proposals: Option<usize>,
    /// Optional manual maximum target weight, overriding the manifest.
    pub max_weight: Option<f64>,
    /// Optional pilot proposal count, overriding the manifest.
    pub pilot_proposals: Option<usize>,
    /// Optional rejection-envelope safety factor, overriding the manifest.
    pub safety_scale: Option<f64>,
    /// Whether an existing output file may be replaced.
    pub force: bool,
}

/// Run standalone Monte Carlo generation from an in-memory configuration.
///
/// The HDDM output is written transactionally, so a failed run does not leave
/// a partial destination file behind.
///
/// # Errors
///
/// Returns an error when the configuration is invalid, generation fails, or
/// the output cannot be written.
pub fn generate(
    config: &config::GenerationConfig,
    output: impl AsRef<Path>,
    options: &GenerationRunOptions,
) -> Result<GenerationReport, Box<dyn std::error::Error + Send + Sync>> {
    let output = output.as_ref();
    check_output_path(output, options.force)?;
    let channel = config.to_channel()?;
    config::validate_hddm_species(&channel)?;
    config.validate_execution()?;
    let hddm_config = GlueXHddmConfig::new(&channel)?
        .with_run_number(options.run_number)
        .with_event_number(options.first_event_number)
        .with_random_seed(options.seed);
    let generator = config.to_generator()?;
    let evaluator = config.model_evaluator()?;
    let mut generation = UnweightedConfig::new(options.events);
    generation.seed = options.seed;
    generation.max_proposals = options.max_proposals;
    let max_weight = options.max_weight.or(config.generation.max_weight);
    let safety_scale = options
        .safety_scale
        .unwrap_or(config.generation.safety_scale);
    if let Some(max_weight) = max_weight {
        generation.envelope = EnvelopeMode::Strict { max_weight };
        generation.envelope_overflow = EnvelopeOverflow::Grow {
            safety_factor: safety_scale,
        };
    } else if evaluator.is_some() {
        generation.envelope = EnvelopeMode::Pilot {
            proposals: options
                .pilot_proposals
                .unwrap_or(config.generation.pilot_proposals),
            safety_factor: safety_scale,
        };
        generation.envelope_overflow = EnvelopeOverflow::Grow {
            safety_factor: safety_scale,
        };
    } else {
        generation.envelope = EnvelopeMode::ProvenPhaseSpace;
        generation.envelope_overflow = EnvelopeOverflow::Error;
    }
    if let Some(bytes) = options.memory {
        generation.memory = MemoryBudget::Bytes(bytes);
    }
    let parent = output.parent().unwrap_or_else(|| Path::new("."));
    let temporary = tempfile::Builder::new()
        .prefix(".gluex-gen-")
        .suffix(".hddm.tmp")
        .tempfile_in(parent)?;
    let mut sink = HddmSink::with_staging(output, hddm_config, temporary, options.force);
    Ok(generator.generate_unweighted_to(generation, evaluator.as_ref(), &mut sink)?)
}

fn check_output_path(path: &Path, force: bool) -> std::io::Result<()> {
    use std::io::{Error, ErrorKind};
    match std::fs::symlink_metadata(path) {
        Ok(_) if !force => Err(Error::new(
            ErrorKind::AlreadyExists,
            format!(
                "{} already exists; enable replacement to overwrite it",
                path.display()
            ),
        )),
        Ok(entry) if entry.is_dir() => Err(Error::new(
            ErrorKind::IsADirectory,
            format!("{} is a directory", path.display()),
        )),
        Ok(_) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// A result type for `GlueX` Monte Carlo generators.
pub type GlueXGenerationResult<T> = Result<T, GlueXGenerationError>;

/// An error type for `GlueX` Monte Carlo generators.
#[derive(Debug, Error)]
pub enum GlueXGenerationError {
    /// A catch-all error variant.
    #[error("{0}")]
    Custom(String),
}

/// Configuration for a `GlueX` HDDM sink.
#[derive(Clone, Debug)]
pub struct GlueXHddmConfig {
    beam_label: Name,
    target_label: Name,
    particles: HashMap<Name, GlueXParticle>,
    run_number: RunNumber,
    first_event_number: i32,
    random_seed: u64,
    vertex: RealVec3,
}

/// Adds `GlueX` labeling information to channel [`EdgeHandle`] values.
pub trait GlueXIdExt {
    /// Set the "gluex" namespaced [`ExternalId`](`laddu::physics::quantum::ExternalId`) to "beam".
    ///
    /// # Errors
    ///
    /// Returns an error when the selected edge has no particle properties.
    fn set_beam_id(&mut self) -> GlueXGenerationResult<&mut Self>;
    /// Set the "gluex" namespaced [`ExternalId`](`laddu::physics::quantum::ExternalId`) to "target".
    ///
    /// # Errors
    ///
    /// Returns an error when the selected edge has no particle properties.
    fn set_target_id(&mut self) -> GlueXGenerationResult<&mut Self>;
}

impl GlueXIdExt for EdgeHandle<'_> {
    fn set_beam_id(&mut self) -> GlueXGenerationResult<&mut Self> {
        let properties = self
            .edge_mut()
            .properties()
            .ok_or_else(|| {
                GlueXGenerationError::Custom("Selected edge has no properties".to_string())
            })?
            .clone();
        Ok(self.properties(&properties.with_id("gluex", "beam")))
    }

    fn set_target_id(&mut self) -> GlueXGenerationResult<&mut Self> {
        let properties = self
            .edge_mut()
            .properties()
            .ok_or_else(|| {
                GlueXGenerationError::Custom("Selected edge has no properties".to_string())
            })?
            .clone();
        Ok(self.properties(&properties.with_id("gluex", "target")))
    }
}

impl GlueXHddmConfig {
    /// Construct a new configuration for a `GlueX` HDDM sink from a [`Channel`].
    ///
    /// # Errors
    ///
    /// Returns an error when the channel has no edges labeled as the `GlueX`
    /// beam and target.
    pub fn new(channel: &Channel) -> GlueXGenerationResult<Self> {
        let beam_label = Self::get_beam_name(channel)?;
        let target_label = Self::get_target_name(channel)?;
        let particles = channel
            .edges()
            .filter_map(|edge| {
                edge.properties()
                    .map(|properties| (Arc::from(edge.name()), properties.clone().into()))
            })
            .collect();
        Self::from_particles(beam_label, target_label, particles)
    }

    /// Construct a configuration from explicit particle-column metadata.
    ///
    /// This lower-level constructor is useful at foreign-function boundaries
    /// where a laddu [`Channel`] cannot be shared as a native Rust value.
    ///
    /// # Errors
    ///
    /// Returns an error when either initial-state label is absent from
    /// `particles`.
    pub fn from_particles(
        beam_label: impl Into<Name>,
        target_label: impl Into<Name>,
        particles: HashMap<Name, GlueXParticle>,
    ) -> GlueXGenerationResult<Self> {
        let beam_label = beam_label.into();
        let target_label = target_label.into();
        if !particles.contains_key(&beam_label) {
            return Err(GlueXGenerationError::Custom(format!(
                "beam particle column {beam_label:?} is not configured"
            )));
        }
        if !particles.contains_key(&target_label) {
            return Err(GlueXGenerationError::Custom(format!(
                "target particle column {target_label:?} is not configured"
            )));
        }
        Ok(Self {
            beam_label,
            target_label,
            particles,
            run_number: 0,
            first_event_number: 0,
            random_seed: 0,
            vertex: RealVec3::zero(),
        })
    }
    /// Set the configuration's run number.
    #[must_use]
    pub const fn with_run_number(mut self, run_number: RunNumber) -> Self {
        self.run_number = run_number;
        self
    }
    /// Set the initial event number.
    #[must_use]
    pub const fn with_event_number(mut self, first_event_number: i32) -> Self {
        self.first_event_number = first_event_number;
        self
    }
    /// Set the seed used for generating randoms.
    #[must_use]
    pub const fn with_random_seed(mut self, random_seed: u64) -> Self {
        self.random_seed = random_seed;
        self
    }
    /// Set the initial vertex position.
    ///
    /// # Note
    ///
    /// If you do not set this manually, it will default to `(0, 0, 0)`.
    /// This is interpreted by `GlueX`'s Monte Carlo pipeline as an indication
    /// that we want Geant to automatially determine the initial vertex.
    #[must_use]
    pub const fn with_vertex(mut self, vertex: RealVec3) -> Self {
        self.vertex = vertex;
        self
    }
    /// Name of the beam four-vector column.
    #[must_use]
    pub fn beam_label(&self) -> &str {
        &self.beam_label
    }
    /// Name of the target four-vector column.
    #[must_use]
    pub fn target_label(&self) -> &str {
        &self.target_label
    }
    fn get_beam_name(channel: &Channel) -> GlueXGenerationResult<Name> {
        for edge in channel.initial_edges() {
            if let Some(properties) = edge.properties()
                && let Some(id) = properties.id("gluex")
                && id.label_value() == Some("beam")
            {
                return Ok(Arc::from(edge.name()));
            }
        }
        Err(GlueXGenerationError::Custom(
            "Could not find any edge with id \"gluex\" -> \"beam\"".to_string(),
        ))
    }
    fn get_target_name(channel: &Channel) -> GlueXGenerationResult<Name> {
        for edge in channel.initial_edges() {
            if let Some(properties) = edge.properties()
                && let Some(id) = properties.id("gluex")
                && id.label_value() == Some("target")
            {
                return Ok(Arc::from(edge.name()));
            }
        }
        Err(GlueXGenerationError::Custom(
            "Could not find any edge with id \"gluex\" -> \"target\"".to_string(),
        ))
    }
}

/// A sink for writing `GlueX` HDDM files.
pub struct HddmSink {
    path: PathBuf,
    replace: bool,
    config: GlueXHddmConfig,
    beam: (usize, GlueXParticle),
    target: (usize, GlueXParticle),
    final_state: Vec<(usize, GlueXParticle)>,
    staging: Option<NamedTempFile>,
    writing: Option<HddmOutput>,
    next_event_number: i32,
    rng: Rng,
}

struct HddmOutput {
    writer: HddmWriter<BufWriter<File>>,
    temporary: TempPath,
    schema: Arc<Schema>,
}

impl HddmSink {
    /// Create a new HDDM sink from a path and [`GlueXHddmConfig`].
    ///
    /// # Errors
    ///
    /// Returns an error when a staging file cannot be created beside the output.
    pub fn new(path: impl AsRef<Path>, config: GlueXHddmConfig) -> LadduDataResult<Self> {
        let path = path.as_ref();
        let staging = stage_output(path, ".gluex-hddm-").map_err(sink_error)?;
        Ok(Self::with_staging(path, config, staging, true))
    }

    fn with_staging(
        path: &Path,
        config: GlueXHddmConfig,
        staging: NamedTempFile,
        replace: bool,
    ) -> Self {
        Self {
            path: path.to_path_buf(),
            replace,
            beam: (0, GlueXParticle::default()),
            target: (1, GlueXParticle::default()),
            final_state: Vec::new(),
            staging: Some(staging),
            writing: None,
            next_event_number: config.first_event_number,
            rng: Rng::with_seed(config.random_seed),
            config,
        }
    }

    #[allow(clippy::cast_possible_truncation)]
    fn write_events(&mut self, batch: &EventBatch) -> LadduDataResult<()> {
        let writing = self
            .writing
            .as_mut()
            .ok_or_else(|| sink_error("HDDM sink has not begun"))?;
        if writing.schema.as_ref() != batch.schema().as_ref() {
            return Err(sink_error("HDDM batch schema differs from the sink schema"));
        }
        let run_no = i32::try_from(self.config.run_number).map_err(|_| {
            LadduDataError::Sink(format!(
                "run number {} does not fit in the HDDM i32 field",
                self.config.run_number
            ))
        })?;
        for event in batch.iter() {
            let products = self
                .final_state
                .iter()
                .map(|(column, particle)| {
                    let id = i32::try_from(*column).map_err(|_| {
                        LadduDataError::Sink(format!(
                            "particle column index {column} does not fit in the HDDM i32 field"
                        ))
                    })?;
                    let pdgtype = i32::try_from(particle.to_pdg()).map_err(|_| {
                        LadduDataError::Sink(format!(
                            "PDG identifier {} does not fit in the HDDM i32 field",
                            particle.to_pdg()
                        ))
                    })?;
                    Ok(Product {
                        decay_vertex: 0,
                        id,
                        mech: 0,
                        parentid: 0,
                        pdgtype,
                        type_: particle.into(),
                        momentum: Some(momentum(event.p4(*column))),
                        polarization: None,
                        properties: Some(properties(*particle)),
                    })
                })
                .collect::<LadduDataResult<Vec<_>>>()?;
            let record = Hddm {
                geometry: None,
                physics_event: Some(vec![PhysicsEvent {
                    event_no: self.next_event_number,
                    run_no,
                    data_version_string: None,
                    ccdb_context: None,
                    reaction: Some(vec![Reaction {
                        type_: 0,
                        weight: event.weight() as f32,
                        beam: Some(Beam {
                            type_: self.beam.1.into(),
                            momentum: Some(momentum(event.p4(self.beam.0))),
                            polarization: None,
                            properties: Some(properties(self.beam.1)),
                        }),
                        target: Some(Target {
                            type_: self.target.1.into(),
                            momentum: Some(momentum(event.p4(self.target.0))),
                            polarization: None,
                            properties: Some(properties(self.target.1)),
                        }),
                        vertex: Some(vec![Vertex {
                            product: Some(products),
                            origin: Some(Origin {
                                t: 0.0,
                                vx: self.config.vertex.x as f32,
                                vy: self.config.vertex.y as f32,
                                vz: self.config.vertex.z as f32,
                            }),
                        }]),
                        random: Some(Random {
                            seed1: self.rng.i32(0..),
                            seed2: self.rng.i32(0..),
                            seed3: self.rng.i32(0..),
                            seed4: self.rng.i32(0..),
                        }),
                        user_data: None,
                    }]),
                    hit_view: None,
                    recon_view: None,
                }]),
            };
            record.write_hddm(&mut writing.writer).map_err(sink_error)?;
            self.next_event_number = self.next_event_number.checked_add(1).ok_or_else(|| {
                LadduDataError::Sink("HDDM event number overflowed i32".to_string())
            })?;
        }
        Ok(())
    }
}

impl EventSink for HddmSink {
    fn begin(&mut self, schema: Arc<Schema>, _plan: WritePlan) -> LadduDataResult<()> {
        if self.writing.is_some() {
            return Err(sink_error("HDDM sink has already begun"));
        }
        let staging = self.staging.take();
        let p4_names = schema.p4s();
        if !p4_names.contains(&self.config.beam_label) {
            return Err(LadduDataError::Schema(format!(
                "No particle labeled \"{}\" was found in the generator schema!",
                self.config.beam_label
            )));
        }
        if !p4_names.contains(&self.config.target_label) {
            return Err(LadduDataError::Schema(format!(
                "No particle labeled \"{}\" was found in the generator schema!",
                self.config.target_label
            )));
        }
        self.final_state.clear();
        for (i, p4_name) in p4_names.iter().enumerate() {
            let properties = self.config.particles.get(p4_name).copied().ok_or_else(|| {
                LadduDataError::Schema(format!(
                    "No GlueX particle mapping was configured for {p4_name:?}"
                ))
            })?;
            let index_particle = (i, properties);
            if *p4_name == self.config.beam_label {
                self.beam = index_particle;
            } else if *p4_name == self.config.target_label {
                self.target = index_particle;
            } else {
                self.final_state.push(index_particle);
            }
        }
        let staging = staging.map_or_else(
            || stage_output(&self.path, ".gluex-hddm-").map_err(sink_error),
            Ok,
        )?;
        let (file, temporary) = staging.into_parts();
        let mut file = BufWriter::new(file);
        // HDDM streams begin with the model element, without the XML declaration.
        let model = hddm_s::MODEL.trim_start();
        let header = model
            .strip_prefix("<?xml")
            .and_then(|xml| xml.split_once("?>"))
            .map_or(model, |(_, header)| header.trim_start());
        file.write_all(header.as_bytes()).map_err(sink_error)?;
        self.next_event_number = self.config.first_event_number;
        self.rng = Rng::with_seed(self.config.random_seed);
        self.writing = Some(HddmOutput {
            writer: HddmWriter::new(file),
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
        let HddmOutput {
            mut writer,
            temporary,
            ..
        } = self
            .writing
            .take()
            .ok_or_else(|| sink_error("HDDM sink has not begun"))?;
        let flushed = writer.flush();
        drop(writer);
        flushed.map_err(sink_error)?;
        if self.replace {
            temporary.persist(&self.path)
        } else {
            temporary.persist_noclobber(&self.path)
        }
        .map_err(|error| sink_error(error.error))
    }

    fn abort(&mut self) -> LadduDataResult<()> {
        self.staging.take();
        self.writing.take();
        Ok(())
    }
}

#[allow(clippy::cast_possible_truncation)]
fn properties(particle: GlueXParticle) -> Properties {
    Properties {
        charge: i32::try_from(particle.charge_number())
            .expect("GlueX particle charges always fit in i32"),
        mass: particle.particle_mass() as f32,
    }
}

#[allow(clippy::cast_possible_truncation)]
fn momentum(p4: RealVec4) -> Momentum {
    Momentum {
        e: p4.e() as f32,
        px: p4.px() as f32,
        py: p4.py() as f32,
        pz: p4.pz() as f32,
        momentum_double: None,
    }
}
