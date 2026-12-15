use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    vec,
};

use itertools::Either;
use laddu::data::schema::SchemaColumnNames;
use numpy::{IntoPyArray, ndarray::Array2};
use pyo3::{exceptions::PyTypeError, prelude::*, types::PyDict};

use super::{
    channels::channels::PyReaction,
    io::io::DatasetResult,
    root_tree::{Entry, RootTree, TreeScan, invalid, lorentz_vector},
    thrown_tree::has_thrown_kinematics,
};
use crate::channels::Reaction;

const RUN: &str = "RunNumber";
const EVENT: &str = "EventNumber";
const COMBOS: &str = "NumCombos";
const BEAM_INDEX: &str = "ComboBeam__BeamIndex";
const BEAMS: &str = "NumBeam";
const CHI2: &str = "ChiSq_KinFit";
const NDF: &str = "NDF_KinFit";
const RF: &str = "RFTime_Measured";
const BEAM_X4: &str = "Beam__X4_Measured";
const BEAM_P4: &str = "Beam__P4_Measured";
const FITTED_BEAM: &str = "ComboBeam__P4_KinFit";
const IDS: [(&str, &str); 5] = [
    ("run_number", "uint32"),
    ("event_number", "uint64"),
    ("source_entry", "uint64"),
    ("combo_index", "uint32"),
    ("beam_index", "uint32"),
];
const GENERATED_SOURCE_ENTRY: &str = "generated_source_entry";

// All three branch types support the same explicit, optional combination index.
macro_rules! analysis_branch {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[pyclass(module = "gluex.io", frozen, from_py_object)]
        #[derive(Clone)]
        pub(crate) struct $name {
            #[pyo3(get)]
            branch: String,
            #[pyo3(get)]
            index_branch: Option<String>,
        }

        #[pymethods]
        impl $name {
            #[new]
            #[pyo3(signature = (branch, *, index_branch = None))]
            fn new(branch: String, index_branch: Option<String>) -> Self {
                Self { branch, index_branch }
            }

            fn __repr__(&self) -> String {
                format!(
                    "{}(branch={:?}, index_branch={:?})",
                    stringify!($name), self.branch, self.index_branch
                )
            }
        }
    };
}

analysis_branch! {
    /// A four-momentum branch, optionally reached through a per-combination index branch.
    AnalysisTreeP4
}

analysis_branch! {
    /// A space-time position, optionally reached through a per-combination index branch.
    ///
    /// Projecting a slot named `vertex` yields `vertex_t`, `vertex_x`, `vertex_y` and
    /// `vertex_z` scalar columns in the original tree units.
    AnalysisTreeX4
}

analysis_branch! {
    /// A numeric branch, optionally reached through a per-combination index branch.
    ///
    /// Use `AnalysisTreeScalar("ChargedHypo__dEdx_CDC", index_branch="Proton__ChargedIndex")`
    /// for a shared proton measurement. A plain branch name in `scalars` reads one
    /// value per combination.
    AnalysisTreeScalar
}

#[derive(Clone, FromPyObject, IntoPyObject)]
enum ScalarSource {
    #[pyo3(transparent)]
    Direct(String),
    #[pyo3(transparent)]
    Field(AnalysisTreeScalar),
}

/// Available kinematics for a particle slot in an Analysis Tree.
#[pyclass(module = "gluex.io", frozen, skip_from_py_object)]
#[derive(Clone)]
pub(crate) struct AnalysisTreeParticle {
    #[pyo3(get)]
    name: String,
    measured: Option<AnalysisTreeP4>,
    fitted: Option<AnalysisTreeP4>,
    measured_x4: Option<AnalysisTreeX4>,
    fitted_x4: Option<AnalysisTreeX4>,
    x4: Option<AnalysisTreeX4>,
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

    #[getter]
    fn has_measured_x4(&self) -> bool {
        self.measured_x4.is_some()
    }

    #[getter]
    fn has_fitted_x4(&self) -> bool {
        self.fitted_x4.is_some()
    }

    #[getter]
    fn has_x4(&self) -> bool {
        self.x4.is_some()
    }

    /// Measured position, including the index for shared beam, charged or neutral hypotheses.
    #[getter]
    fn measured_x4(&self) -> PyResult<AnalysisTreeX4> {
        self.measured_x4
            .clone()
            .ok_or_else(|| invalid(format!("no measured position for {}", self.name)))
    }

    /// Position from the kinematic fit for this combination.
    #[getter]
    fn fitted_x4(&self) -> PyResult<AnalysisTreeX4> {
        self.fitted_x4
            .clone()
            .ok_or_else(|| invalid(format!("no fitted position for {}", self.name)))
    }

    /// The particle's unqualified `__X4` branch, such as a decay vertex.
    #[getter]
    fn x4(&self) -> PyResult<AnalysisTreeX4> {
        self.x4
            .clone()
            .ok_or_else(|| invalid(format!("no {}__X4 position branch", self.name)))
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
    BeamEnergy,
}

impl AnalysisTreeStandardField {
    const ALL: [Self; 7] = [
        Self::FitChi2,
        Self::FitNdf,
        Self::RfTime,
        Self::BeamTime,
        Self::BeamPosition,
        Self::TargetCenterZ,
        Self::BeamEnergy,
    ];

    fn branch(self) -> Option<&'static str> {
        match self {
            Self::FitChi2 => Some(CHI2),
            Self::FitNdf => Some(NDF),
            Self::RfTime => Some(RF),
            Self::BeamTime | Self::BeamPosition => Some(BEAM_X4),
            Self::TargetCenterZ => None,
            Self::BeamEnergy => Some(BEAM_P4),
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
            Self::BeamEnergy => &["beam_energy_measured"],
        }
    }
}

/// Four-vector source for a reaction-derived Analysis Tree schema.
#[pyclass(module = "gluex.io", frozen, eq, from_py_object)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AnalysisTreeKinematics {
    Fitted,
    Measured,
}

#[derive(Clone)]
struct ReactionProjection {
    reaction: Reaction,
    kinematics: AnalysisTreeKinematics,
}

/// Explicit output projection for an Analysis Tree.
///
/// Use `inspect_tree` to find particle slots and their measured and fitted four-vectors.
/// Standard fields default to the available fit diagnostics, RF timing, and measured beam
/// position and time. Target-center Z is included when the tree records it.
/// Use `x4s` for positions and `scalars` for numeric values. Scalar sources can be
/// a branch name per combination or an `AnalysisTreeScalar` with a shared index.
/// Both work with explicit momenta and reaction-derived schemas.
#[pyclass(module = "gluex.io", frozen, skip_from_py_object)]
#[derive(Clone)]
pub(crate) struct AnalysisTreeSchema {
    p4s: Vec<(String, AnalysisTreeP4)>,
    #[pyo3(get)]
    x4s: BTreeMap<String, AnalysisTreeX4>,
    #[pyo3(get)]
    scalars: BTreeMap<String, ScalarSource>,
    #[pyo3(get)]
    standard_fields: Vec<AnalysisTreeStandardField>,
    reaction: Option<ReactionProjection>,
}

#[pymethods]
impl AnalysisTreeSchema {
    /// Supply explicit p4s or a ReactionFilter reaction with an inspected tree.
    /// Reaction-based schemas use fitted four-vectors by default.
    #[new]
    #[pyo3(signature = (
        p4s: "dict[str, AnalysisTreeP4] | None" = None,
        *,
        reaction=None,
        tree=None,
        kinematics=None,
        standard_fields=None,
        x4s=None,
        scalars: "dict[str, str | AnalysisTreeScalar] | None" = None
    ))]
    fn new(
        p4s: Option<&Bound<'_, PyDict>>,
        reaction: Option<&PyReaction>,
        tree: Option<&AnalysisTreeInspection>,
        kinematics: Option<AnalysisTreeKinematics>,
        standard_fields: Option<Vec<AnalysisTreeStandardField>>,
        x4s: Option<BTreeMap<String, AnalysisTreeX4>>,
        scalars: Option<BTreeMap<String, ScalarSource>>,
    ) -> PyResult<Self> {
        let (p4s, reaction) = match (p4s, reaction, tree, kinematics) {
            (Some(p4s), None, None, None) => (explicit_p4s(p4s)?, None),
            (None, Some(reaction), Some(tree), kinematics) => {
                let projection = ReactionProjection {
                    reaction: reaction.0.clone(),
                    kinematics: kinematics.unwrap_or(AnalysisTreeKinematics::Fitted),
                };
                let p4s = projection.p4s(&tree.reaction_metadata, &tree.branches, &tree.context)?;
                (p4s, Some(projection))
            }
            (Some(_), None, _, _) => {
                return Err(PyTypeError::new_err("tree and kinematics require reaction"));
            }
            (None, Some(_), None, _) => {
                return Err(PyTypeError::new_err(
                    "a reaction requires an inspected tree",
                ));
            }
            _ => {
                return Err(PyTypeError::new_err(
                    "supply exactly one of p4s or reaction",
                ));
            }
        };
        let x4s = x4s.unwrap_or_default();
        let scalars = scalars.unwrap_or_default();
        validate_scalar_names(&p4s, extra_names(&x4s, &scalars))?;
        Ok(Self {
            p4s,
            x4s,
            scalars,
            standard_fields: unique_standard_fields(standard_fields),
            reaction,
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

fn extra_names(
    x4s: &BTreeMap<String, AnalysisTreeX4>,
    scalars: &BTreeMap<String, ScalarSource>,
) -> Vec<String> {
    x4s.keys()
        .flat_map(|name| ["t", "x", "y", "z"].map(|axis| format!("{name}_{axis}")))
        .chain(scalars.keys().cloned())
        .collect()
}

fn validate_scalar_names(p4s: &[(String, AnalysisTreeP4)], names: Vec<String>) -> PyResult<()> {
    let columns = SchemaColumnNames::default();
    let momenta: BTreeSet<_> = p4s.iter().map(|(name, _)| name.as_str()).collect();
    let mut scalars = BTreeSet::new();
    for name in &names {
        if name == GENERATED_SOURCE_ENTRY
            || name == columns.weight_column.as_ref()
            || reserved(name)
            || momenta.contains(name.as_str())
            || !scalars.insert(name.as_str())
        {
            return Err(invalid(format!(
                "reserved or duplicate Analysis Tree output {name:?}"
            )));
        }
    }
    // laddu infers four-momenta from complete component sets on Parquet readback.
    let suffixes = &columns.p4_suffixes;
    for name in &scalars {
        if let Some((prefix, component)) = suffixes.component(name) {
            if momenta.contains(prefix) {
                return Err(invalid(format!(
                    "scalar {name:?} would overwrite a component of four-momentum {prefix:?}"
                )));
            }
            if component == 0 {
                let group = suffixes.physical_p4_names(prefix);
                if group.iter().all(|key| scalars.contains(key.as_str())) {
                    return Err(invalid(format!(
                        "scalar columns {group:?} would be read as four-momentum {prefix:?}"
                    )));
                }
            }
        }
    }
    Ok(())
}

fn reserved(name: &str) -> bool {
    IDS.iter().any(|(id, _)| *id == name)
        || name == "kinfit_ndf"
        || AnalysisTreeStandardField::ALL
            .iter()
            .any(|field| field.scalar_names().contains(&name))
}

fn explicit_p4s(p4s: &Bound<'_, PyDict>) -> PyResult<Vec<(String, AnalysisTreeP4)>> {
    let mut fields = Vec::with_capacity(p4s.len());
    for (name, field) in p4s.iter() {
        let name: String = name.extract()?;
        let field = field.extract::<PyRef<'_, AnalysisTreeP4>>()?;
        if reserved(&name) {
            return Err(invalid(format!(
                "{name:?} is a reserved Analysis Tree output name"
            )));
        }
        fields.push((name, field.clone()));
    }
    Ok(fields)
}

fn unique_standard_fields(
    fields: Option<Vec<AnalysisTreeStandardField>>,
) -> Vec<AnalysisTreeStandardField> {
    let mut unique = Vec::new();
    for field in fields.unwrap_or_else(|| AnalysisTreeStandardField::ALL.to_vec()) {
        if !unique.contains(&field) {
            unique.push(field);
        }
    }
    unique
}

/// Read-only tree description returned by `gluex.io.inspect_tree(path)`.
///
/// Inspect the available branches and particle slots, then pass this object
/// as `tree=` to `AnalysisTreeSchema(reaction=..., tree=...)`. The reader
/// checks the reaction against the file again when reusing a schema.
#[pyclass(module = "gluex.io", frozen)]
pub(crate) struct AnalysisTreeInspection {
    #[pyo3(get)]
    name: String,
    #[pyo3(get)]
    tree_names: Vec<String>,
    #[pyo3(get)]
    entries: u64,
    branches: BTreeSet<String>,
    #[pyo3(get)]
    available_standard_fields: Vec<AnalysisTreeStandardField>,
    #[pyo3(get)]
    target_center_z: Option<f64>,
    /// Whether the tree supplies event-local thrown particles and their four-vectors.
    #[pyo3(get)]
    has_thrown_kinematics: bool,
    particles: BTreeMap<String, AnalysisTreeParticle>,
    reaction_metadata: ReactionMetadata,
    context: String,
}

#[pymethods]
impl AnalysisTreeInspection {
    #[getter]
    fn branches(&self) -> Vec<String> {
        self.branches.iter().cloned().collect()
    }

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

fn inspect_particle(branches: &BTreeSet<String>, name: String) -> AnalysisTreeParticle {
    let direct = |suffix: &str| {
        let branch = format!("{name}__{suffix}");
        branches.contains(&branch).then_some(branch)
    };
    let measured = |suffix: &str| {
        if let Some(branch) = direct(suffix) {
            return Some((branch, None));
        }
        for (collection, index) in [
            ("ChargedHypo", "ChargedIndex"),
            ("NeutralHypo", "NeutralIndex"),
            ("Beam", "BeamIndex"),
        ] {
            let branch = format!("{collection}__{suffix}");
            let index = format!("{name}__{index}");
            if branches.contains(&branch) && branches.contains(&index) {
                return Some((branch, Some(index)));
            }
        }
        None
    };
    AnalysisTreeParticle {
        measured: measured("P4_Measured").map(|(b, i)| AnalysisTreeP4::new(b, i)),
        fitted: direct("P4_KinFit").map(|b| AnalysisTreeP4::new(b, None)),
        measured_x4: measured("X4_Measured").map(|(b, i)| AnalysisTreeX4::new(b, i)),
        fitted_x4: direct("X4_KinFit").map(|b| AnalysisTreeX4::new(b, None)),
        x4: direct("X4").map(|b| AnalysisTreeX4::new(b, None)),
        name,
    }
}

struct ReactionMetadata {
    names: Option<BTreeMap<String, String>>,
    pids: Option<BTreeMap<String, String>>,
}

impl ReactionMetadata {
    fn read(root: &RootTree, py: Python<'_>, context: &str) -> PyResult<Self> {
        Ok(Self {
            names: root
                .user_info_string_map(py, "PositionToNameMap")
                .map_err(|error| invalid(format!("{context}: {error}")))?,
            pids: root
                .user_info_string_map(py, "PositionToPIDMap")
                .map_err(|error| invalid(format!("{context}: {error}")))?,
        })
    }
}

impl ReactionProjection {
    fn p4s(
        &self,
        metadata: &ReactionMetadata,
        branches: &BTreeSet<String>,
        context: &str,
    ) -> PyResult<Vec<(String, AnalysisTreeP4)>> {
        let fail = |message: &str| invalid(format!("{context}: {message}"));
        let (Some(names), Some(pids)) = (&metadata.names, &metadata.pids) else {
            return Err(fail(
                "reaction matching requires PositionToNameMap and PositionToPIDMap in the tree metadata. Use an explicit AnalysisTreeSchema for this tree",
            ));
        };
        let decays: BTreeSet<_> = self
            .reaction
            .steps()
            .iter()
            .filter_map(|step| step.parent())
            .collect();
        let mut tree_names = BTreeMap::new();
        let mut p4s = Vec::new();
        for slot in self.reaction.slots() {
            let name = slot.name();
            let position = match (name, slot.position()) {
                ("beam", _) => "0_-1".to_owned(),
                ("target", _) => "0_-2".to_owned(),
                (_, Some((step, product))) => format!("{step}_{product}"),
                (_, None) => continue,
            };
            let tree_name = names.get(&position).ok_or_else(|| {
                fail(&format!(
                    "slot {name:?} has no tree particle at position {position}"
                ))
            })?;
            let expected = slot.particle().map(|particle| particle.to_pdg());
            let actual = pids
                .get(&position)
                .and_then(|pid| pid.parse::<isize>().ok());
            if expected != actual || actual.is_none() {
                return Err(fail(&format!(
                    "slot {name:?} at position {position} expects PDG ID {}, found {}",
                    expected.unwrap_or_default(),
                    pids.get(&position).map_or("no PDG ID", String::as_str)
                )));
            }
            if slot.missing() != tree_name.starts_with("Missing") {
                return Err(fail(&format!(
                    "slot {name:?} at position {position} disagrees with the tree's missing-particle assignment {tree_name:?}"
                )));
            }
            tree_names.insert(name, tree_name);
            if name == "target" || slot.missing() || decays.contains(name) {
                continue;
            }
            let particle = inspect_particle(branches, tree_name.clone());
            let (kind, p4) = match self.kinematics {
                AnalysisTreeKinematics::Fitted => ("fitted", particle.fitted),
                AnalysisTreeKinematics::Measured => ("measured", particle.measured),
            };
            let p4 = p4.ok_or_else(|| {
                fail(&format!(
                    "slot {name:?} ({tree_name}) has no {kind} four-vector"
                ))
            })?;
            p4s.push((name.to_owned(), p4));
        }
        for (step_index, step) in self.reaction.steps().iter().enumerate().skip(1) {
            let parent = step.parent().expect("decay step has a parent");
            if names.get(&format!("{step_index}_-1")) != tree_names.get(parent).copied() {
                return Err(fail(&format!(
                    "decay step {step_index} does not have the tree parent for slot {parent:?}"
                )));
            }
        }
        if names.len() != tree_names.len() + decays.len() {
            return Err(fail(
                "the tree has additional particle positions beyond the reaction topology",
            ));
        }
        Ok(p4s)
    }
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
    let context = format!("{} ({})", path.display(), root.name);
    let reaction_metadata = ReactionMetadata::read(&root, py, &context)?;
    let mut names = BTreeSet::new();
    if let Some(positions) = &reaction_metadata.names {
        names.extend(positions.values().cloned());
    }
    if let Some(list) = root.user_info(py, "ParticleNameList")? {
        for item in list.try_iter()? {
            names.insert(item?.str()?.extract::<String>()?);
        }
    }
    for branch in &branches {
        if let Some((slot, suffix)) = branch.split_once("__")
            && !matches!(slot, "ChargedHypo" | "NeutralHypo" | "Beam")
            && matches!(
                suffix,
                "P4_KinFit"
                    | "P4_Measured"
                    | "X4_KinFit"
                    | "X4_Measured"
                    | "X4"
                    | "ChargedIndex"
                    | "NeutralIndex"
                    | "BeamIndex"
            )
        {
            names.insert(slot.to_owned());
        }
    }
    let particles = names
        .into_iter()
        .map(|name| (name.clone(), inspect_particle(&branches, name)))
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
        has_thrown_kinematics: has_thrown_kinematics(&branches),
        branches,
        available_standard_fields,
        target_center_z,
        particles,
        reaction_metadata,
        context,
    })
}

#[derive(Clone, Copy)]
enum ProjectionKind {
    Momentum,
    Position,
    Scalar,
}

struct Projection {
    slot: String,
    branch: String,
    index_branch: Option<String>,
    kind: ProjectionKind,
}

impl AnalysisTreeSchema {
    fn projections(&self, p4s: Vec<(String, AnalysisTreeP4)>) -> Vec<Projection> {
        let mut projections: Vec<_> = p4s
            .into_iter()
            .map(|(slot, field)| Projection {
                slot,
                branch: field.branch,
                index_branch: field.index_branch,
                kind: ProjectionKind::Momentum,
            })
            .collect();
        projections.extend(self.x4s.iter().map(|(slot, field)| Projection {
            slot: slot.clone(),
            branch: field.branch.clone(),
            index_branch: field.index_branch.clone(),
            kind: ProjectionKind::Position,
        }));
        projections.extend(self.scalars.iter().map(|(slot, source)| {
            let (branch, index_branch) = match source {
                ScalarSource::Direct(branch) => (branch.clone(), None),
                ScalarSource::Field(field) => (field.branch.clone(), field.index_branch.clone()),
            };
            Projection {
                slot: slot.clone(),
                branch,
                index_branch,
                kind: ProjectionKind::Scalar,
            }
        }));
        projections
    }
}

/// Select Analysis Tree combinations before flattening. Supply one or both
/// cuts. Each combination must pass every requested cut. The fit cut requires
/// positive NDF and 0 <= chi²/NDF < max_chi2_ndf. The fitted beam energy
/// interval is inclusive and expressed in GeV.
#[pyclass(module = "gluex.io", frozen, skip_from_py_object)]
#[derive(Clone, Copy)]
pub(crate) struct AnalysisTreeCuts {
    #[pyo3(get)]
    pub(super) max_chi2_ndf: Option<f64>,
    #[pyo3(get)]
    pub(super) fitted_beam_energy: Option<(f64, f64)>,
}

#[pymethods]
impl AnalysisTreeCuts {
    #[new]
    #[pyo3(signature = (*, max_chi2_ndf = None, fitted_beam_energy = None))]
    fn new(max_chi2_ndf: Option<f64>, fitted_beam_energy: Option<(f64, f64)>) -> PyResult<Self> {
        if max_chi2_ndf.is_none() && fitted_beam_energy.is_none() {
            return Err(invalid(
                "supply at least one of max_chi2_ndf or fitted_beam_energy, or omit cuts",
            ));
        }
        if max_chi2_ndf.is_some_and(|limit| !limit.is_finite() || limit <= 0.0) {
            return Err(invalid("max_chi2_ndf must be finite and positive"));
        }
        if let Some((low, high)) = fitted_beam_energy
            && (!low.is_finite() || !high.is_finite() || low > high)
        {
            return Err(invalid(
                "fitted_beam_energy must be a finite, ordered interval in GeV",
            ));
        }
        Ok(Self {
            max_chi2_ndf,
            fitted_beam_energy,
        })
    }
}

fn cut_branches(cuts: Option<AnalysisTreeCuts>) -> impl Iterator<Item = &'static str> {
    let fit = cuts.is_some_and(|cuts| cuts.max_chi2_ndf.is_some());
    let energy = cuts.is_some_and(|cuts| cuts.fitted_beam_energy.is_some());
    [
        fit.then_some(CHI2),
        fit.then_some(NDF),
        energy.then_some(FITTED_BEAM),
    ]
    .into_iter()
    .flatten()
}

struct Plan {
    path: PathBuf,
    name: String,
    entries: u64,
    p4_names: Vec<String>,
    scalar_names: Vec<String>,
    projections: Vec<Projection>,
    fields: Vec<AnalysisTreeStandardField>,
    need_beam_count: bool,
    target_z: Option<f64>,
    generated_entries: Option<Vec<u64>>,
    cuts: Option<AnalysisTreeCuts>,
}

impl Plan {
    fn describe<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let schema = PyDict::new(py);
        schema.set_item("p4s", &self.p4_names)?;
        schema.set_item("scalars", &self.scalar_names)?;
        let columns = PyDict::new(py);
        for (name, dtype) in IDS {
            columns.set_item(name, dtype)?;
        }
        if self.fields.contains(&AnalysisTreeStandardField::FitNdf) {
            columns.set_item("kinfit_ndf", "uint32")?;
        }
        if self.generated_entries.is_some() {
            columns.set_item(GENERATED_SOURCE_ENTRY, "uint64")?;
        }
        schema.set_item("columns", columns)?;
        Ok(schema)
    }

    // Check the declared array dimensions before reading any combinations. An
    // event can have just as many combinations as charged or neutral hypotheses.
    fn validate_counts(&self, py: Python<'_>, root: &RootTree) -> PyResult<()> {
        let check = |branch: &str, expected: &str, slot: &str| -> PyResult<()> {
            if let Some(count) = root.count_branch(py, branch)?
                && count != expected
            {
                return Err(invalid(format!(
                    "{} ({}): {slot:?} uses {branch} counted by {count}, expected {expected}",
                    self.path.display(),
                    self.name
                )));
            }
            Ok(())
        };
        check(BEAM_INDEX, COMBOS, "beam_index")?;
        for field in &self.fields {
            if let Some(branch) = field.branch() {
                let count = if matches!(branch, BEAM_X4 | BEAM_P4) {
                    BEAMS
                } else {
                    COMBOS
                };
                check(branch, count, branch)?;
            }
        }
        for branch in cut_branches(self.cuts) {
            check(branch, COMBOS, "cuts")?;
        }
        for field in &self.projections {
            let Some(index) = &field.index_branch else {
                check(&field.branch, COMBOS, &field.slot)?;
                continue;
            };
            check(index, COMBOS, &field.slot)?;
            let count = match index.rsplit("__").next() {
                Some("BeamIndex") => BEAMS,
                Some("ChargedIndex") => "NumChargedHypos",
                Some("NeutralIndex") => "NumNeutralHypos",
                _ => continue, // Custom indices have no standard collection name.
            };
            check(&field.branch, count, &field.slot)?;
        }
        Ok(())
    }

    fn selected_branches(&self) -> Vec<String> {
        let mut branches: BTreeSet<&str> = [RUN, EVENT, COMBOS, BEAM_INDEX].into_iter().collect();
        if self.need_beam_count {
            branches.insert(BEAMS);
        }
        for field in &self.projections {
            branches.insert(&field.branch);
            branches.extend(field.index_branch.as_deref());
        }
        branches.extend(self.fields.iter().filter_map(|field| field.branch()));
        for branch in cut_branches(self.cuts) {
            branches.insert(branch);
        }
        branches.into_iter().map(str::to_owned).collect()
    }

    fn context(&self, entry: u64, error: impl std::fmt::Display) -> PyErr {
        invalid(format!(
            "{} ({}) entry {entry}: {error}",
            self.path.display(),
            self.name
        ))
    }
}

/// Flatten a GlueX Analysis Tree into a lazy laddu Dataset with one row per
/// passing combination. Omit cuts to read every combination. The reader
/// preserves source_entry, combo_index and shared hypothesis indices.
#[pyfunction]
#[pyo3(signature = (path, *, schema, tree = None, cuts = None))]
pub(crate) fn read_analysis_tree(
    py: Python<'_>,
    path: PathBuf,
    schema: &AnalysisTreeSchema,
    tree: Option<&str>,
    cuts: Option<&AnalysisTreeCuts>,
) -> PyResult<DatasetResult> {
    analysis_tree_dataset(py, path, schema, tree, None, cuts.copied())
}

pub(super) fn analysis_tree_dataset(
    py: Python<'_>,
    path: PathBuf,
    schema: &AnalysisTreeSchema,
    tree: Option<&str>,
    generated_entries: Option<Vec<u64>>,
    cuts: Option<AnalysisTreeCuts>,
) -> PyResult<DatasetResult> {
    let path = std::fs::canonicalize(&path)
        .map_err(|error| invalid(format!("{}: {error}", path.display())))?;
    let read_target = schema
        .standard_fields
        .contains(&AnalysisTreeStandardField::TargetCenterZ);
    let root = RootTree::open(py, &path, tree, read_target || schema.reaction.is_some())?;
    if let Some(entries) = &generated_entries {
        if entries.len() as u64 != root.entries {
            return Err(invalid(format!(
                "{} ({}): accepted entry count changed during MC linking",
                path.display(),
                root.name
            )));
        }
        if schema
            .p4s
            .iter()
            .any(|(name, _)| name == GENERATED_SOURCE_ENTRY)
        {
            return Err(invalid(format!(
                "{GENERATED_SOURCE_ENTRY:?} is reserved for MC linking"
            )));
        }
    }
    let branches = root.branches(py)?;
    let p4s = if let Some(projection) = &schema.reaction {
        let context = format!("{} ({})", path.display(), root.name);
        let metadata = ReactionMetadata::read(&root, py, &context)?;
        projection.p4s(&metadata, &branches, &context)?
    } else {
        schema.p4s.clone()
    };
    for required in [RUN, EVENT, COMBOS, BEAM_INDEX]
        .into_iter()
        .chain(cut_branches(cuts))
    {
        if !branches.contains(required) {
            return Err(invalid(format!(
                "{} ({}): required Analysis Tree branch {required} is missing",
                path.display(),
                root.name
            )));
        }
    }
    let target_z = if read_target {
        root.target_center_z(py)
            .map_err(|error| invalid(format!("{} ({}): {error}", path.display(), root.name)))?
    } else {
        None
    };
    let p4_names = p4s.iter().map(|(name, _)| name.clone()).collect();
    let fields = standard_fields(&branches, target_z, &schema.standard_fields);
    let mut scalar_names = extra_names(&schema.x4s, &schema.scalars);
    scalar_names.extend(
        fields
            .iter()
            .flat_map(|field| field.scalar_names())
            .map(|name| name.to_string()),
    );
    let projections = schema.projections(p4s);
    for field in &projections {
        for branch in std::iter::once(field.branch.as_str()).chain(field.index_branch.as_deref()) {
            if !branches.contains(branch) {
                return Err(invalid(format!(
                    "{} ({}): slot {:?} needs missing branch {branch}",
                    path.display(),
                    root.name,
                    field.slot,
                )));
            }
        }
    }
    let plan = Arc::new(Plan {
        path,
        name: root.name.clone(),
        entries: root.entries,
        p4_names,
        scalar_names,
        projections,
        fields,
        need_beam_count: branches.contains(BEAMS),
        target_z,
        generated_entries,
        cuts,
    });
    plan.validate_counts(py, &root)?;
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
            scan: Some(TreeScan::new(root, self.0.selected_branches()).with_cuts(self.0.cuts)),
            entry: 0,
            pending: Vec::new().into_iter(),
            chunk_size: chunk_size.unwrap_or(4096).max(1),
        })
    }
}

#[pyclass]
struct AnalysisBatches {
    plan: Arc<Plan>,
    scan: Option<TreeScan>,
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
    let combos = match entry.combos {
        Some(indices) => Either::Left(indices.iter().copied()),
        None => Either::Right(0..n),
    };
    if combos.len() == 0 {
        return Ok(Vec::new());
    }
    let beam_indices = entry.array(BEAM_INDEX, n, "combinations")?;
    let beams = plan
        .need_beam_count
        .then(|| entry.value(BEAMS)?.extract::<usize>())
        .transpose()?;
    let run = entry.value(RUN)?.extract()?;
    let event = entry.value(EVENT)?.extract()?;
    let mut rows = Vec::with_capacity(combos.len());
    for combo in combos {
        let beam = shared_index(&beam_indices, combo, beams)
            .map_err(|error| invalid(format!("{BEAM_INDEX}: {error}")))?;
        rows.push(Row {
            run,
            event,
            entry: source_entry,
            combo: combo as u32,
            beam,
            p4s: Vec::with_capacity(plan.p4_names.len()),
            scalars: Vec::with_capacity(plan.scalar_names.len()),
            ndf: 0,
        });
    }
    for field in &plan.projections {
        let result = (|| {
            let (values, indices) = if let Some(index) = &field.index_branch {
                (
                    entry.value(&field.branch)?,
                    Some(entry.array(index, n, "combinations")?),
                )
            } else {
                (entry.array(&field.branch, n, "combinations")?, None)
            };
            let len = values.len()?;
            for row in &mut rows {
                let combo = row.combo as usize;
                let index = match &indices {
                    Some(indices) => shared_index(indices, combo, Some(len))? as usize,
                    None => combo,
                };
                values
                    .get_item(index)
                    .and_then(|object| {
                        match field.kind {
                            ProjectionKind::Momentum => row.p4s.push(lorentz_vector(&object)?),
                            ProjectionKind::Position => {
                                row.scalars.extend(lorentz_vector(&object)?)
                            }
                            ProjectionKind::Scalar => row.scalars.push(object.extract()?),
                        }
                        Ok(())
                    })
                    .map_err(|error| invalid(format!("combination {combo}: {error}")))?;
            }
            Ok::<_, PyErr>(())
        })();
        result.map_err(|error| {
            invalid(format!(
                "slot {:?}, branch {}: {error}",
                field.slot, field.branch
            ))
        })?;
    }
    let mut beam_x4 = None;
    for field in &plan.fields {
        use AnalysisTreeStandardField::{
            BeamEnergy, BeamPosition, BeamTime, FitChi2, FitNdf, RfTime, TargetCenterZ,
        };
        match field {
            FitChi2 | RfTime => {
                let name = if *field == FitChi2 { CHI2 } else { RF };
                let values = entry.array(name, n, "combinations")?;
                for row in &mut rows {
                    row.scalars
                        .push(values.get_item(row.combo as usize)?.extract()?);
                }
            }
            FitNdf => {
                let values = entry.array(NDF, n, "combinations")?;
                for row in &mut rows {
                    row.ndf = values.get_item(row.combo as usize)?.extract()?;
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
                    let vector = lorentz_vector(&branch.get_item(row.beam as usize)?)?;
                    if *field == BeamTime {
                        row.scalars.push(vector[0]);
                    } else {
                        row.scalars.extend_from_slice(&vector[1..]);
                    }
                }
            }
            BeamEnergy => {
                let branch = entry.value(BEAM_P4)?;
                let limit = branch.len()?;
                for row in &mut rows {
                    if row.beam as usize >= limit {
                        return Err(invalid(format!(
                            "{BEAM_P4}: combination {} has a beam index {} outside {limit} objects",
                            row.combo, row.beam
                        )));
                    }
                    row.scalars
                        .push(lorentz_vector(&branch.get_item(row.beam as usize)?)?[0]);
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
        let mut rows = Vec::new();
        while rows.len() < self.chunk_size {
            rows.extend(self.pending.by_ref().take(self.chunk_size - rows.len()));
            if rows.len() == self.chunk_size || self.entry == self.plan.entries {
                break;
            }
            let Some(scan) = &mut self.scan else {
                break;
            };
            let next = scan
                .entry(py, self.entry)
                .and_then(|entry| read_entry(&self.plan, &entry, self.entry));
            match next {
                Ok(decoded) => {
                    self.entry += 1;
                    self.pending = decoded.into_iter();
                }
                Err(error) => {
                    self.scan = None;
                    return Err(self.plan.context(self.entry, error));
                }
            }
        }
        if self.entry == self.plan.entries && self.pending.len() == 0 {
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
    for (index, name) in plan.p4_names.iter().enumerate() {
        let values = rows.iter().flat_map(|row| row.p4s[index]).collect();
        let array = Array2::from_shape_vec((rows.len(), 4), values)
            .map_err(|error| invalid(error.to_string()))?;
        p4s.set_item(name, array.into_pyarray(py))?;
    }
    let scalars = PyDict::new(py);
    for (index, name) in plan.scalar_names.iter().enumerate() {
        scalars.set_item(
            name,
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
    if let Some(entries) = &plan.generated_entries {
        columns.set_item(
            GENERATED_SOURCE_ENTRY,
            rows.iter()
                .map(|row| entries[row.entry as usize])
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
