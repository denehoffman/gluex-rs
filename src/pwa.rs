//! Partial-wave models for `GlueX` photoproduction.

use std::{
    collections::{HashMap, HashSet},
    f64::consts::PI,
    hash::BuildHasher,
};

use laddu::prelude::{
    Channel, CompileError, CompiledModel, Expr, ExprNode, ExprShape, InitialSpec, J, L,
    LadduPhysicsError, M, Parameter, Parity, Vec3, atan2, cis, event_scalar, polar_complex,
    spherical_harmonic,
};
use thiserror::Error;

use crate::{Particle, generation::species::gluex_particle_from_external_ids};

/// Axes in the two-daughter rest frame.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Frame {
    /// The negative recoil direction defines the polar axis.
    #[default]
    Helicity,
    /// The beam direction defines the polar axis.
    GottfriedJackson,
}

/// A two-pseudoscalar production wave.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct TwoPseudoscalarWave {
    l: L,
    m: M,
    reflectivity: Parity,
}

impl TwoPseudoscalarWave {
    /// Construct a wave from orbital angular momentum, its projection, and reflectivity.
    ///
    /// # Errors
    /// Returns an error for a half-integer projection or one outside the orbital angular momentum.
    pub fn new(l: L, m: M, reflectivity: Parity) -> Result<Self, PwaError> {
        if !m.is_integer() || m.doubled().unsigned_abs() / 2 > l.value() {
            return Err(invalid(
                "a two-pseudoscalar wave requires integer m with |m| <= l",
            ));
        }
        Ok(Self { l, m, reflectivity })
    }

    /// Orbital angular momentum of the two daughters.
    #[must_use]
    pub const fn l(self) -> L {
        self.l
    }

    /// Magnetic projection.
    #[must_use]
    pub const fn m(self) -> M {
        self.m
    }

    /// Reflectivity sign.
    #[must_use]
    pub const fn reflectivity(self) -> Parity {
        self.reflectivity
    }

    /// Spectroscopic label used as the laddu wave tag.
    #[must_use]
    pub fn label(self) -> String {
        let sign = if self.reflectivity == Parity::Positive {
            '+'
        } else {
            '-'
        };
        format!("{}{:+}{sign}", self.l, self.m.doubled() / 2)
    }
}

/// Options for two-pseudoscalar photoproduction.
#[derive(Clone, Debug)]
pub struct TwoPseudoscalarOptions {
    /// Name of the incoming photon edge.
    pub beam: String,
    /// Daughter rest-frame axes.
    pub frame: Frame,
    /// Wave whose magnitude is fixed to one and whose sector phase is fixed to zero.
    pub reference: Option<TwoPseudoscalarWave>,
    /// Eventwise linear polarization magnitude.
    pub polarization_magnitude: Expr,
    /// Eventwise lab polarization angle in radians.
    pub polarization_angle: Expr,
    /// Optional positive real scalar multiplier for the complete intensity.
    pub intensity_scale: Option<Expr>,
}

impl Default for TwoPseudoscalarOptions {
    fn default() -> Self {
        Self {
            beam: "beam".to_owned(),
            frame: Frame::default(),
            reference: None,
            polarization_magnitude: event_scalar("pol_magnitude"),
            polarization_angle: event_scalar("pol_angle"),
            intensity_scale: None,
        }
    }
}

/// An invalid production model or laddu expression.
#[derive(Debug, Error)]
pub enum PwaError {
    /// Unsupported model configuration.
    #[error("{0}")]
    Invalid(String),
    /// Channel or angular-momentum expression failure.
    #[error(transparent)]
    Physics(#[from] LadduPhysicsError),
    /// Model compilation failure.
    #[error(transparent)]
    Compile(#[from] CompileError),
}

fn invalid(message: impl Into<String>) -> PwaError {
    PwaError::Invalid(message.into())
}

/// Compile a mass-independent polarized two-pseudoscalar production model.
///
/// # Errors
/// Returns an error for an invalid wave set, unsupported channel topology,
/// incompatible daughter metadata, or an invalid laddu expression.
pub fn two_pseudoscalar_photoproduction(
    channel: &Channel,
    daughters: &[impl AsRef<str>],
    recoil: &str,
    waves: &[TwoPseudoscalarWave],
    options: &TwoPseudoscalarOptions,
) -> Result<CompiledModel, PwaError> {
    Ok(CompiledModel::from_expr(&two_pseudoscalar_intensity(
        channel, daughters, recoil, waves, options,
    )?)?)
}

pub(crate) fn two_pseudoscalar_intensity(
    channel: &Channel,
    daughters: &[impl AsRef<str>],
    recoil: &str,
    waves: &[TwoPseudoscalarWave],
    options: &TwoPseudoscalarOptions,
) -> Result<Expr, PwaError> {
    two_pseudoscalar_intensity_with_dynamics(
        channel,
        daughters,
        recoil,
        waves,
        options,
        &HashMap::new(),
    )
}

/// Compile a polarized two-pseudoscalar model with optional per-wave scalar amplitudes.
///
/// Dynamics multiply the complex production coefficients before the coherent sums.
/// Each occurrence retains the tags of its line shapes inside the wave label.
/// With laddu 0.35, combine `Tag::new(wave.label())` and a resonance tag with
/// `&` to project the resonance in just that wave.
///
/// # Errors
/// Returns an error for an invalid model or a non-scalar or unknown-wave dynamics expression.
pub fn two_pseudoscalar_photoproduction_with_dynamics<S: BuildHasher>(
    channel: &Channel,
    daughters: &[impl AsRef<str>],
    recoil: &str,
    waves: &[TwoPseudoscalarWave],
    options: &TwoPseudoscalarOptions,
    dynamics: &HashMap<TwoPseudoscalarWave, Expr, S>,
) -> Result<CompiledModel, PwaError> {
    Ok(CompiledModel::from_expr(
        &two_pseudoscalar_intensity_with_dynamics(
            channel, daughters, recoil, waves, options, dynamics,
        )?,
    )?)
}

pub(crate) fn two_pseudoscalar_intensity_with_dynamics<S: BuildHasher>(
    channel: &Channel,
    daughters: &[impl AsRef<str>],
    recoil: &str,
    waves: &[TwoPseudoscalarWave],
    options: &TwoPseudoscalarOptions,
    dynamics: &HashMap<TwoPseudoscalarWave, Expr, S>,
) -> Result<Expr, PwaError> {
    let daughters = daughter_pair(daughters)?;
    let identical = pseudoscalar_identity(channel, daughters[0])?
        == pseudoscalar_identity(channel, daughters[1])?;
    let mut waves = waves.to_vec();
    if waves.is_empty() || waves.iter().collect::<HashSet<_>>().len() != waves.len() {
        return Err(invalid("supply at least one wave and list each wave once"));
    }
    if identical && waves.iter().any(|wave| wave.l.value() % 2 != 0) {
        return Err(invalid("identical pseudoscalars require even l"));
    }
    for (wave, expr) in dynamics {
        if !waves.contains(wave) {
            return Err(invalid(format!(
                "dynamics for {} requires that wave in the model",
                wave.label()
            )));
        }
        validate_scalar(expr, "wave dynamics", |_| true)?;
    }
    waves.sort_unstable_by_key(|wave| {
        (
            -wave.reflectivity.value(),
            wave.l,
            wave.m.doubled().unsigned_abs(),
            wave.m,
        )
    });
    let reference = options.reference.unwrap_or(waves[0]);
    if !waves.contains(&reference) {
        return Err(invalid("the reference wave must be in the model"));
    }
    validate_scalar(
        &options.polarization_magnitude,
        "polarization_magnitude",
        |x| (0.0..=1.0).contains(&x),
    )?;
    validate_scalar(&options.polarization_angle, "polarization_angle", |_| true)?;
    if let Some(scale) = &options.intensity_scale {
        validate_scalar(scale, "intensity_scale", |x| x > 0.0)?;
    }
    let angles = photoproduction_angles(
        channel,
        daughters,
        recoil,
        &options.beam,
        options.frame,
        &options.polarization_angle,
    )?;
    let rotation = cis(-angles.polarization_phi);
    let strong = (1.0 + &options.polarization_magnitude).sqrt();
    let weak = (1.0 - &options.polarization_magnitude).sqrt();
    let mut intensity = Expr::from(0.0);
    for (sector, real_weight, imaginary_weight) in [
        (Parity::Positive, &strong, &weak),
        (Parity::Negative, &weak, &strong),
    ] {
        let mut sector_waves = waves
            .iter()
            .copied()
            .filter(|wave| wave.reflectivity == sector);
        let phase_reference = if reference.reflectivity == sector {
            reference
        } else if let Some(first) = sector_waves.clone().next() {
            first
        } else {
            continue;
        };
        let mut real = Expr::from(0.0);
        let mut imaginary = Expr::from(0.0);
        sector_waves.try_for_each(|wave| {
            let label = wave.label();
            let mut coefficient = coefficient(&label, wave == reference, wave == phase_reference);
            if let Some(dynamics) = dynamics.get(&wave) {
                coefficient *= dynamics;
            }
            let rotated =
                spherical_harmonic(wave.l, wave.m, &angles.costheta, &angles.phi)? * &rotation;
            real = &real + (&coefficient * real_weight * rotated.real()).tagged(label.clone());
            imaginary =
                &imaginary + (&coefficient * imaginary_weight * rotated.imag()).tagged(label);
            Ok::<_, LadduPhysicsError>(())
        })?;
        intensity = intensity + real.norm_sqr() + imaginary.norm_sqr();
    }
    Ok(match &options.intensity_scale {
        Some(scale) => intensity * scale,
        None => intensity,
    })
}

fn coefficient(label: &str, fix_magnitude: bool, fix_phase: bool) -> Expr {
    let magnitude = if fix_magnitude {
        Expr::from(1.0)
    } else {
        Parameter::free(format!("{label}_magnitude"))
            .with_initial(InitialSpec::Uniform { min: 0.1, max: 1.0 })
            .with_bounds(0.0, None)
            .with_scale(0.05)
            .into()
    };
    if fix_phase {
        return magnitude;
    }
    let phase = Parameter::free(format!("{label}_phase"))
        .with_initial(InitialSpec::Uniform { min: -PI, max: PI })
        .with_bounds(-PI, PI)
        .with_periodic()
        .with_scale(1.0);
    polar_complex(magnitude, phase)
}

fn validate_scalar(
    expr: &Expr,
    name: &str,
    in_range: impl FnOnce(f64) -> bool,
) -> Result<(), PwaError> {
    let graph = expr.to_graph();
    let valid = match graph.node(graph.root()) {
        Some(ExprNode::RealConst(value)) => value.is_finite() && in_range(*value),
        Some(ExprNode::ComplexConst(_)) => false,
        _ => expr.shape() == Ok(ExprShape::Scalar),
    };
    if valid {
        Ok(())
    } else {
        Err(invalid(format!(
            "{name} must be a real scalar in its physical range"
        )))
    }
}

#[derive(PartialEq, Eq)]
enum Species {
    GlueX(Particle),
    Named(String),
}

fn pseudoscalar_identity(channel: &Channel, edge: &str) -> Result<Species, PwaError> {
    let metadata = channel.particle(edge)?;
    if let Ok(particle) = gluex_particle_from_external_ids(metadata.ids()) {
        use Particle::{
            AntiD0, D0, DMinus, DPlus, Eta, EtaC, EtaPrime, KLong, KMinus, KPlus, KShort, Pi0,
            PiMinus, PiPlus,
        };
        if matches!(
            particle,
            Pi0 | PiPlus
                | PiMinus
                | KShort
                | KLong
                | KPlus
                | KMinus
                | Eta
                | EtaPrime
                | D0
                | AntiD0
                | DPlus
                | DMinus
                | EtaC
        ) {
            return Ok(Species::GlueX(particle));
        }
    } else if metadata.spin().ok() == Some(J::int(0))
        && metadata.parity().ok() == Some(Parity::Negative)
    {
        return Ok(Species::Named(
            metadata.species().or_else(|_| metadata.name())?,
        ));
    }
    Err(invalid(format!(
        "daughter {edge:?} needs identifiable pseudoscalar particle metadata"
    )))
}

pub(crate) fn daughter_pair(daughters: &[impl AsRef<str>]) -> Result<[&str; 2], PwaError> {
    let [first, second] = daughters else {
        return Err(invalid("supply exactly two daughters"));
    };
    let pair = [first.as_ref(), second.as_ref()];
    if pair[0] == pair[1] {
        return Err(invalid("daughters must be distinct channel edges"));
    }
    Ok(pair)
}

pub(crate) struct Angles {
    pub(crate) costheta: Expr,
    pub(crate) phi: Expr,
    pub(crate) polarization_phi: Expr,
}

pub(crate) fn photoproduction_angles(
    channel: &Channel,
    daughters: [&str; 2],
    recoil: &str,
    beam: &str,
    frame: Frame,
    polarization_angle: &Expr,
) -> Result<Angles, PwaError> {
    if let Some(properties) = channel.properties(beam)?
        && let Ok(particle) = gluex_particle_from_external_ids(properties.ids())
        && particle != Particle::Gamma
    {
        return Err(invalid(format!("beam {beam:?} must be a photon")));
    }
    let production = channel
        .vertices()
        .find(|vertex| {
            vertex.incoming().len() == 2
                && vertex.incoming().iter().any(|edge| edge == beam)
                && vertex.outgoing().iter().any(|edge| edge == recoil)
        })
        .ok_or_else(|| {
            invalid(format!(
                "beam {beam:?} and recoil {recoil:?} must share a production vertex"
            ))
        })?;
    let produced: Vec<_> = production
        .outgoing()
        .iter()
        .map(String::as_str)
        .filter(|&edge| edge != recoil)
        .collect();
    let pair_is = |outgoing: &[String]| {
        outgoing.len() == 2
            && daughters
                .iter()
                .all(|name| outgoing.iter().any(|edge| edge == name))
    };
    let valid_pair = match produced.as_slice() {
        [a, b] => daughters.contains(a) && daughters.contains(b),
        [parent] => channel
            .vertices()
            .any(|vertex| vertex.incoming() == [*parent] && pair_is(vertex.outgoing())),
        _ => false,
    };
    if !valid_pair {
        return Err(invalid(
            "daughters must be the produced pair or the two products of a single produced parent",
        ));
    }
    let production = channel.get_vertex(production.name())?;
    let beam_cm = production.vec3(beam)?;
    let recoil_cm = production.vec3(recoil)?;
    let normal_cm = beam_cm.cross(&-recoil_cm);
    let epsilon = Vec3::new(polarization_angle.cos(), polarization_angle.sin(), 0.0);
    let polarization_phi = atan2(
        normal_cm.dot(&epsilon),
        beam_cm.unit().dot(&epsilon.cross(&normal_cm)),
    );

    let first = channel.p4(daughters[0])?;
    let pair = &first + channel.p4(daughters[1])?;
    let boost = -pair.beta();
    let beam_rest = channel.p4(beam)?.boost(&boost).vec3();
    let recoil_rest = channel.p4(recoil)?.boost(&boost).vec3();
    let daughter_rest = first.boost(&boost).vec3();
    let normal = beam_rest.cross(&-recoil_rest.clone());
    let z = match frame {
        Frame::Helicity => -recoil_rest,
        Frame::GottfriedJackson => beam_rest,
    }
    .unit();
    let y = (&normal - &z * &normal.dot(&z)).unit();
    let x = y.cross(&z);
    Ok(Angles {
        costheta: daughter_rest.dot(&z) / daughter_rest.mag(),
        phi: atan2(daughter_rest.dot(&y), daughter_rest.dot(&x)),
        polarization_phi,
    })
}
