use laddu::prelude::{Expr, J, M, Vec3, Vec4, WignerDMatrix, cis, complex, event_scalar};

use super::{Angles, ConfigError, Inputs, breakup, cg, polarization_phi};

#[derive(Default)]
struct Options {
    angle: Option<Expr>,
    fraction: Option<Expr>,
    three_pions: bool,
    radiative: Option<i32>,
    no_barrier: bool,
}

impl Options {
    fn parse(context: &Inputs<'_>, arguments: &[String]) -> Result<Self, ConfigError> {
        let mut options = Self::default();
        let mut tokens = arguments.iter().map(String::as_str).peekable();
        let flag = |arg: &str| matches!(arg, "omega3pi" | "omegagpi0" | "nobarrier");
        let key_value = arguments.iter().any(|arg| arg.contains('='));
        if !key_value && tokens.peek().is_some_and(|arg| !flag(arg)) {
            if let Some(angle) = tokens.next() {
                options.angle = Some(context.degrees(angle)?);
            }
            if let Some(fraction) = tokens.next_if(|arg| !flag(arg)) {
                if fraction.contains(".root") {
                    return Err(context.error("histogram polarization is unsupported"));
                }
                options.fraction = Some(context.fraction(fraction)?);
            }
        }
        let mut radiative = false;
        while let Some(arg) = tokens.next() {
            match arg {
                "omega3pi" => options.three_pions = true,
                "nobarrier" => options.no_barrier = true,
                "omegagpi0" => {
                    radiative = true;
                    if !key_value {
                        let sign = tokens.next().ok_or_else(|| {
                            context.error("omegagpi0 requires the photon helicity")
                        })?;
                        options.radiative = Some(context.sign(sign)?);
                    }
                }
                _ => match arg.split_once('=') {
                    Some(("polAngle", value)) => options.angle = Some(context.degrees(value)?),
                    Some(("polFraction", value)) => {
                        options.fraction = Some(context.fraction(value)?);
                    }
                    Some(("gHelicity", value)) => options.radiative = Some(context.sign(value)?),
                    Some(("polFile" | "polHist", _)) => {
                        return Err(context.error("histogram polarization is unsupported"));
                    }
                    _ => return Err(context.error(&format!("unknown option {arg:?}"))),
                },
            }
        }
        if radiative != options.radiative.is_some() || (radiative && options.three_pions) {
            return Err(context.error("omegagpi0 requires a photon helicity and excludes omega3pi"));
        }
        Ok(options)
    }
}

pub(super) fn build(
    context: &Inputs<'_>,
    rank: &str,
    projection: &str,
    orbit: &str,
    component: &str,
    sign: &str,
    arguments: &[String],
) -> Result<Expr, ConfigError> {
    let (rank, projection) = context.wave(rank, projection)?;
    let orbit = context.rank(orbit)?;
    let component = context.sign(component)?;
    let sign = context.sign(sign)?;
    if rank > 32 || orbit > 4 {
        return Err(context.error("unsupported resonance or orbital angular momentum"));
    }
    let options = Options::parse(context, arguments)?;
    let &[raw_beam, _, bachelor, first, second, ..] = context.vectors else {
        return Err(context.error("expected beam, recoil, bachelor and two vector daughters"));
    };
    let (first, second, parent) = if options.three_pions {
        let third = *context
            .vectors
            .get(5)
            .ok_or_else(|| context.error("omega3pi requires three vector daughters"))?;
        (second, third, first + second + third)
    } else {
        (first, second, first + second)
    };
    let (beam, fraction, angle) = if let Some(angle) = options.angle {
        let fraction = options
            .fraction
            .ok_or_else(|| context.error("polAngle requires polFraction"))?;
        (raw_beam.clone(), fraction, angle)
    } else {
        (
            Vec4::new(raw_beam.e(), 0.0, 0.0, raw_beam.pz()),
            event_scalar("polarization_fraction"),
            event_scalar("polarization_angle"),
        )
    };
    let resonance = &parent + bachelor;
    let (resonance_angles, vector_angles, production_phi) = angles(
        &beam,
        &resonance,
        &parent,
        first,
        options.three_pions.then_some(second),
        &angle,
    );
    let mut amplitude = Expr::from(0.0);
    for helicity in -1..=1 {
        let coupling = cg(orbit, 0, 1, helicity, rank, helicity);
        if coupling == 0.0 {
            continue;
        }
        let (vector_projection, final_projection, phase) = match options.radiative {
            Some(photon) if helicity == 0 => (0, photon, f64::from(photon)),
            Some(photon) => (-helicity, photon, -1.0),
            None => (helicity, 0, 1.0),
        };
        amplitude += coupling
            * phase
            * wigner_conjugate(context, rank, projection, helicity, &resonance_angles)?
            * wigner_conjugate(
                context,
                1,
                vector_projection,
                final_projection,
                &vector_angles,
            )?;
    }
    let rotated = amplitude * cis(-production_phi);
    let value = if component > 0 {
        rotated.real()
    } else {
        complex(0.0, rotated.imag())
    };
    let mut factor = (Expr::from(1.0) + f64::from(sign) * fraction).sqrt();
    if !options.no_barrier {
        factor *= context.barrier(orbit, &breakup(&resonance.m(), &parent.m(), &bachelor.m()))?;
    }
    Ok(factor * value)
}

fn angles(
    beam: &Vec4,
    resonance: &Vec4,
    parent: &Vec4,
    first: &Vec4,
    second: Option<&Vec4>,
    angle: &Expr,
) -> (Angles, Angles, Expr) {
    let cm_boost = -(beam + Vec4::new(0.938, 0.0, 0.0, 0.0)).beta();
    let beam_cm = beam.boost(&cm_boost);
    let resonance_cm = resonance.boost(&cm_boost);
    let resonance_boost = -resonance_cm.beta();
    let parent_rest = parent.boost(&cm_boost).boost(&resonance_boost);
    let resonance_axis = resonance_cm.vec3().unit();
    let production_normal = beam_cm.vec3().cross(&resonance_axis).unit();
    let resonance_angles = Angles::project(
        &parent_rest.vec3(),
        &production_normal,
        &resonance_axis,
        true,
    );
    let parent_boost = -parent_rest.beta();
    let daughter_axis = |daughter: &Vec4| {
        daughter
            .boost(&cm_boost)
            .boost(&resonance_boost)
            .boost(&parent_boost)
            .vec3()
            .unit()
    };
    let first = daughter_axis(first);
    let direction = second.map_or_else(
        || first.clone(),
        |second| first.cross(&daughter_axis(second)),
    );
    let parent_axis = parent_rest.vec3().unit();
    let decay_normal = resonance_cm.vec3().cross(&parent_axis).unit();
    let vector_angles = Angles::project(&direction, &decay_normal, &parent_axis, true);
    let epsilon = Vec3::new(angle.cos(), angle.sin(), 0.0);
    (
        resonance_angles,
        vector_angles,
        polarization_phi(beam, &production_normal, &epsilon),
    )
}

fn wigner_conjugate(
    context: &Inputs<'_>,
    rank: u32,
    projection: i32,
    helicity: i32,
    angles: &Angles,
) -> Result<Expr, ConfigError> {
    let matrix = WignerDMatrix::new(J::int(rank), M::int(projection), M::int(helicity))
        .map_err(|error| context.factor.location.error(error.to_string()))?;
    Ok(matrix.D(&angles.phi, angles.costheta.acos(), 0.0).conj())
}
