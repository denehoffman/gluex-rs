use std::{collections::HashMap, f64::consts::PI};

use laddu::prelude::{
    BarrierKind, Expr, J, L, M, Vec3, Vec4, atan2, blatt_weisskopf, cis, clebsch_gordan, complex,
    event_scalar, polar_complex, spherical_harmonic,
};

use super::{ConfigError, Factor, model::parameter_or_value};

mod vector;

// Used by the halld_sim Breit-Wigner and two-pseudoscalar amplitudes.
const AMPTOOLS_PI: f64 = 31_416.0 / 10_000.0;

pub(super) fn build(
    factor: &Factor,
    vectors: &[&Vec4],
    permutation: &[usize],
    parameters: &HashMap<String, Expr>,
) -> Result<Expr, ConfigError> {
    let context = Inputs {
        factor,
        vectors,
        permutation,
        parameters,
    };
    let args = factor.arguments.as_slice();
    match (factor.class_name.as_str(), args) {
        ("Uniform", []) => Ok(Expr::from(1.0)),
        ("ComplexCoeff", [a, b, mode]) => {
            if ![a, b].into_iter().any(|value| value.starts_with('[')) {
                return Err(context.error(
                    "requires at least one [parameter] to initialize the AmpTools coefficient",
                ));
            }
            let a = context.scalar(a)?;
            let b = context.scalar(b)?;
            match mode.as_str() {
                "ReIm" => Ok(complex(a, b)),
                "MagPhi" => Ok(polar_complex(a.norm_sqr().sqrt(), b)),
                _ => Err(context.error("expected ReIm or MagPhi")),
            }
        }
        ("PhaseOffset", [phase]) => Ok(cis(context.scalar(phase)?)),
        ("BreitWigner", [mass, width, orbit, first, second]) => {
            context.two_body_breit_wigner(mass, width, orbit, first, second)
        }
        ("BreitWigner3body", [mass, width, daughters]) => {
            let pole = context.scalar(mass)?;
            let width = context.scalar(width)?;
            Ok(breit_wigner(
                &pole,
                &width,
                &context.daughters(daughters)?.m(),
                &width,
            ))
        }
        ("Zlm", [rank, projection, part, sign, pol @ ..]) if matches!(pol.len(), 0 | 2 | 4) => {
            context.zlm(rank, projection, part, sign, pol)
        }
        ("Ylm", [j, m, sign]) => {
            let (rank, projection) = context.wave(j, m)?;
            let [beam, recoil, first, second] = context.two_body()?;
            let angles = Geometry::new(beam, recoil, first, second, Frame::LabNormal).angles;
            let value = context.harmonic(rank, projection, &angles)?;
            Ok(if context.sign(sign)? > 0 {
                value
            } else {
                value.conj()
            })
        }
        (kind @ ("TwoPSAngles" | "TwoPSHelicity"), [rank, projection, reflectivity]) => {
            let frame = if kind == "TwoPSAngles" {
                Frame::GottfriedJackson
            } else {
                Frame::Helicity
            };
            context.two_ps(rank, projection, reflectivity, frame)
        }
        ("ThreePiAngles", [component, fraction, quantum @ ..]) if quantum.len() == 9 => context
            .three_pi(
                component,
                fraction,
                quantum.try_into().expect("checked argument length"),
            ),
        ("TwoPiAngles", [r0, r1, r2, r3, r4, r5, r6, r7, r8, angle, fraction]) => {
            context.schilling([r0, r1, r2, r3, r4, r5, r6, r7, r8], angle, fraction, false)
        }
        ("ThreePiAnglesSchilling", [r0, r1, r2, r3, r4, r5, r6, r7, r8, angle, fraction]) => {
            context.schilling([r0, r1, r2, r3, r4, r5, r6, r7, r8], angle, fraction, true)
        }
        ("TwoPiAngles", args) if args.len() == 12 => {
            Err(context.error("histogram polarization is unsupported"))
        }
        ("Vec_ps_refl", [rank, projection, orbit, part, sign, options @ ..]) => {
            vector::build(&context, rank, projection, orbit, part, sign, options)
        }
        (
            "Uniform"
            | "ComplexCoeff"
            | "PhaseOffset"
            | "BreitWigner"
            | "BreitWigner3body"
            | "Zlm"
            | "Ylm"
            | "TwoPSAngles"
            | "TwoPSHelicity"
            | "ThreePiAngles"
            | "TwoPiAngles"
            | "Vec_ps_refl"
            | "ThreePiAnglesSchilling",
            _,
        ) => Err(context.error("wrong number of amplitude arguments")),
        _ => Err(context.error("unsupported amplitude class")),
    }
}

struct Inputs<'a> {
    factor: &'a Factor,
    vectors: &'a [&'a Vec4],
    permutation: &'a [usize],
    parameters: &'a HashMap<String, Expr>,
}

impl Inputs<'_> {
    fn error(&self, message: &str) -> ConfigError {
        self.factor
            .location
            .error(format!("{}: {message}", self.factor.class_name))
    }

    fn scalar(&self, value: &str) -> Result<Expr, ConfigError> {
        parameter_or_value(value, self.parameters, &self.factor.location)
    }

    fn integer(&self, value: &str) -> Result<i32, ConfigError> {
        value
            .parse()
            .map_err(|_| self.error(&format!("expected an integer, got {value:?}")))
    }

    fn rank(&self, value: &str) -> Result<u32, ConfigError> {
        u32::try_from(self.integer(value)?)
            .map_err(|_| self.error("angular momentum cannot be negative"))
    }

    fn wave(&self, j: &str, m: &str) -> Result<(u32, i32), ConfigError> {
        let j = self.rank(j)?;
        let m = self.integer(m)?;
        if m.unsigned_abs() > j || m.unsigned_abs() > i32::MAX as u32 / 2 {
            return Err(self.error("angular momentum projection must satisfy |m| <= j"));
        }
        Ok((j, m))
    }

    fn sign(&self, value: &str) -> Result<i32, ConfigError> {
        match self.integer(value)? {
            x @ (-1 | 1) => Ok(x),
            _ => Err(self.error("expected a sign of +1 or -1")),
        }
    }

    fn degrees(&self, value: &str) -> Result<Expr, ConfigError> {
        value
            .parse::<f64>()
            .ok()
            .filter(|angle| angle.is_finite())
            .map(|angle| Expr::from(angle.to_radians()))
            .ok_or_else(|| {
                self.error(&format!(
                    "expected a fixed polarization angle in degrees, got {value:?}"
                ))
            })
    }

    fn fraction(&self, value: &str) -> Result<Expr, ConfigError> {
        value
            .parse::<f64>()
            .ok()
            .filter(|x| (0.0..=1.0).contains(x))
            .map(Expr::from)
            .ok_or_else(|| self.error("polarization fraction must be between zero and one"))
    }

    fn two_body(&self) -> Result<[&Vec4; 4], ConfigError> {
        self.vectors
            .get(..4)
            .and_then(|p4s| p4s.try_into().ok())
            .ok_or_else(|| self.error("expected beam, recoil and two daughter momenta"))
    }

    fn daughters(&self, value: &str) -> Result<Vec4, ConfigError> {
        let mut total = Vec4::new(0.0, 0.0, 0.0, 0.0);
        for digit in value.chars() {
            let p4 = digit
                .to_digit(10)
                .and_then(|index| self.vectors.get(index as usize))
                .ok_or_else(|| {
                    self.error(&format!("invalid particle index {digit:?} in {value:?}"))
                })?;
            total = total + *p4;
        }
        Ok(total)
    }

    fn harmonic(&self, rank: u32, projection: i32, angles: &Angles) -> Result<Expr, ConfigError> {
        spherical_harmonic(
            L::int(rank),
            M::int(projection),
            &angles.costheta,
            &angles.phi,
        )
        .map_err(|error| self.factor.location.error(error.to_string()))
    }

    fn barrier(&self, orbit: u32, q: &Expr) -> Result<Expr, ConfigError> {
        blatt_weisskopf(q, L::int(orbit), BarrierKind::Full)
            .map_err(|error| self.factor.location.error(error.to_string()))
    }

    fn two_body_breit_wigner(
        &self,
        mass: &str,
        width: &str,
        orbit: &str,
        first: &str,
        second: &str,
    ) -> Result<Expr, ConfigError> {
        let orbit = self.rank(orbit)?;
        if orbit > 4 {
            return Err(self.error("orbital momentum must be 0 through 4"));
        }
        let pole = self.scalar(mass)?;
        let width = self.scalar(width)?;
        let first = self.daughters(first)?;
        let second = self.daughters(second)?;
        let mass = (&first + &second).m();
        let (m1, m2) = (first.m(), second.m());
        let q = breakup(&mass, &m1, &m2);
        let q0 = breakup(&pole, &m1, &m2);
        let barrier = self.barrier(orbit, &q)?;
        let at_pole = self.barrier(orbit, &q0)?;
        let running_width = &width * (&pole / &mass) * (&q / &q0) * (&barrier / at_pole).powi(2);
        Ok(barrier * breit_wigner(&pole, &width, &mass, &running_width))
    }

    fn zlm(
        &self,
        rank: &str,
        projection: &str,
        part: &str,
        sign: &str,
        pol: &[String],
    ) -> Result<Expr, ConfigError> {
        let (rank, projection) = self.wave(rank, projection)?;
        let part = self.sign(part)?;
        let sign = self.sign(sign)?;
        let [beam, recoil, first, second] = self.two_body()?;
        let (beam, angle, fraction) = match pol {
            [] => (
                Vec4::new(beam.e(), 0.0, 0.0, beam.e()),
                event_scalar("polarization_angle"),
                event_scalar("polarization_fraction"),
            ),
            [angle, fraction] => (beam.clone(), self.degrees(angle)?, self.fraction(fraction)?),
            _ => return Err(self.error("histogram polarization is unsupported")),
        };
        let geometry = Geometry::new(&beam, recoil, first, second, Frame::LabNormal);
        let epsilon = Vec3::new(angle.cos(), angle.sin(), 0.0);
        let big_phi = polarization_phi(&beam, &geometry.y, &epsilon);
        let rotated = self.harmonic(rank, projection, &geometry.angles)? * cis(-big_phi);
        let value = if part > 0 {
            rotated.real()
        } else {
            rotated.imag()
        };
        Ok((Expr::from(1.0) + f64::from(sign) * fraction).sqrt() * value)
    }

    fn two_ps(
        &self,
        rank: &str,
        projection: &str,
        reflectivity: &str,
        frame: Frame,
    ) -> Result<Expr, ConfigError> {
        let (rank, projection) = self.wave(rank, projection)?;
        let reflectivity = self.sign(reflectivity)?;
        if projection < 0 {
            return Ok(Expr::from(0.0));
        }
        let [beam, recoil, first, second] = self.two_body()?;
        let angles = Geometry::new(beam, recoil, first, second, frame).angles;
        let theta = if projection == 0 { 0.5 } else { 0.5_f64.sqrt() };
        let parity = if projection % 2 == 0 { 1 } else { -1 };
        let positive = self.harmonic(rank, projection, &angles)?.conj();
        let negative = self.harmonic(rank, -projection, &angles)?.conj();
        Ok(theta
            * (PI / AMPTOOLS_PI).sqrt()
            * (positive - f64::from(reflectivity * parity) * negative))
    }

    fn three_pi(
        &self,
        component: &str,
        fraction: &str,
        quantum: &[String; 9],
    ) -> Result<Expr, ConfigError> {
        let &[beam, recoil, first, second, bachelor, ..] = self.vectors else {
            return Err(self.error("expected beam, recoil and three daughter momenta"));
        };
        let component = match self.integer(component)? {
            0 => 1.0,
            1 => -1.0,
            _ => return Err(self.error("polarization component must be 0 or 1")),
        };
        let fraction = self.scalar(fraction)?;
        let [
            j,
            parity,
            i,
            orbit,
            isobar_j,
            isobar_i,
            first_charge,
            second_charge,
            bachelor_charge,
        ] = quantum;
        let (j, orbit, isobar_j, i, isobar_i) = (
            self.rank(j)?,
            self.rank(orbit)?,
            self.rank(isobar_j)?,
            self.rank(i)?,
            self.rank(isobar_i)?,
        );
        if i > 1
            || isobar_i > 1
            || [j, orbit, isobar_j].into_iter().any(|rank| rank > 32)
            || orbit > j
        {
            return Err(self.error("invalid resonance or isobar quantum numbers"));
        }
        let parity = f64::from(self.sign(parity)?);
        let charges = [
            0,
            0,
            self.integer(first_charge)?,
            self.integer(second_charge)?,
            self.integer(bachelor_charge)?,
        ];
        if charges.iter().any(|q| !(-1..=1).contains(q)) {
            return Err(self.error("pion isospin projections must be between -1 and 1"));
        }
        if self.permutation[2..5].iter().any(|&i| i >= charges.len()) {
            return Err(self
                .error("permutation selects a particle with no declared pion isospin projection"));
        }
        let [first_charge, second_charge, bachelor_charge] =
            [2, 3, 4].map(|i| charges[self.permutation[i]]);
        let isobar_charge = first_charge + second_charge;
        let iso = cg(1, first_charge, 1, second_charge, isobar_i, isobar_charge)
            * cg(
                isobar_i,
                isobar_charge,
                1,
                bachelor_charge,
                i,
                isobar_charge + bachelor_charge,
            );
        if iso == 0.0 || j == 0 {
            return Ok(Expr::from(0.0));
        }
        let isobar = first + second;
        let resonance = &isobar + bachelor;
        let boost = -resonance.beta();
        let z = -recoil.boost(&boost).vec3().unit();
        let y = beam.boost(&boost).vec3().cross(&z).unit();
        let resonance_angles = Angles::project(&bachelor.boost(&boost).vec3(), &y, &z, false);
        let isobar_angles = Angles::project(&first.boost(&-isobar.beta()).vec3(), &y, &z, false);
        let production_momentum = breakup(&resonance.m(), &isobar.m(), &bachelor.m());
        let decay_momentum = breakup(&isobar.m(), &first.m(), &second.m());
        let alpha = atan2(recoil.py(), recoil.px());
        let phase = component * if j % 2 == 0 { -parity } else { parity } * cis(2.0 * alpha);
        let mut value = Expr::from(0.0);
        let orbit_i = i32::try_from(orbit).expect("bounded angular momentum");
        let isobar_i = i32::try_from(isobar_j).expect("bounded angular momentum");
        for m_l in -orbit_i..=orbit_i {
            let angular = self.harmonic(orbit, m_l, &resonance_angles)?;
            for m_i in [-1 - m_l, 1 - m_l] {
                if !(-isobar_i..=isobar_i).contains(&m_i) {
                    continue;
                }
                let negative = cg(isobar_j, m_i, orbit, m_l, j, -1);
                let positive = cg(isobar_j, m_i, orbit, m_l, j, 1);
                value += &angular
                    * self.harmonic(isobar_j, m_i, &isobar_angles)?
                    * (&phase * negative + positive);
            }
        }
        Ok(value
            * (1.0 + component * fraction)
            * (0.25 * iso)
            * production_momentum.powi(orbit_i)
            * decay_momentum.powi(isobar_i))
    }

    fn schilling(
        &self,
        rho: [&str; 9],
        angle: &str,
        fraction: &str,
        three_body: bool,
    ) -> Result<Expr, ConfigError> {
        let [beam, recoil, first, second] = self.two_body()?;
        let [r0, r1, r2, r3, r4, r5, r6, r7, r8] = rho.map(|value| self.scalar(value));
        let (r0, r1, r2, r3, r4, r5, r6, r7, r8) = (r0?, r1?, r2?, r3?, r4?, r5?, r6?, r7?, r8?);
        let angle = self.scalar(angle)?;
        let (angles, big_phi) = if three_body {
            let third = *self
                .vectors
                .get(4)
                .ok_or_else(|| self.error("expected three daughter momenta"))?;
            let parent = first + second + third;
            let boost = -parent.beta();
            let direction = second
                .boost(&boost)
                .vec3()
                .cross(&first.boost(&boost).vec3());
            let y = beam.vec3().cross(&parent.vec3()).unit();
            let z = -recoil.boost(&boost).vec3().unit();
            let angle = angle * (PI / 180.0);
            let polarization = Vec3::new(angle.cos(), angle.sin(), 0.0);
            (
                Angles::project(&direction, &y, &z, false),
                polarization_phi(beam, &y, &polarization),
            )
        } else {
            let geometry = Geometry::new(beam, recoil, first, second, Frame::LabNormalUnitX);
            let at_zero = polarization_phi(beam, &geometry.y, &Vec3::new(1.0, 0.0, 0.0));
            (geometry.angles, angle * 0.017_453_293 + at_zero)
        };
        let Angles { costheta, phi } = angles;
        let fraction = self.fraction(fraction)?;
        let theta = costheta.acos();
        let ct2 = costheta.powi(2);
        let st2 = theta.sin().powi(2);
        let sin2theta = (2.0 * theta).sin();
        let twice_phi = 2.0 * &phi;
        let twice_big = 2.0 * big_phi;
        let c = 2.0_f64.sqrt() * &sin2theta * phi.cos();
        let d = &st2 * twice_phi.cos();
        let w0 = 0.5 * (1.0 - &r0) + 0.5 * (3.0 * r0 - 1.0) * &ct2 - &c * r1 - &d * r2;
        let w1 = &st2 * r3 + &ct2 * r4 - c * r5 - d * r6;
        let w2 = 2.0_f64.sqrt() * sin2theta * phi.sin() * r7 + st2 * twice_phi.sin() * r8;
        let w = (w0 - &fraction * twice_big.cos() * w1 - fraction * twice_big.sin() * w2)
            * (3.0 / (4.0 * PI));
        Ok(w.norm_sqr().sqrt().sqrt())
    }
}

fn cg(a: u32, ma: i32, b: u32, mb: i32, c: u32, mc: i32) -> f64 {
    clebsch_gordan(
        J::int(a),
        M::int(ma),
        J::int(b),
        M::int(mb),
        J::int(c),
        M::int(mc),
    )
}

fn breakup(parent: &Expr, first: &Expr, second: &Expr) -> Expr {
    let s = parent.powi(2);
    let lambda = (&s - (first + second).powi(2)) * (s - (first - second).powi(2));
    lambda.norm_sqr().sqrt().sqrt() / (2.0 * parent)
}

fn breit_wigner(pole: &Expr, width: &Expr, mass: &Expr, running_width: &Expr) -> Expr {
    (pole * width / AMPTOOLS_PI).sqrt()
        / complex(pole.powi(2) - mass.powi(2), -pole * running_width)
}

#[derive(Clone, Copy)]
enum Frame {
    LabNormal,
    LabNormalUnitX,
    Helicity,
    GottfriedJackson,
}

struct Angles {
    costheta: Expr,
    phi: Expr,
}

impl Angles {
    fn project(momentum: &Vec3, y: &Vec3, z: &Vec3, unit_x: bool) -> Self {
        let x = y.cross(z);
        let x = if unit_x { x.unit() } else { x };
        let local = Vec3::new(momentum.dot(&x), momentum.dot(y), momentum.dot(z));
        Self {
            costheta: local.pz() / local.mag(),
            phi: atan2(local.py(), local.px()),
        }
    }
}

struct Geometry {
    y: Vec3,
    angles: Angles,
}

impl Geometry {
    fn new(beam: &Vec4, recoil: &Vec4, first: &Vec4, second: &Vec4, frame: Frame) -> Self {
        let boost = -(first + second).beta();
        let beam_rest = beam.boost(&boost).vec3();
        let recoil_rest = recoil.boost(&boost).vec3();
        let (y, z) = match frame {
            Frame::LabNormal | Frame::LabNormalUnitX => (
                beam.vec3().cross(&-recoil.vec3()).unit(),
                -recoil_rest.unit(),
            ),
            Frame::Helicity => (
                beam_rest.cross(&-recoil_rest.clone()).unit(),
                -recoil_rest.unit(),
            ),
            Frame::GottfriedJackson => (recoil_rest.cross(&beam_rest).unit(), beam_rest.unit()),
        };
        let angles = Angles::project(
            &first.boost(&boost).vec3(),
            &y,
            &z,
            matches!(frame, Frame::LabNormalUnitX),
        );
        Self { y, angles }
    }
}

fn polarization_phi(beam: &Vec4, y: &Vec3, epsilon: &Vec3) -> Expr {
    atan2(y.dot(epsilon), beam.vec3().unit().dot(&epsilon.cross(y)))
}
