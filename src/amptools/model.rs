use std::collections::{BTreeMap, HashMap, HashSet};

use laddu::prelude::{CompiledModel, Expr, InitialSpec, Parameter, Vec4, complex};

use super::{AmpToolsConfig, ConfigError, Directive, Reaction, SourceLocation, factors};

#[derive(Clone, Copy, Default)]
struct InitialValue {
    real: f64,
    imaginary: f64,
    real_only: bool,
    fixed: bool,
}

impl InitialValue {
    fn apply(&mut self, directive: &Directive) -> Result<(), ConfigError> {
        let args = &directive.arguments;
        let first = directive.number(&args[4])?;
        let second = directive.number(&args[5])?;
        (self.real, self.imaginary) = match args[3].as_str() {
            "cartesian" => (first, second),
            "polar" => (first * second.cos(), first * second.sin()),
            format => {
                return Err(directive.error(format!("unsupported initialize format {format:?}")));
            }
        };
        for (index, mode) in args[6..].iter().enumerate() {
            match mode.as_str() {
                "floating" => {
                    if index == 1 {
                        self.real_only = false;
                        self.fixed = false;
                    }
                }
                "fixed" => self.fixed = true,
                "real" if index == 1 || second == 0.0 => self.real_only = true,
                "real" => {
                    return Err(
                        directive.error("real initialization requires a zero second component")
                    );
                }
                _ => return Err(directive.error(format!("unknown initialization mode {mode:?}"))),
            }
        }
        Ok(())
    }

    fn coefficient(self, name: &str) -> Expr {
        let free = |suffix, value| {
            Parameter::free(format!("{name}::{suffix}")).with_initial(InitialSpec::Value(value))
        };
        if self.fixed {
            complex(self.real, self.imaginary)
        } else if self.real_only {
            free("re", self.real).into()
        } else {
            complex(free("re", self.real), free("im", self.imaginary))
        }
    }
}

struct Term {
    label: String,
    group: usize,
    coefficient: InitialValue,
    scale: Expr,
    permutations: Vec<Vec<usize>>,
}

struct Translation {
    terms: Vec<Term>,
    indices: HashMap<String, usize>,
    parameters: HashMap<String, Expr>,
}

impl AmpToolsConfig {
    /// Translate every reaction in declaration order, or one selected reaction.
    ///
    /// # Errors
    /// Returns a source-located error for unsupported directives or factors,
    /// invalid parameter and amplitude references, and laddu compilation errors.
    pub fn to_laddu(
        &self,
        reaction: Option<&str>,
    ) -> Result<Vec<(String, CompiledModel)>, ConfigError> {
        self.intensities(reaction)?
            .into_iter()
            .map(|(reaction, intensity)| {
                let model = CompiledModel::from_expr(&intensity)
                    .map_err(|error| reaction.location.error(error.to_string()))?;
                Ok((reaction.name.clone(), model))
            })
            .collect()
    }

    pub(crate) fn intensities(
        &self,
        reaction: Option<&str>,
    ) -> Result<Vec<(&Reaction, Expr)>, ConfigError> {
        let location = SourceLocation {
            path: self.path.clone(),
            line: 1,
        };
        let selected: Vec<_> = match reaction {
            None => self.reactions.iter().collect(),
            Some(name) => vec![
                self.reactions
                    .iter()
                    .find(|value| value.name == name)
                    .ok_or_else(|| location.error(format!("unknown reaction {name:?}")))?,
            ],
        };
        if selected.is_empty() {
            return Err(location.error("config contains no reactions"));
        }
        let translation = Translation::new(self)?;
        selected
            .into_iter()
            .map(|reaction| Ok((reaction, translation.intensity(reaction)?)))
            .collect()
    }
}

fn label(reaction: &str, sum: &str, amplitude: &str) -> String {
    format!("{reaction}::{sum}::{amplitude}")
}

impl Translation {
    fn new(config: &AmpToolsConfig) -> Result<Self, ConfigError> {
        let mut terms = Vec::new();
        let mut indices = HashMap::new();
        let mut parameters = HashMap::new();
        for reaction in &config.reactions {
            for sum in &reaction.sums {
                for amplitude in &sum.amplitudes {
                    let label = label(&reaction.name, &sum.name, &amplitude.name);
                    let group = terms.len();
                    indices.insert(label.clone(), group);
                    terms.push(Term {
                        label,
                        group,
                        coefficient: InitialValue::default(),
                        scale: Expr::from(1.0),
                        permutations: Vec::new(),
                    });
                }
            }
        }
        for directive in &config.directives {
            match directive.keyword.as_str() {
                "parameter" => {
                    let (name, expr) = parameter(directive)?;
                    if parameters.insert(name, expr).is_some() {
                        return Err(directive.error("duplicate parameter"));
                    }
                }
                "fit" | "reaction" | "sum" | "amplitude" | "data" | "bkgnd" | "genmc" | "accmc"
                | "normintfile" | "constrain" | "permute" | "scale" | "initialize" => {}
                "gpudevice" => directive.arity(2..=2)?,
                "keyword" => directive.arity(3..=3)?,
                keyword => {
                    return Err(
                        directive.error(format!("unsupported AmpTools directive {keyword:?}"))
                    );
                }
            }
        }
        let mut translation = Self {
            terms,
            indices,
            parameters,
        };
        for directive in &config.directives {
            let args = &directive.arguments;
            match directive.keyword.as_str() {
                "constrain" => {
                    directive.arity(6..)?;
                    if args.len() % 3 != 0 {
                        return Err(directive.error("constrain requires a list of amplitude names"));
                    }
                    let first = translation.find(directive, &args[..3])?;
                    for name in args[3..].as_chunks::<3>().0 {
                        let other = translation.find(directive, name)?;
                        let a = translation.group(first);
                        let b = translation.group(other);
                        translation.terms[a.max(b)].group = a.min(b);
                    }
                }
                "scale" => {
                    directive.arity(4..=4)?;
                    let index = translation.find(directive, &args[..3])?;
                    translation.terms[index].scale =
                        parameter_or_value(&args[3], &translation.parameters, &directive.location)?;
                }
                "permute" => {
                    directive.arity(5..)?;
                    let index = translation.find(directive, &args[..3])?;
                    let reaction = config
                        .reactions
                        .iter()
                        .find(|reaction| reaction.name == args[0])
                        .expect("amplitude belongs to a known reaction");
                    let permutation = permutation(directive, reaction.particles.len())?;
                    translation.terms[index].permutations.push(permutation);
                }
                _ => {}
            }
        }
        for directive in config
            .directives
            .iter()
            .filter(|line| line.keyword == "initialize")
        {
            directive.arity(6..=8)?;
            let index = translation.find(directive, &directive.arguments[..3])?;
            let group = translation.group(index);
            translation.terms[group].coefficient.apply(directive)?;
        }
        Ok(translation)
    }

    fn find(&self, directive: &Directive, name: &[String]) -> Result<usize, ConfigError> {
        let full_name = name.join("::");
        self.indices
            .get(&full_name)
            .copied()
            .ok_or_else(|| directive.error(format!("unknown amplitude {full_name:?}")))
    }

    fn group(&self, mut index: usize) -> usize {
        while self.terms[index].group != index {
            index = self.terms[index].group;
        }
        index
    }

    fn intensity(&self, reaction: &Reaction) -> Result<Expr, ConfigError> {
        if reaction.sums.iter().all(|sum| sum.amplitudes.is_empty()) {
            return Err(reaction.location.error("reaction contains no amplitudes"));
        }
        let implicit = implicit_permutations(&reaction.particles);
        let p4s: Vec<_> = std::iter::once(Vec4::event("beam"))
            .chain((1..reaction.particles.len()).map(|i| Vec4::event(&format!("final_{i}"))))
            .collect();
        let mut intensity = Expr::from(0.0);
        for sum in &reaction.sums {
            let mut coherent = Expr::from(0.0);
            for amplitude in &sum.amplitudes {
                let label = label(&reaction.name, &sum.name, &amplitude.name);
                let index = self.indices[&label];
                let term = &self.terms[index];
                let shared = &self.terms[self.group(index)];
                let coefficient = shared.coefficient.coefficient(&shared.label);
                let mut seen = HashSet::new();
                let mut combined = Expr::from(0.0);
                for order in implicit.iter().chain(&term.permutations) {
                    if !seen.insert(order) {
                        continue;
                    }
                    let vectors: Vec<_> = order.iter().map(|index| &p4s[*index]).collect();
                    let mut product = Expr::from(1.0);
                    for factor in &amplitude.factors {
                        product *= factors::build(factor, &vectors, order, &self.parameters)?;
                    }
                    combined += product;
                }
                let count = u32::try_from(seen.len())
                    .map_err(|_| reaction.location.error("too many permutations"))?;
                let normalization = f64::from(count).sqrt();
                coherent += (coefficient * &term.scale * combined / normalization).tagged(label);
            }
            intensity += coherent.norm_sqr();
        }
        Ok(intensity)
    }
}

fn parameter(directive: &Directive) -> Result<(String, Expr), ConfigError> {
    directive.arity(2..=5)?;
    let args = &directive.arguments;
    let name = &args[0];
    let initial = directive.number(&args[1])?;
    let free = Parameter::free(name.clone()).with_initial(InitialSpec::Value(initial));
    let expr = match &args[2..] {
        [] => free.into(),
        [kind] if kind == "floating" => free.into(),
        [kind] if kind == "fixed" => Expr::from(initial),
        [kind, lower, upper] if kind == "bounded" => {
            let lower = directive.number(lower)?;
            let upper = directive.number(upper)?;
            if lower > initial || initial > upper {
                return Err(directive.error("parameter initial value must be within its bounds"));
            }
            free.with_bounds(lower, upper).into()
        }
        [kind, ..] if kind == "gaussian" => return Err(directive.error(
            "gaussian parameters require a likelihood penalty and cannot be represented by a laddu model alone",
        )),
        _ => return Err(directive.error("expected a floating, fixed, or bounded parameter")),
    };
    Ok((name.clone(), expr))
}

pub(super) fn parameter_or_value(
    value: &str,
    parameters: &HashMap<String, Expr>,
    location: &SourceLocation,
) -> Result<Expr, ConfigError> {
    if let Some(name) = value
        .strip_prefix('[')
        .and_then(|name| name.strip_suffix(']'))
    {
        return parameters
            .get(name)
            .cloned()
            .ok_or_else(|| location.error(format!("unknown parameter {name:?}")));
    }
    value
        .parse::<f64>()
        .ok()
        .filter(|x| x.is_finite())
        .map(Expr::from)
        .ok_or_else(|| {
            location.error(format!(
                "expected a finite number or [parameter], got {value:?}"
            ))
        })
}

fn permutation(directive: &Directive, count: usize) -> Result<Vec<usize>, ConfigError> {
    directive.arity(count + 3..=count + 3)?;
    let mut seen = HashSet::new();
    directive.arguments[3..]
        .iter()
        .map(|value| {
            value
                .parse::<usize>()
                .ok()
                .filter(|index| *index < count && seen.insert(*index))
                .ok_or_else(|| {
                    directive.error(format!("invalid or repeated permutation index {value:?}"))
                })
        })
        .collect()
}

fn implicit_permutations(particles: &[String]) -> Vec<Vec<usize>> {
    let mut groups = BTreeMap::<&str, Vec<usize>>::new();
    for (index, particle) in particles.iter().enumerate() {
        groups.entry(particle).or_default().push(index);
    }
    let mut permutations = vec![(0..particles.len()).collect::<Vec<_>>()];
    for slots in groups.values().filter(|slots| slots.len() > 1) {
        let new = permutations
            .iter()
            .flat_map(|previous| {
                slots.iter().enumerate().flat_map(move |(i, &first)| {
                    slots[i + 1..].iter().map(move |&second| {
                        let mut permutation = previous.clone();
                        permutation.swap(first, second);
                        permutation
                    })
                })
            })
            .collect::<Vec<_>>();
        permutations.extend(new);
    }
    permutations
}
