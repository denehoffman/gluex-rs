use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs,
    path::{Path, PathBuf},
};

use heck::ToSnakeCase;
use strum::VariantArray;
use thiserror::Error;

use super::{Reaction, ReactionSlot, ReactionStep};
use crate::Particle;

/// An invalid `ReactionFilter` input or unsupported analysis channel.
#[derive(Debug, Error)]
pub enum ReactionError {
    /// The config path could not be read.
    #[error("could not read ReactionFilter config {path}: {source}")]
    Read {
        /// Config path.
        path: PathBuf,
        /// Filesystem error.
        source: std::io::Error,
    },
    /// Invalid input from a config file.
    #[error("ReactionFilter config {path}: {source}")]
    Config {
        /// Config path.
        path: PathBuf,
        /// Parse or selection error.
        source: Box<Self>,
    },
    /// A malformed or unsupported directive.
    #[error("ReactionFilter line {line}: {message}")]
    Invalid {
        /// One-based source line.
        line: usize,
        /// Description of the invalid input.
        message: String,
    },
    /// The requested reaction could not be chosen.
    #[error("{0}")]
    Selection(String),
    /// The resolved reaction could not be lowered to a channel.
    #[error("ReactionFilter channel: {0}")]
    Channel(String),
}

#[derive(Clone, Copy)]
struct Entry<'a> {
    line: usize,
    text: &'a str,
}

impl<'a> Entry<'a> {
    fn invalid(self, message: impl Into<String>) -> ReactionError {
        ReactionError::Invalid {
            line: self.line,
            message: message.into(),
        }
    }

    fn particle(self, token: &str) -> Result<Particle, ReactionError> {
        token
            .parse::<usize>()
            .ok()
            .and_then(Particle::from_geant3)
            .ok_or_else(|| self.invalid(format!("invalid GlueX particle code `{token}`")))
    }

    fn states(self) -> Result<(&'a str, &'a str), ReactionError> {
        self.text
            .split_once("__")
            .ok_or_else(|| self.invalid("expected `__` between initial and final states"))
    }

    fn products(self, outgoing: &str) -> Result<Vec<Product>, ReactionError> {
        let mut products = Vec::new();
        let mut missing = None;
        for token in outgoing.split('_') {
            if let Some(code) = token.strip_prefix('m') {
                if missing.is_some() {
                    return Err(
                        self.invalid("each step allows only one missing or inclusive particle")
                    );
                }
                missing = Some(Product {
                    particle: self.particle(code)?,
                    missing: true,
                });
            } else {
                let particle = self.known_particle(token)?;
                products.push(Product {
                    particle,
                    missing: false,
                });
            }
        }
        // DReactionStep appends a known missing particle after all detected products.
        products.extend(missing);
        Ok(products)
    }

    fn known_particle(self, token: &str) -> Result<Particle, ReactionError> {
        let particle = self.particle(token)?;
        if particle.is_unknown() {
            return Err(
                self.invalid("an unknown particle is only supported as an inclusive `m0` product")
            );
        }
        Ok(particle)
    }
}

#[derive(Default)]
struct Definition<'a> {
    production: Option<Entry<'a>>,
    name: Option<Entry<'a>>,
    flags: Option<Entry<'a>>,
    decays: BTreeMap<&'a str, Entry<'a>>,
}

impl<'a> Definition<'a> {
    fn set(&mut self, field: &'a str, entry: Entry<'a>) -> Result<(), ReactionError> {
        let old = match field {
            "" => self.production.replace(entry),
            "Name" => self.name.replace(entry),
            "Flags" => self.flags.replace(entry),
            field => {
                let Some(index) = field.strip_prefix("Decay") else {
                    return Err(entry.invalid(format!("unknown reaction directive `{field}`")));
                };
                if index.parse::<usize>().is_err() {
                    return Err(entry.invalid(format!("invalid decay label `{field}`")));
                }
                // Store the original key order used by the upstream parameter map.
                self.decays.insert(index, entry)
            }
        };
        if let Some(previous) = old {
            return Err(entry.invalid(format!(
                "duplicate directive (first declared at line {})",
                previous.line
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct Product {
    particle: Particle,
    missing: bool,
}

struct Decay {
    line: usize,
    products: Vec<Product>,
}

impl Reaction {
    /// Parse a bare production string or select one reaction from config text.
    ///
    /// # Errors
    /// Returns an error if selection is ambiguous or the selected topology is invalid.
    pub fn from_text(text: &str, reaction: Option<usize>) -> Result<Self, ReactionError> {
        let definitions = definitions(text)?;
        let (number, definition) = select(definitions, reaction)?;
        let production = definition.production.ok_or_else(|| {
            ReactionError::Selection(format!("Reaction{number} has no production declaration"))
        })?;
        let (incoming, outgoing) = production.states()?;
        let (beam, target) = incoming
            .split_once('_')
            .ok_or_else(|| production.invalid("expected `beam_target` for photoproduction"))?;
        let beam = production.known_particle(beam)?;
        if beam != Particle::Gamma {
            return Err(production.invalid("the production beam must be a photon (GlueX code 1)"));
        }
        let target = production.known_particle(target)?;
        let products = production.products(outgoing)?;
        let decays = explicit_decays(definition.decays)?;
        Ok(
            Topology::new(beam, target, products, decays)?.into_reaction(
                number,
                definition.name,
                definition.flags,
                text,
            ),
        )
    }

    /// Read one reaction from a `ReactionFilter` config file.
    ///
    /// # Errors
    /// Returns an error if the file cannot be read or the reaction is invalid.
    pub fn from_path(
        path: impl AsRef<Path>,
        reaction: Option<usize>,
    ) -> Result<Self, ReactionError> {
        let path = path.as_ref();
        let text = fs::read_to_string(path).map_err(|source| ReactionError::Read {
            path: path.to_owned(),
            source,
        })?;
        let mut parsed =
            Self::from_text(&text, reaction).map_err(|source| ReactionError::Config {
                path: path.to_owned(),
                source: Box::new(source),
            })?;
        parsed.source_path = Some(path.to_owned());
        Ok(parsed)
    }
}

fn definitions(text: &str) -> Result<BTreeMap<usize, Definition<'_>>, ReactionError> {
    let mut definitions = BTreeMap::<usize, Definition<'_>>::new();
    for (offset, row) in text.lines().enumerate() {
        let text = row.split_once('#').map_or(row, |(config, _)| config).trim();
        if text.is_empty() {
            continue;
        }
        let entry = Entry {
            line: offset + 1,
            text,
        };
        if let Some((number, field, value)) = directive(entry)? {
            definitions.entry(number).or_default().set(field, value)?;
        } else if text.as_bytes()[0].is_ascii_digit() && text.contains("__") {
            definitions.entry(1).or_default().set("", entry)?;
        }
    }
    Ok(definitions)
}

fn directive(entry: Entry<'_>) -> Result<Option<(usize, &str, Entry<'_>)>, ReactionError> {
    let text = entry.text.strip_prefix("-P").unwrap_or(entry.text);
    let Some(body) = text.strip_prefix("Reaction") else {
        return Ok(None);
    };
    if !body.as_bytes().first().is_some_and(u8::is_ascii_digit) {
        return Ok(None);
    }
    let key_end = body
        .find(|c: char| c.is_whitespace() || c == '=')
        .unwrap_or(body.len());
    let (key, value) = body.split_at(key_end);
    let value = value.trim_start().strip_prefix('=').unwrap_or(value).trim();
    let (number, field) = key.split_once(':').unwrap_or((key, ""));
    let number = number
        .parse()
        .map_err(|_| entry.invalid(format!("invalid reaction label `Reaction{key}`")))?;
    if value.is_empty() {
        return Err(entry.invalid(format!("`Reaction{key}` requires a value")));
    }
    Ok(Some((
        number,
        field,
        Entry {
            text: value,
            ..entry
        },
    )))
}

fn select(
    mut definitions: BTreeMap<usize, Definition<'_>>,
    requested: Option<usize>,
) -> Result<(usize, Definition<'_>), ReactionError> {
    if definitions.is_empty() {
        return Err(ReactionError::Selection(
            "no ReactionFilter reactions found".to_owned(),
        ));
    }
    if let Some(number) = requested {
        if let Some(definition) = definitions.remove(&number) {
            return Ok((number, definition));
        }
    } else if definitions.len() == 1 {
        return Ok(definitions.pop_first().expect("one reaction exists"));
    }
    let available = definitions
        .into_iter()
        .map(|(number, definition)| {
            let label = format!("Reaction{number}");
            definition
                .name
                .map_or_else(|| label.clone(), |name| format!("{label} ({})", name.text))
        })
        .collect::<Vec<_>>()
        .join(", ");
    let reason = requested.map_or_else(
        || "specify `reaction=` when the config contains multiple reactions".to_owned(),
        |number| format!("Reaction{number} is absent"),
    );
    Err(ReactionError::Selection(format!(
        "{reason}. Available reactions: {available}"
    )))
}

fn explicit_decays(
    entries: BTreeMap<&str, Entry<'_>>,
) -> Result<HashMap<Particle, VecDeque<Decay>>, ReactionError> {
    let mut decays = HashMap::<_, VecDeque<_>>::new();
    for entry in entries.into_values() {
        let (parent, outgoing) = entry.states()?;
        let parent = entry.known_particle(parent)?;
        decays.entry(parent).or_default().push_back(Decay {
            line: entry.line,
            products: entry.products(outgoing)?,
        });
    }
    Ok(decays)
}

struct Topology {
    slots: Vec<ReactionSlot>,
    steps: Vec<TopologyStep>,
}

struct TopologyStep {
    parent: Option<usize>,
    products: std::ops::Range<usize>,
    default_decay: bool,
}

impl Topology {
    fn new(
        beam: Particle,
        target: Particle,
        products: Vec<Product>,
        mut decays: HashMap<Particle, VecDeque<Decay>>,
    ) -> Result<Self, ReactionError> {
        let initial = |name: &str, particle| ReactionSlot {
            name: name.to_owned(),
            particle: Some(particle),
            missing: false,
            position: None,
        };
        let mut topology = Self {
            slots: vec![initial("beam", beam), initial("target", target)],
            steps: Vec::new(),
        };
        let mut pending = Vec::new();
        topology.add_step(None, products, false, &mut pending);
        while let Some(parent) = pending.pop() {
            let particle = topology.slots[parent]
                .particle
                .expect("only detected particles are expanded");
            if let Some(decay) = decays.get_mut(&particle).and_then(VecDeque::pop_front) {
                topology.add_step(Some(parent), decay.products, false, &mut pending);
            } else if let Some(products) = default_decay(particle) {
                let products = products
                    .iter()
                    .copied()
                    .map(|particle| Product {
                        particle,
                        missing: false,
                    })
                    .collect();
                topology.add_step(Some(parent), products, true, &mut pending);
            }
        }
        if let Some((particle, decay)) = decays
            .iter()
            .filter_map(|(particle, queue)| queue.front().map(|decay| (particle, decay)))
            .min_by_key(|(_, decay)| decay.line)
        {
            return Err(ReactionError::Invalid {
                line: decay.line,
                message: format!("unused decay for {particle}"),
            });
        }
        Ok(topology)
    }

    fn add_step(
        &mut self,
        parent: Option<usize>,
        products: Vec<Product>,
        default_decay: bool,
        pending: &mut Vec<usize>,
    ) {
        let start = self.slots.len();
        let step_index = self.steps.len();
        self.slots
            .extend(products.into_iter().enumerate().map(|(index, product)| {
                let particle = (!product.particle.is_unknown()).then_some(product.particle);
                ReactionSlot {
                    name: String::new(),
                    particle,
                    missing: product.missing,
                    position: particle.map(|_| (step_index, index)),
                }
            }));
        pending.extend(
            (start..self.slots.len())
                .rev()
                .filter(|&index| !self.slots[index].missing),
        );
        self.steps.push(TopologyStep {
            parent,
            products: start..self.slots.len(),
            default_decay,
        });
    }

    fn into_reaction(
        mut self,
        number: usize,
        name: Option<Entry<'_>>,
        flags: Option<Entry<'_>>,
        source: &str,
    ) -> Reaction {
        name_slots(&mut self.slots[2..]);
        let slot_name = |index: usize| self.slots[index].name.clone();
        let steps = self
            .steps
            .into_iter()
            .map(|step| ReactionStep {
                parent: step.parent.map(slot_name),
                products: step.products.map(slot_name).collect(),
                default_decay: step.default_decay,
            })
            .collect();
        Reaction {
            number,
            name: name.map(|entry| entry.text.to_owned()),
            flags: flags.map(|entry| entry.text.to_owned()),
            source: source.to_owned(),
            source_path: None,
            slots: self.slots,
            steps,
        }
    }
}

fn base_name(particle: Option<Particle>) -> String {
    particle.map_or_else(
        || "missing".to_owned(),
        |particle| particle.to_string().to_snake_case(),
    )
}

fn name_slots(slots: &mut [ReactionSlot]) {
    let reserved: HashSet<_> = Particle::VARIANTS
        .iter()
        .map(|&particle| base_name(Some(particle)))
        .collect();
    let mut totals = HashMap::new();
    for slot in slots.iter() {
        *totals.entry(slot.particle).or_insert(0) += 1;
    }
    let mut occurrences = HashMap::new();
    for slot in slots {
        let base = base_name(slot.particle);
        slot.name = if totals[&slot.particle] == 1 {
            base
        } else {
            let occurrence = occurrences.entry(slot.particle).or_insert(0);
            *occurrence += 1;
            let numbered = format!("{base}_{occurrence}");
            if reserved.contains(&numbered) {
                format!("{base}__{occurrence}")
            } else {
                numbered
            }
        };
    }
}

const fn default_decay(particle: Particle) -> Option<&'static [Particle]> {
    use Particle::{
        AntiD0, AntiLambda, AntiProton, D0, Electron, Eta, Gamma, KMinus, KPlus, Lambda, LambdaC,
        Neutron, Pi0, PiMinus, PiPlus, Positron, Proton,
    };
    // halld_recon 5.14.1 (16b97ef46c404d22d6864ddb4fcac53546c2db72).
    Some(match particle {
        Pi0 | Eta => &[Gamma, Gamma],
        Particle::KShort => &[PiMinus, PiPlus],
        Particle::Omega => &[PiMinus, PiPlus, Pi0],
        Particle::EtaPrime => &[PiMinus, PiPlus, Eta],
        Particle::Phi => &[KMinus, KPlus],
        D0 => &[KMinus, PiPlus],
        AntiD0 => &[KPlus, PiMinus],
        Particle::DStar0 => &[D0, Pi0],
        Particle::DStarPlus => &[D0, PiPlus],
        Particle::DStarMinus => &[AntiD0, PiMinus],
        Particle::Jpsi => &[Electron, Positron],
        Lambda => &[PiMinus, Proton],
        AntiLambda => &[PiPlus, AntiProton],
        Particle::SigmaMinus => &[PiMinus, Neutron],
        Particle::Sigma0 => &[Gamma, Lambda],
        Particle::SigmaPlus => &[Pi0, Proton],
        Particle::Xi0 => &[Pi0, Lambda],
        Particle::AntiXi0 => &[Pi0, AntiLambda],
        Particle::XiMinus => &[PiMinus, Lambda],
        Particle::AntiXiPlus => &[PiPlus, AntiLambda],
        Particle::OmegaMinus => &[KMinus, Lambda],
        LambdaC => &[PiPlus, KMinus, Proton],
        Particle::SigmaCPlusPlus => &[PiPlus, LambdaC],
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalogue_codes_and_base_names_are_unique() {
        let names: HashSet<_> = Particle::VARIANTS
            .iter()
            .map(|&particle| base_name(Some(particle)))
            .collect();
        assert_eq!(names.len(), Particle::VARIANTS.len());
        assert!(!names.contains("beam"));
        assert!(!names.contains("target"));
        assert!(!names.contains("missing"));
        for &particle in Particle::VARIANTS {
            assert_eq!(Particle::from_geant3(particle.to_geant3()), Some(particle));
        }
    }

    #[test]
    fn repeated_slots_cannot_collide_with_isotope_names() {
        let reaction = Reaction::from_text("1_14__47_47_47_49", None).unwrap();
        let labels: HashSet<_> = reaction.slots().iter().map(ReactionSlot::name).collect();
        assert_eq!(labels.len(), reaction.slots().len());
    }
}
