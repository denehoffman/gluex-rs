//! ReactionFilter topology and analysis channels.

mod reaction_filter;

use std::{collections::BTreeMap, path::Path};

use laddu::prelude::{Channel, Vec4};
pub use reaction_filter::ReactionError;

use crate::Particle;

/// A particle line in the resolved reaction.
#[derive(Clone, Debug)]
pub struct ReactionSlot {
    name: String,
    particle: Option<Particle>,
    missing: bool,
    position: Option<(usize, usize)>,
}

impl ReactionSlot {
    /// Name used for the channel edge and its default dataset column.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// `GlueX` particle definition, or no species for an inclusive `m0` slot.
    #[must_use]
    pub const fn particle(&self) -> Option<Particle> {
        self.particle
    }

    /// Whether the authored step marks this particle as missing.
    #[must_use]
    pub const fn missing(&self) -> bool {
        self.missing
    }

    /// Zero-based `ReactionFilter` step and final-particle index, where applicable.
    #[must_use]
    pub const fn position(&self) -> Option<(usize, usize)> {
        self.position
    }
}

/// One production or decay step in `ReactionFilter` traversal order.
#[derive(Clone, Debug)]
pub struct ReactionStep {
    parent: Option<String>,
    products: Vec<String>,
    default_decay: bool,
}

impl ReactionStep {
    /// The decaying particle slot, or no parent for the production step.
    #[must_use]
    pub fn parent(&self) -> Option<&str> {
        self.parent.as_deref()
    }

    /// Names of this step's products in resolved order.
    #[must_use]
    pub fn products(&self) -> &[String] {
        &self.products
    }

    /// Whether the pinned `ReactionFilter` defaults supplied this decay.
    #[must_use]
    pub const fn default_decay(&self) -> bool {
        self.default_decay
    }

    fn vertex_name(&self) -> String {
        self.parent
            .as_ref()
            .map_or_else(|| "production".to_owned(), |name| format!("decay_{name}"))
    }

    fn incoming(&self) -> Vec<&str> {
        self.parent()
            .map_or_else(|| vec!["beam", "target"], |parent| vec![parent])
    }
}

/// A resolved `GlueX` photoproduction reaction.
#[derive(Clone, Debug)]
pub struct Reaction {
    number: usize,
    name: Option<String>,
    flags: Option<String>,
    source: String,
    source_path: Option<std::path::PathBuf>,
    slots: Vec<ReactionSlot>,
    steps: Vec<ReactionStep>,
}

impl Reaction {
    /// The numeric `ReactionN` label. Bare reaction text uses 1.
    #[must_use]
    pub const fn number(&self) -> usize {
        self.number
    }

    /// The explicitly supplied `ReactionN:Name`, if present.
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// The authored flag string in its original order.
    #[must_use]
    pub fn flags(&self) -> Option<&str> {
        self.flags.as_deref()
    }

    /// Original reaction or launch-config text.
    #[must_use]
    pub fn source(&self) -> &str {
        &self.source
    }

    /// The config path, when read from a file.
    #[must_use]
    pub fn source_path(&self) -> Option<&Path> {
        self.source_path.as_deref()
    }

    /// Slots in production and decay order, starting with the beam and target.
    #[must_use]
    pub fn slots(&self) -> &[ReactionSlot] {
        &self.slots
    }

    /// Production followed by the resolved decay steps.
    #[must_use]
    pub fn steps(&self) -> &[ReactionStep] {
        &self.steps
    }

    /// Build a laddu analysis channel using canonical column names and a stationary target.
    ///
    /// Explicit bindings take precedence, including for the target and missing particles.
    /// Decaying and missing particles use four-momentum conservation when unbound.
    ///
    /// # Errors
    /// Returns an error for an unknown binding or when a momentum cannot be resolved.
    pub fn to_laddu(&self, bindings: &BTreeMap<String, Vec4>) -> Result<Channel, ReactionError> {
        let mut channel = Channel::new(
            self.name
                .clone()
                .unwrap_or_else(|| format!("Reaction{}", self.number)),
        );
        let mut bindings = bindings.clone();
        for slot in &self.slots {
            let name = slot.name();
            let decays = self.steps.iter().any(|step| step.parent() == Some(name));
            let mut edge = channel.edge(name);
            if let Some(particle) = slot.particle() {
                edge.properties(&particle.laddu_properties());
            }
            if let Some(binding) = bindings.remove(name) {
                edge.p4(binding);
            } else if let ("target", Some(particle)) = (name, slot.particle()) {
                edge.p4(Vec4::new(particle.particle_mass(), 0.0, 0.0, 0.0));
            } else if !slot.missing() && !decays {
                edge.event_p4(name);
            }
        }
        if let Some((name, _)) = bindings.first_key_value() {
            return Err(ReactionError::Channel(format!(
                "unknown momentum binding `{name}`"
            )));
        }
        for step in &self.steps {
            channel
                .vertex(step.vertex_name())
                .incoming(step.incoming())
                .outgoing(step.products())
                .validate()
                .map_err(|error| {
                    ReactionError::Channel(format!("vertex `{}`: {error}", step.vertex_name()))
                })?;
        }
        resolve_momenta(&mut channel, &self.steps)?;
        Ok(channel)
    }
}

fn resolve_momenta(channel: &mut Channel, steps: &[ReactionStep]) -> Result<(), ReactionError> {
    loop {
        let mut first_error = None;
        let mut inferred = None;
        for step in steps {
            let vertex = step.vertex_name();
            let incoming = step.incoming();
            let mut resolved = Vec::new();
            let mut unresolved = Vec::new();
            for edge in incoming
                .iter()
                .copied()
                .chain(step.products.iter().map(String::as_str))
            {
                match channel.p4(edge) {
                    Ok(p4) => resolved.push((edge, p4)),
                    Err(error) => {
                        first_error.get_or_insert_with(|| {
                            format!("vertex `{vertex}`, edge `{edge}`: {error}")
                        });
                        unresolved.push(edge);
                    }
                }
            }
            if let [edge] = unresolved.as_slice() {
                // Isolate this vertex so laddu can infer its sole unbound edge
                // without walking back into a dependent decay.
                let mut local = Channel::new(&vertex);
                for (name, p4) in resolved {
                    local.edge(name).p4(p4);
                }
                local.edge(*edge);
                local
                    .vertex(&vertex)
                    .incoming(incoming)
                    .outgoing(step.products());
                let p4 = local
                    .p4(edge)
                    .map_err(|error| ReactionError::Channel(error.to_string()))?;
                inferred = Some((*edge, p4));
                break;
            }
        }
        if let Some((edge, p4)) = inferred {
            channel.edge(edge).p4(p4);
        } else {
            return first_error.map_or(Ok(()), |error| Err(ReactionError::Channel(error)));
        }
    }
}
