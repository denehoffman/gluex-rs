//! `AmpTools` configuration inspection and model translation.

mod factors;
mod model;

use std::{
    collections::{HashMap, HashSet},
    fmt::{self, Display, Formatter},
    fs,
    path::{Path, PathBuf},
};

/// Location of an expanded configuration statement.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(get_all, frozen, module = "gluex.amptools", skip_from_py_object)
)]
pub struct SourceLocation {
    /// Configuration file containing the statement.
    pub path: PathBuf,
    /// One-based line number.
    pub line: usize,
}

impl Display for SourceLocation {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.path.display(), self.line)
    }
}

/// Configuration or model error with its source location.
#[derive(Debug, thiserror::Error)]
#[error("{location}: {message}")]
pub struct ConfigError {
    location: SourceLocation,
    message: String,
}

impl SourceLocation {
    fn error(&self, message: impl Into<String>) -> ConfigError {
        ConfigError {
            location: self.clone(),
            message: message.into(),
        }
    }
}

/// Expanded `AmpTools` directive with its original source location.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(get_all, frozen, module = "gluex.amptools", skip_from_py_object)
)]
pub struct Directive {
    /// `AmpTools` keyword, such as `amplitude`, `data` or `scale`.
    pub keyword: String,
    /// Expanded words following the keyword.
    pub arguments: Vec<String>,
    /// Original file and line, before any definition or loop expansion.
    pub location: SourceLocation,
}

impl Directive {
    fn error(&self, message: impl Into<String>) -> ConfigError {
        self.location.error(message)
    }

    fn arity(&self, allowed: impl std::ops::RangeBounds<usize>) -> Result<(), ConfigError> {
        if allowed.contains(&self.arguments.len()) {
            Ok(())
        } else {
            Err(self.error(format!("wrong number of arguments for {}", self.keyword)))
        }
    }

    fn number(&self, token: &str) -> Result<f64, ConfigError> {
        token
            .parse::<f64>()
            .ok()
            .filter(|x| x.is_finite())
            .ok_or_else(|| self.error(format!("expected a finite number, got {token:?}")))
    }
}

/// A factor multiplied into an `AmpTools` amplitude.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(get_all, frozen, module = "gluex.amptools", skip_from_py_object)
)]
pub struct Factor {
    /// Registered C++ amplitude class name.
    pub class_name: String,
    /// Arguments given to the class.
    pub arguments: Vec<String>,
    /// Location of the `amplitude` directive.
    pub location: SourceLocation,
}

/// A named amplitude inside a coherent sum.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(get_all, frozen, module = "gluex.amptools", skip_from_py_object)
)]
pub struct Amplitude {
    /// Name within the coherent sum.
    pub name: String,
    /// Factors in declaration order.
    pub factors: Vec<Factor>,
}

/// A named group of interfering amplitudes.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(get_all, frozen, module = "gluex.amptools", skip_from_py_object)
)]
pub struct CoherentSum {
    /// Name within the reaction.
    pub name: String,
    /// Location of the `sum` directive.
    pub location: SourceLocation,
    /// Amplitudes in declaration order.
    pub amplitudes: Vec<Amplitude>,
}

/// A reaction and its inputs as declared in an `AmpTools` config.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(get_all, frozen, module = "gluex.amptools", skip_from_py_object)
)]
pub struct Reaction {
    /// Name used by declarations for this reaction.
    pub name: String,
    /// Ordered event particle labels, including the beam at position zero.
    pub particles: Vec<String>,
    /// Location of the `reaction` directive.
    pub location: SourceLocation,
    /// Coherent sums in declaration order.
    pub sums: Vec<CoherentSum>,
    /// Reader declarations, with role in the directive keyword.
    pub datasets: Vec<Directive>,
    /// Optional normalization-integral file directive, including its input flag.
    pub normintfile: Option<Directive>,
}

/// An `AmpTools` configuration with expanded includes, definitions and loops.
#[derive(Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(get_all, frozen, module = "gluex.amptools")
)]
pub struct AmpToolsConfig {
    /// The root configuration file.
    pub path: PathBuf,
    /// The name of the fit, when declared.
    pub fit: Option<String>,
    /// Reactions in declaration order.
    pub reactions: Vec<Reaction>,
    /// Statements after include, definition and loop expansion.
    pub directives: Vec<Directive>,
}

impl AmpToolsConfig {
    /// Read an `AmpTools` config and expand its includes, macros and zipped loops.
    ///
    /// # Errors
    /// Returns a source-located error for unreadable files, invalid expansion,
    /// malformed declarations, or references to nonexistent reactions or sums.
    pub fn new(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref().to_owned();
        let mut directives = load(
            &path,
            &SourceLocation {
                path: path.clone(),
                line: 1,
            },
            &mut HashSet::new(),
        )?;
        for index in 0..directives.len() {
            let directive = &directives[index];
            if directive.keyword == "define" {
                let Some((key, value)) = directive.arguments.split_first() else {
                    return Err(directive.error("wrong number of arguments for define"));
                };
                let key = key.clone();
                let value = value.to_vec();
                for line in &mut directives {
                    if line.keyword == "define" && line.arguments.first() == Some(&key) {
                        continue;
                    }
                    line.arguments = substitute(&line.arguments, &key, &value);
                }
            }
        }
        let mut loops = HashMap::new();
        for directive in directives.iter().filter(|line| line.keyword == "loop") {
            directive.arity(3..)?;
            loops.insert(
                directive.arguments[0].clone(),
                directive.arguments[1..].to_vec(),
            );
        }
        let mut expanded = Vec::new();
        for directive in directives {
            if !matches!(directive.keyword.as_str(), "define" | "loop") {
                expand_loop(directive, &loops, &mut HashSet::new(), &mut expanded)?;
            }
        }
        inspect(path, expanded)
    }

    /// Return the named reaction, or the only reaction when the name is omitted.
    ///
    /// # Errors
    /// Returns an error if the name is unknown or the selection is ambiguous or empty.
    pub fn reaction(&self, name: Option<&str>) -> Result<&Reaction, ConfigError> {
        match self.selected_reactions(name)? {
            [reaction] => Ok(reaction),
            _ => Err(self.selection_error("multiple reactions, specify a name")),
        }
    }

    fn selected_reactions(&self, name: Option<&str>) -> Result<&[Reaction], ConfigError> {
        if self.reactions.is_empty() {
            return Err(self.selection_error("config contains no reactions"));
        }
        let Some(name) = name else {
            return Ok(&self.reactions);
        };
        self.reactions
            .iter()
            .find(|reaction| reaction.name == name)
            .map(std::slice::from_ref)
            .ok_or_else(|| self.selection_error(&format!("unknown reaction {name:?}")))
    }

    fn selection_error(&self, reason: &str) -> ConfigError {
        let location = SourceLocation {
            path: self.path.clone(),
            line: 1,
        };
        if self.reactions.is_empty() {
            return location.error(reason);
        }
        let names = self
            .reactions
            .iter()
            .map(|r| r.name.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        location.error(format!("{reason}. Available reactions: {names}"))
    }
}

fn load(
    path: &Path,
    included_at: &SourceLocation,
    active: &mut HashSet<PathBuf>,
) -> Result<Vec<Directive>, ConfigError> {
    let path = path
        .canonicalize()
        .map_err(|error| included_at.error(format!("{}: {error}", path.display())))?;
    if !active.insert(path.clone()) {
        return Err(included_at.error(format!("cyclic include of {}", path.display())));
    }
    let text = fs::read_to_string(&path)
        .map_err(|error| included_at.error(format!("{}: {error}", path.display())))?;
    let mut result = Vec::new();
    for (index, line) in text.lines().enumerate() {
        let line = line
            .split('#')
            .next()
            .unwrap_or_default()
            .replace("::", " ");
        let mut words = line.split_whitespace();
        let Some(keyword) = words.next() else {
            continue;
        };
        let directive = Directive {
            keyword: keyword.to_owned(),
            arguments: words.map(str::to_owned).collect(),
            location: SourceLocation {
                path: path.clone(),
                line: index + 1,
            },
        };
        if keyword == "include" {
            directive.arity(1..=1)?;
            let target = Path::new(&directive.arguments[0]);
            let relative = path.with_file_name(target);
            // AmpTools resolves against the working directory. Also allow configs
            // to travel with includes next to the file that declares them.
            let target = if target.exists() { target } else { &relative };
            result.extend(load(target, &directive.location, active)?);
        } else {
            result.push(directive);
        }
    }
    active.remove(&path);
    Ok(result)
}

fn substitute(arguments: &[String], key: &str, value: &[String]) -> Vec<String> {
    let mut result = Vec::new();
    for argument in arguments {
        if argument == key {
            result.extend_from_slice(value);
        } else {
            result.push(argument.clone());
        }
    }
    result
}

fn expand_loop(
    directive: Directive,
    loops: &HashMap<String, Vec<String>>,
    active: &mut HashSet<Vec<String>>,
    output: &mut Vec<Directive>,
) -> Result<(), ConfigError> {
    let mut values = directive
        .arguments
        .iter()
        .filter_map(|token| loops.get(token));
    let Some(first) = values.next() else {
        output.push(directive);
        return Ok(());
    };
    if values.any(|values| values.len() != first.len()) {
        return Err(directive.error("loop variables in one statement must have equal lengths"));
    }
    if !active.insert(directive.arguments.clone()) {
        return Err(directive.error("cyclic loop expansion"));
    }
    for i in 0..first.len() {
        let mut expanded = directive.clone();
        for token in &mut expanded.arguments {
            if let Some(values) = loops.get(token) {
                token.clone_from(&values[i]);
            }
        }
        expand_loop(expanded, loops, active, output)?;
    }
    active.remove(&directive.arguments);
    Ok(())
}

fn inspect(path: PathBuf, directives: Vec<Directive>) -> Result<AmpToolsConfig, ConfigError> {
    let mut fit = None;
    let mut reactions = Vec::new();
    let mut indices = HashMap::new();
    for directive in &directives {
        let args = &directive.arguments;
        match directive.keyword.as_str() {
            "fit" => {
                directive.arity(1..=1)?;
                fit = Some(args[0].clone());
            }
            "reaction" => {
                directive.arity(3..)?;
                if indices.insert(args[0].clone(), reactions.len()).is_some() {
                    return Err(directive.error(format!("duplicate reaction {:?}", args[0])));
                }
                reactions.push(Reaction {
                    name: args[0].clone(),
                    particles: args[1..].to_vec(),
                    location: directive.location.clone(),
                    sums: Vec::new(),
                    datasets: Vec::new(),
                    normintfile: None,
                });
            }
            _ => {}
        }
    }
    let reaction_index = |directive: &Directive| {
        let name = &directive.arguments[0];
        indices
            .get(name)
            .copied()
            .ok_or_else(|| directive.error(format!("unknown reaction {name:?}")))
    };
    for directive in &directives {
        let args = &directive.arguments;
        match directive.keyword.as_str() {
            "sum" => {
                directive.arity(2..)?;
                let reaction = &mut reactions[reaction_index(directive)?];
                for name in &args[1..] {
                    if reaction.sums.iter().all(|sum| sum.name != *name) {
                        reaction.sums.push(CoherentSum {
                            name: name.clone(),
                            location: directive.location.clone(),
                            amplitudes: Vec::new(),
                        });
                    }
                }
            }
            "data" | "bkgnd" | "genmc" | "accmc" => {
                directive.arity(2..)?;
                reactions[reaction_index(directive)?]
                    .datasets
                    .push(directive.clone());
            }
            "normintfile" => {
                directive.arity(2..=3)?;
                reactions[reaction_index(directive)?].normintfile = Some(directive.clone());
            }
            _ => {}
        }
    }
    for directive in directives.iter().filter(|line| line.keyword == "amplitude") {
        directive.arity(4..)?;
        let args = &directive.arguments;
        let reaction = &mut reactions[reaction_index(directive)?];
        let sum = reaction
            .sums
            .iter_mut()
            .find(|sum| sum.name == args[1])
            .ok_or_else(|| {
                directive.error(format!("unknown coherent sum {}::{}", args[0], args[1]))
            })?;
        let factor = Factor {
            class_name: args[3].clone(),
            arguments: args[4..].to_vec(),
            location: directive.location.clone(),
        };
        if let Some(amplitude) = sum.amplitudes.iter_mut().find(|amp| amp.name == args[2]) {
            amplitude.factors.push(factor);
        } else {
            sum.amplitudes.push(Amplitude {
                name: args[2].clone(),
                factors: vec![factor],
            });
        }
    }
    Ok(AmpToolsConfig {
        path,
        fit,
        reactions,
        directives,
    })
}
