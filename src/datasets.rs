//! Paths for data and simulation from a `GlueX` production.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    fs, io,
    path::{Path, PathBuf},
};

use thiserror::Error;

use crate::{RunNumber, RunPeriod};

/// A local or mounted `GlueX` analysis production.
#[derive(Clone, Debug)]
pub struct Production {
    root: PathBuf,
    period: RunPeriod,
    version: usize,
}

impl Production {
    /// Specify the storage root, run period, and analysis production version.
    #[must_use]
    pub const fn new(root: PathBuf, period: RunPeriod, version: usize) -> Self {
        Self {
            root,
            period,
            version,
        }
    }

    /// Storage root containing the run-period directories.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Run period of the production.
    #[must_use]
    pub const fn period(&self) -> RunPeriod {
        self.period
    }

    /// Analysis production version.
    #[must_use]
    pub const fn version(&self) -> usize {
        self.version
    }

    /// List merged data files in run order. Pass `None` to discover the available files.
    ///
    /// `stem` is the exact published dataset name, including `tree_` and any flags.
    /// An explicit selection returns one path per distinct requested run.
    ///
    /// # Errors
    /// Returns an error for invalid input, an unavailable dataset directory, or an
    /// unavailable file for an explicitly requested run.
    pub fn data(
        &self,
        stem: &str,
        runs: Option<&[RunNumber]>,
    ) -> Result<Vec<PathBuf>, DatasetPathError> {
        validate_stem(stem)?;
        let directory = self
            .root
            .join(self.period.data_name())
            .join("analysis")
            .join(format!("ver{:02}", self.version))
            .join(stem)
            .join("merged");
        find_paths(&directory, stem, runs)
    }

    /// List accepted MC produced in the per-run `flat_MC` layout.
    ///
    /// # Errors
    /// Returns an error for invalid identifiers, an unavailable directory, or a missing run.
    pub fn accepted_mc(
        &self,
        stem: &str,
        tag: &str,
        runs: Option<&[RunNumber]>,
    ) -> Result<Vec<PathBuf>, DatasetPathError> {
        let (directory, stem) = self.accepted_location(stem, tag)?;
        find_paths(&directory, &stem, runs)
    }

    /// List thrown MC produced in the per-run `flat_MC` layout.
    ///
    /// # Errors
    /// Returns an error for an invalid tag, an unavailable directory, or a missing run.
    pub fn thrown_mc(
        &self,
        tag: &str,
        runs: Option<&[RunNumber]>,
    ) -> Result<Vec<PathBuf>, DatasetPathError> {
        let (directory, stem) = self.thrown_location(tag)?;
        find_paths(&directory, &stem, runs)
    }

    /// Pair accepted and thrown `flat_MC` files by run number, in ascending run order.
    ///
    /// With no run list, both samples must cover exactly the same runs. An explicit
    /// list checks only the requested runs, once per distinct number. This matches
    /// filenames only. The tree reader handles event and combination identities.
    ///
    /// # Errors
    /// Returns an error for invalid identifiers, inaccessible input or missing files.
    /// Missing counterparts are reported together, grouped by sample.
    pub fn linked_mc(
        &self,
        stem: &str,
        tag: &str,
        runs: Option<&[RunNumber]>,
    ) -> Result<Vec<(PathBuf, PathBuf)>, DatasetPathError> {
        let (acc_dir, acc_stem) = self.accepted_location(stem, tag)?;
        let (thrown_dir, thrown_stem) = self.thrown_location(tag)?;
        let runs = runs.map(unique_runs);
        let mut accepted = available_paths(&acc_dir, &acc_stem, runs.as_ref())?;
        let mut thrown = available_paths(&thrown_dir, &thrown_stem, runs.as_ref())?;
        let runs = runs.unwrap_or_else(|| accepted.keys().chain(thrown.keys()).copied().collect());

        let mut pairs = Vec::with_capacity(runs.len());
        let mut missing_accepted = Vec::new();
        let mut missing_thrown = Vec::new();
        for run in runs {
            match (accepted.remove(&run), thrown.remove(&run)) {
                (Some(a), Some(t)) => pairs.push((a, t)),
                (None, Some(_)) => missing_accepted.push(run),
                (Some(_), None) => missing_thrown.push(run),
                (None, None) => {
                    missing_accepted.push(run);
                    missing_thrown.push(run);
                }
            }
        }
        if !missing_accepted.is_empty() || !missing_thrown.is_empty() {
            let mut message = format!("incomplete MC pairs for {acc_stem}");
            if !missing_accepted.is_empty() {
                let _ = write!(message, ". Missing accepted runs {missing_accepted:?}");
            }
            if !missing_thrown.is_empty() {
                let _ = write!(message, ". Missing thrown runs {missing_thrown:?}");
            }
            return Err(access_error(
                &self.mc_directory(),
                io::Error::new(io::ErrorKind::NotFound, message),
            ));
        }
        Ok(pairs)
    }

    fn accepted_location(
        &self,
        stem: &str,
        tag: &str,
    ) -> Result<(PathBuf, String), DatasetPathError> {
        validate_stem(stem)?;
        validate_tag(tag)?;
        let stem = format!("{stem}_{tag}");
        Ok((self.mc_directory().join("trees").join(&stem), stem))
    }

    fn thrown_location(&self, tag: &str) -> Result<(PathBuf, String), DatasetPathError> {
        validate_tag(tag)?;
        Ok((
            self.mc_directory().join("thrown"),
            format!("tree_thrown_{tag}"),
        ))
    }

    fn mc_directory(&self) -> PathBuf {
        self.root
            .join(self.period.data_name())
            .join("flat_MC")
            .join(format!("ver{:02}", self.version))
    }
}

/// A failed dataset path lookup.
#[derive(Debug, Error)]
pub enum DatasetPathError {
    /// The input does not identify a production dataset stem.
    #[error("invalid dataset stem {0:?}. Use the tree_ name without a directory or .root")]
    InvalidStem(String),
    /// The MC campaign tag cannot identify a single path component.
    #[error("invalid MC tag {0:?}. Use the campaign tag without a directory or .root")]
    InvalidTag(String),
    /// The run number cannot be written in the six-digit filename format.
    #[error("run number {0} does not fit a six-digit dataset filename")]
    InvalidRun(RunNumber),
    /// An error accessing a dataset directory or file.
    #[error("{}: {source}", path.display())]
    Access {
        /// Path that failed.
        path: PathBuf,
        /// Filesystem error.
        source: io::Error,
    },
}

fn validate_tag(tag: &str) -> Result<(), DatasetPathError> {
    if tag.trim().is_empty()
        || matches!(tag, "." | "..")
        || tag.contains(['/', '\\', '\0'])
        || tag.to_ascii_lowercase().ends_with(".root")
    {
        return Err(DatasetPathError::InvalidTag(tag.to_owned()));
    }
    Ok(())
}

fn find_paths(
    directory: &Path,
    stem: &str,
    runs: Option<&[RunNumber]>,
) -> Result<Vec<PathBuf>, DatasetPathError> {
    let runs = runs.map(unique_runs);
    let paths = available_paths(directory, stem, runs.as_ref())?;
    if let Some(run) = runs
        .into_iter()
        .flatten()
        .find(|run| !paths.contains_key(run))
    {
        let path = directory.join(format!("{stem}_{run:06}.root"));
        return Err(access_error(&path, io::ErrorKind::NotFound.into()));
    }
    Ok(paths.into_values().collect())
}

fn access_error(path: &Path, source: io::Error) -> DatasetPathError {
    DatasetPathError::Access {
        path: path.to_owned(),
        source,
    }
}

fn is_run_suffix(suffix: &str) -> bool {
    suffix.len() == 6 && suffix.bytes().all(|byte| byte.is_ascii_digit())
}

fn validate_stem(stem: &str) -> Result<(), DatasetPathError> {
    if !stem.starts_with("tree_")
        || stem.len() == "tree_".len()
        || stem.contains(['/', '\\', '\0'])
        || Path::new(stem)
            .extension()
            .is_some_and(|extension| extension.eq_ignore_ascii_case("root"))
    {
        return Err(DatasetPathError::InvalidStem(stem.to_owned()));
    }
    Ok(())
}

fn unique_runs(runs: &[RunNumber]) -> BTreeSet<RunNumber> {
    runs.iter().copied().collect()
}

fn available_paths(
    directory: &Path,
    stem: &str,
    runs: Option<&BTreeSet<RunNumber>>,
) -> Result<BTreeMap<RunNumber, PathBuf>, DatasetPathError> {
    let Some(runs) = runs else {
        return discover_paths(directory, stem);
    };
    if !fs::metadata(directory)
        .map_err(|error| access_error(directory, error))?
        .is_dir()
    {
        return Err(access_error(directory, io::ErrorKind::NotADirectory.into()));
    }
    let mut paths = BTreeMap::new();
    for &run in runs {
        if !(0..=999_999).contains(&run) {
            return Err(DatasetPathError::InvalidRun(run));
        }
        let path = directory.join(format!("{stem}_{run:06}.root"));
        match fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => {
                paths.insert(run, path);
            }
            Ok(_) => {
                return Err(access_error(
                    &path,
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "expected a regular merged data file",
                    ),
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(access_error(&path, error)),
        }
    }
    Ok(paths)
}

fn discover_paths(
    directory: &Path,
    stem: &str,
) -> Result<BTreeMap<RunNumber, PathBuf>, DatasetPathError> {
    let entries = fs::read_dir(directory).map_err(|error| access_error(directory, error))?;
    let prefix = format!("{stem}_");
    let mut paths = BTreeMap::new();
    for entry in entries {
        let entry = entry.map_err(|error| access_error(directory, error))?;
        let name = entry.file_name();
        let Some(run) = name
            .to_str()
            .and_then(|name| name.strip_prefix(&prefix))
            .and_then(|suffix| suffix.strip_suffix(".root"))
            .filter(|suffix| is_run_suffix(suffix))
            .and_then(|suffix| suffix.parse().ok())
        else {
            continue;
        };
        let path = entry.path();
        let kind = entry
            .file_type()
            .map_err(|error| access_error(&path, error))?;
        if kind.is_file() || (kind.is_symlink() && links_to_file(&path)?) {
            paths.insert(run, path);
        }
    }
    Ok(paths)
}

fn links_to_file(path: &Path) -> Result<bool, DatasetPathError> {
    match fs::metadata(path) {
        Ok(metadata) => Ok(metadata.is_file()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(access_error(path, error)),
    }
}
