//! Paths for merged data from a `GlueX` analysis production.

use std::{
    collections::BTreeSet,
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
        runs.map_or_else(
            || discover_paths(&directory, stem),
            |runs| requested_paths(&directory, stem, runs),
        )
    }
}

/// A failed dataset path lookup.
#[derive(Debug, Error)]
pub enum DatasetPathError {
    /// The input does not identify a production dataset stem.
    #[error("invalid dataset stem {0:?}. Use the tree_ name without a directory or .root")]
    InvalidStem(String),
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

fn requested_paths(
    directory: &Path,
    stem: &str,
    runs: &[RunNumber],
) -> Result<Vec<PathBuf>, DatasetPathError> {
    if !fs::metadata(directory)
        .map_err(|error| access_error(directory, error))?
        .is_dir()
    {
        return Err(access_error(directory, io::ErrorKind::NotADirectory.into()));
    }
    runs.iter()
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|run| {
            if !(0..=999_999).contains(&run) {
                return Err(DatasetPathError::InvalidRun(run));
            }
            let path = directory.join(format!("{stem}_{run:06}.root"));
            if !fs::metadata(&path)
                .map_err(|error| access_error(&path, error))?
                .is_file()
            {
                return Err(access_error(
                    &path,
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "expected a regular merged data file",
                    ),
                ));
            }
            Ok(path)
        })
        .collect()
}

fn discover_paths(directory: &Path, stem: &str) -> Result<Vec<PathBuf>, DatasetPathError> {
    let entries = fs::read_dir(directory).map_err(|error| access_error(directory, error))?;
    let prefix = format!("{stem}_");
    let mut paths = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| access_error(directory, error))?;
        let name = entry.file_name();
        // Sorting these fixed-width filenames is equivalent to sorting the run numbers.
        let matches = name
            .to_str()
            .and_then(|name| name.strip_prefix(&prefix))
            .and_then(|suffix| suffix.strip_suffix(".root"))
            .is_some_and(is_run_suffix);
        if !matches {
            continue;
        }
        let path = entry.path();
        let kind = entry
            .file_type()
            .map_err(|error| access_error(&path, error))?;
        if kind.is_file() || (kind.is_symlink() && links_to_file(&path)?) {
            paths.push(path);
        }
    }
    paths.sort_unstable();
    Ok(paths)
}

fn links_to_file(path: &Path) -> Result<bool, DatasetPathError> {
    match fs::metadata(path) {
        Ok(metadata) => Ok(metadata.is_file()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(access_error(path, error)),
    }
}
