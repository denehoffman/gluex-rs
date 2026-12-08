use std::{
    fs::File,
    io::{self, BufRead, BufReader},
    path::{Path, PathBuf},
};

use laddu::prelude::{Estimate, LikelihoodError};
use pdg_rs::{Pdg, PdgMeasurementValueRow};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

/// Errors when opening a PDG snapshot or resolving a pinned value.
#[derive(Debug, Error)]
pub enum PdgSourceError {
    /// Only a full, edition-qualified identifier is accepted.
    #[error("expected a PDG identifier with its edition as PDGID/YYYY, got {0:?}")]
    InvalidIdentifier(String),
    /// The snapshot contains no numeric row for the requested identifier and edition.
    #[error("PDG quantity {0} is unavailable in this snapshot")]
    MissingQuantity(String),
    /// The quantity has more than one possible value.
    #[error("PDG quantity {0} has several values in this snapshot")]
    AmbiguousQuantity(String),
    /// Measurements in the SQLite schema are tied to the snapshot's own edition.
    #[error("PDG measurement rows belong to the snapshot edition {snapshot}, got {requested}")]
    MeasurementEdition {
        /// Edition requested by the measurement identifier.
        requested: String,
        /// Edition of the SQLite snapshot.
        snapshot: String,
    },
    /// A pinned reference was issued for different snapshot contents.
    #[error("the saved measurement belongs to a different PDG snapshot")]
    SnapshotMismatch,
    /// The reference does not match a measurement value under the pinned quantity.
    #[error("no measurement matching {pdgid}, measurement {measurement_id}, value {value_id}")]
    MissingMeasurement {
        /// The edition-qualified quantity.
        pdgid: String,
        /// Snapshot-local measurement row ID.
        measurement_id: i64,
        /// Snapshot-local value row ID.
        value_id: i64,
    },
    /// Saved measurement data could not be read or written as JSON.
    #[error("invalid PDG measurement JSON: {0}")]
    MeasurementJson(#[from] serde_json::Error),
    /// The value is missing or represents a limit or range.
    #[error("PDG value {0} is not a numerical point estimate")]
    NotPointEstimate(String),
    /// The errors cannot be represented by one standard uncertainty.
    #[error("PDG value {0} has asymmetric or one-sided uncertainties")]
    AsymmetricUncertainty(String),
    /// The value or standard uncertainty could not be represented in laddu.
    #[error(transparent)]
    Estimate(#[from] LikelihoodError),
    /// Snapshot content cannot be read.
    #[error(transparent)]
    Io(#[from] io::Error),
    /// Error opening or querying the PDG database.
    #[error(transparent)]
    Database(#[from] pdg_rs::PdgError),
}

/// Release metadata and a content digest identifying a fixed PDG snapshot.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "gluex.pdg", frozen, get_all, skip_from_py_object)
)]
pub struct PdgSnapshot {
    /// The snapshot's edition year.
    pub edition: String,
    /// The release ID stored by PDG.
    pub data_release: Option<String>,
    /// The timestamp string stored by PDG.
    pub data_release_timestamp: Option<String>,
    /// The citation for the release.
    pub citation: Option<String>,
    /// SHA-256 digest of the SQLite file.
    pub sha256: String,
}

/// An exact PDG summary or Listings quantity resolved in one edition.
#[derive(Clone, Debug, Serialize)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "gluex.pdg", frozen, get_all, skip_from_py_object)
)]
pub struct PdgQuantity {
    /// Edition-qualified identifier.
    pub pdgid: String,
    /// Edition of this numeric value.
    pub edition: String,
    /// Snapshot containing this value.
    pub snapshot: PdgSnapshot,
    /// PDG's description of the quantity.
    pub description: String,
    /// PDG property type, such as a branching fraction or ratio.
    pub data_type: String,
    /// PDG value kind, such as fitted data or a weighted average.
    pub value_type: String,
    /// Units in which the numerical values are expressed.
    pub units: String,
    /// Numerical value or limit, if defined.
    pub value: Option<f64>,
    /// Positive uncertainty, if defined.
    pub error_positive: Option<f64>,
    /// Negative uncertainty, if defined.
    pub error_negative: Option<f64>,
    /// Type of limit or range, if defined.
    pub limit_type: Option<String>,
    /// Confidence level of a limit, if defined.
    pub confidence_level: Option<f64>,
    /// Display-ready value text from PDG.
    pub display_value_text: String,
}

impl PdgQuantity {
    /// Converts the point value and its symmetric uncertainty to a laddu estimate.
    /// Repeated conversions of the same quantity and snapshot share an uncertainty source.
    ///
    /// # Errors
    /// Rejects absent values, limits, ranges, and asymmetric or invalid uncertainties.
    pub fn to_laddu(&self) -> Result<Estimate, PdgSourceError> {
        let mut identity = Sha256::new();
        identity.update(b"gluex.pdg.quantity\0");
        identity.update(&self.snapshot.sha256);
        identity.update(&self.pdgid);
        point_estimate(
            &self.pdgid,
            self.value,
            self.limit_type.as_deref(),
            [self.error_positive, self.error_negative],
            identity,
        )
    }
}

/// One value reported by an individual publication in the PDG Listings.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(
    feature = "python",
    allow(
        clippy::unsafe_derive_deserialize,
        reason = "PyO3 alone generates the unsafe wrappers for these owned data fields"
    )
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "gluex.pdg", frozen, get_all, skip_from_py_object)
)]
pub struct PdgMeasurement {
    /// Snapshot that owns these row IDs.
    pub snapshot: PdgSnapshot,
    /// Edition-qualified Listings quantity.
    pub pdgid: String,
    /// Snapshot-local measurement row key.
    pub measurement_id: i64,
    /// Snapshot-local value row key.
    pub value_id: i64,
    /// PDG publication label.
    pub document_id: String,
    /// Publication title, when recorded.
    pub title: Option<String>,
    /// Publication venue or collaboration, when recorded.
    pub publication_name: Option<String>,
    /// Publication year, when recorded.
    pub publication_year: Option<isize>,
    /// DOI, when recorded.
    pub doi: Option<String>,
    /// INSPIRE record identifier, when recorded.
    pub inspire_id: Option<String>,
    /// Label of the specific value column in a multi-value measurement.
    pub column_name: Option<String>,
    /// Comment in the PDG Listings.
    pub comment: Option<String>,
    /// Units, when defined.
    pub units: Option<String>,
    /// Numerical value or limit, if defined.
    pub value: Option<f64>,
    /// Positive uncertainty, if defined.
    pub error_positive: Option<f64>,
    /// Negative uncertainty, if defined.
    pub error_negative: Option<f64>,
    /// Type of limit or range, if defined.
    pub limit_type: Option<String>,
    /// Confidence level, if defined.
    pub confidence_level: Option<f64>,
    /// Display-ready value text from PDG, when defined.
    pub display_value_text: Option<String>,
}

impl PdgMeasurement {
    /// Converts the point value and its symmetric uncertainty to a laddu estimate.
    /// Repeated conversions of the same pinned measurement share an uncertainty source.
    ///
    /// # Errors
    /// Rejects absent values, limits, ranges, and asymmetric or invalid uncertainties.
    pub fn to_laddu(&self) -> Result<Estimate, PdgSourceError> {
        let mut identity = Sha256::new();
        identity.update(b"gluex.pdg.measurement\0");
        identity.update(&self.snapshot.sha256);
        identity.update(self.measurement_id.to_be_bytes());
        identity.update(self.value_id.to_be_bytes());
        identity.update(&self.pdgid);
        point_estimate(
            &self.pdgid,
            self.value,
            self.limit_type.as_deref(),
            [self.error_positive, self.error_negative],
            identity,
        )
    }

    /// Serialize the measurement, its citation, and the identifiers needed to restore it.
    ///
    /// # Errors
    /// Returns an error if JSON serialization fails.
    pub fn to_json(&self) -> Result<String, PdgSourceError> {
        Ok(serde_json::to_string(self)?)
    }

    /// Load a saved measurement, optionally verifying it against the original snapshot.
    ///
    /// # Errors
    /// Returns an error for invalid JSON, a different snapshot, or unmatched identifiers.
    pub fn from_json(text: &str, source: Option<&PdgSource>) -> Result<Self, PdgSourceError> {
        let saved = serde_json::from_str(text)?;
        match source {
            Some(source) => source.restore_measurement(&saved),
            None => Ok(saved),
        }
    }
}

fn point_estimate(
    pdgid: &str,
    value: Option<f64>,
    limit: Option<&str>,
    errors: [Option<f64>; 2],
    identity: Sha256,
) -> Result<Estimate, PdgSourceError> {
    let Some(value) = value.filter(|_| limit.is_none()) else {
        return Err(PdgSourceError::NotPointEstimate(pdgid.to_owned()));
    };
    match errors {
        [None, None] => Ok(Estimate::central(value)?),
        [Some(positive), Some(negative)] if positive.to_bits() == negative.to_bits() => {
            let mut bytes = [0; 8];
            bytes.copy_from_slice(&identity.finalize()[..8]);
            // laddu allocates automatic uncertainty IDs in the upper half of u64.
            let source_id = u64::from_be_bytes(bytes) & (u64::MAX >> 1);
            Ok(
                Estimate::with_source_id(value, Vec::new(), Some(source_id))?
                    .with_standard_error(positive)?,
            )
        }
        _ => Err(PdgSourceError::AsymmetricUncertainty(pdgid.to_owned())),
    }
}

/// Read-only handle to one local PDG SQLite snapshot.
#[derive(Debug)]
pub struct PdgSource {
    database: Pdg,
    snapshot: PdgSnapshot,
}

impl PdgSource {
    /// Opens an explicit snapshot path, a configured local path, or the default cache.
    ///
    /// With `download` enabled, a missing file is populated with the default snapshot.
    /// Use an unchanging SQLite snapshot for the duration of this handle.
    ///
    /// # Errors
    /// Returns an error if downloading, verifying, opening, or reading the file fails.
    pub fn open(snapshot: Option<&Path>, download: bool) -> Result<Self, PdgSourceError> {
        let database = match (snapshot, download) {
            (snapshot, true) => Pdg::open_cached_or_download(snapshot)?,
            (Some(path), false) => Pdg::open_path(path)?,
            (None, false) => Pdg::open_cached()?,
        };
        Self::from_database(database)
    }

    fn from_database(database: Pdg) -> Result<Self, PdgSourceError> {
        let info = database.database_info();
        let mut hash = Sha256::new();
        let mut reader = BufReader::new(File::open(database.database_path())?);
        loop {
            let buffer = reader.fill_buf()?;
            if buffer.is_empty() {
                break;
            }
            hash.update(buffer);
            let read = buffer.len();
            reader.consume(read);
        }
        let snapshot = PdgSnapshot {
            edition: info.edition.clone(),
            data_release: info.data_release.clone(),
            data_release_timestamp: info.data_release_timestamp.clone(),
            citation: info.citation.clone(),
            sha256: hex::encode(hash.finalize()),
        };
        Ok(Self { database, snapshot })
    }

    /// Returns the opened file's path.
    #[must_use]
    pub fn path(&self) -> PathBuf {
        self.database.database_path().to_owned()
    }

    /// Returns the snapshot identity and release metadata.
    #[must_use]
    pub const fn snapshot(&self) -> &PdgSnapshot {
        &self.snapshot
    }

    /// Returns the unique summary value or sole Listings value for a pinned quantity.
    ///
    /// # Errors
    /// Returns an error for invalid identifiers and missing or ambiguous values.
    pub fn quantity(&self, id: &str) -> Result<PdgQuantity, PdgSourceError> {
        let (pdgid, edition) = parse_identifier(id)?;
        let metadata = self
            .database
            .pdgid(&pdgid)?
            .ok_or_else(|| PdgSourceError::MissingQuantity(id.to_owned()))?;
        let mut rows = self.database.data_for_edition(&pdgid, edition)?;
        if rows.iter().any(|row| row.in_summary_table) {
            rows.retain(|row| row.in_summary_table);
        }
        let row = match rows.as_slice() {
            [row] => row,
            [] => return Err(PdgSourceError::MissingQuantity(id.to_owned())),
            _ => return Err(PdgSourceError::AmbiguousQuantity(id.to_owned())),
        };
        Ok(PdgQuantity {
            pdgid: format!("{pdgid}/{edition}"),
            edition: edition.to_owned(),
            snapshot: self.snapshot.clone(),
            description: metadata.description,
            data_type: metadata.data_type.to_string(),
            value_type: row.value_type.to_string(),
            units: row.unit_text.clone(),
            value: row.value,
            error_positive: row.error_positive,
            error_negative: row.error_negative,
            limit_type: row.limit_type.map(|limit| limit.to_string()),
            confidence_level: row.confidence_level,
            display_value_text: row.display_value_text.clone(),
        })
    }

    /// Lists individual measurement values attached to a pinned Listings quantity.
    ///
    /// # Errors
    /// Returns an error for an unrecognized quantity, incorrect snapshot edition, or failed query.
    pub fn measurements(&self, id: &str) -> Result<Vec<PdgMeasurement>, PdgSourceError> {
        let (pdgid, edition) = parse_identifier(id)?;
        if edition != self.snapshot.edition {
            return Err(PdgSourceError::MeasurementEdition {
                requested: edition.to_owned(),
                snapshot: self.snapshot.edition.clone(),
            });
        }
        if self.database.pdgid(&pdgid)?.is_none() {
            return Err(PdgSourceError::MissingQuantity(id.to_owned()));
        }
        let qualified = format!("{pdgid}/{edition}");
        let rows = self.database.measurement_value_rows_for(pdgid)?;
        Ok(rows
            .into_iter()
            .map(|row| self.measurement_value(&qualified, row))
            .collect())
    }

    fn restore_measurement(
        &self,
        saved: &PdgMeasurement,
    ) -> Result<PdgMeasurement, PdgSourceError> {
        if saved.snapshot != self.snapshot {
            return Err(PdgSourceError::SnapshotMismatch);
        }
        self.measurements(&saved.pdgid)?
            .into_iter()
            .find(|value| {
                value.measurement_id == saved.measurement_id
                    && value.value_id == saved.value_id
                    && value.document_id == saved.document_id
                    && value.column_name == saved.column_name
            })
            .ok_or_else(|| PdgSourceError::MissingMeasurement {
                pdgid: saved.pdgid.clone(),
                measurement_id: saved.measurement_id,
                value_id: saved.value_id,
            })
    }

    fn measurement_value(&self, pdgid: &str, row: PdgMeasurementValueRow) -> PdgMeasurement {
        PdgMeasurement {
            snapshot: self.snapshot.clone(),
            pdgid: pdgid.to_owned(),
            measurement_id: row.measurement_id,
            value_id: row.value_id,
            document_id: row.reference.document_id,
            title: row.reference.title,
            publication_name: row.reference.publication_name,
            publication_year: row.reference.publication_year,
            doi: row.reference.doi,
            inspire_id: row.reference.inspire_id,
            column_name: row.value.column_name,
            comment: row.comment,
            units: row.value.unit_text,
            value: row.value.value,
            error_positive: row.value.error_positive,
            error_negative: row.value.error_negative,
            limit_type: row.value.limit_type.map(|limit| limit.to_string()),
            confidence_level: row.confidence_level,
            display_value_text: row.value.display_value_text,
        }
    }
}

fn parse_identifier(input: &str) -> Result<(String, &str), PdgSourceError> {
    let Some((base, edition)) = input.split_once('/') else {
        return Err(PdgSourceError::InvalidIdentifier(input.to_owned()));
    };
    let (prefix, mode) = base
        .split_once('.')
        .map_or((base, None), |(a, b)| (a, Some(b)));
    if prefix.is_empty()
        || !prefix
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-'))
        || mode
            .is_some_and(|mode| mode.is_empty() || !mode.bytes().all(|byte| byte.is_ascii_digit()))
        || edition.len() != 4
        || !edition.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(PdgSourceError::InvalidIdentifier(input.to_owned()));
    }
    Ok((base.to_ascii_uppercase(), edition))
}
