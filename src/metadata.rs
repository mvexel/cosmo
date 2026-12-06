use osmpbf::{DenseNodeInfo, Info};
use std::cell::Cell;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElementType {
    Node,
    Way,
    Relation,
}

impl ElementType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Way => "way",
            Self::Relation => "relation",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataFieldKind {
    Integer,
    String,
    Boolean,
    Timestamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataField {
    Id,
    Type,
    Visible,
    Version,
    Changeset,
    Timestamp,
    Uid,
    User,
}

impl MetadataField {
    pub const SUPPORTED: &'static str =
        "id, type, visible, version, changeset, timestamp, uid, user";

    pub fn kind(self) -> MetadataFieldKind {
        match self {
            Self::Id | Self::Version | Self::Changeset | Self::Uid => MetadataFieldKind::Integer,
            Self::Type | Self::User => MetadataFieldKind::String,
            Self::Visible => MetadataFieldKind::Boolean,
            Self::Timestamp => MetadataFieldKind::Timestamp,
        }
    }
}

impl FromStr for MetadataField {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "id" => Ok(Self::Id),
            "type" => Ok(Self::Type),
            "visible" => Ok(Self::Visible),
            "version" => Ok(Self::Version),
            "changeset" => Ok(Self::Changeset),
            "timestamp" => Ok(Self::Timestamp),
            "uid" => Ok(Self::Uid),
            "user" => Ok(Self::User),
            _ => Err(format!(
                "Unknown metadata field 'meta:{name}'; supported fields: {}",
                Self::SUPPORTED
            )),
        }
    }
}

/// The user name is borrowed from the block's string table: building the
/// fields of an element allocates nothing.
#[derive(Debug, Clone)]
pub struct MetadataFields<'a> {
    pub id: i64,
    pub element_type: ElementType,
    pub visible: Option<bool>,
    pub version: Option<i64>,
    pub changeset: Option<i64>,
    pub timestamp_millis: Option<i64>,
    pub uid: Option<i64>,
    pub user: Option<&'a str>,
}

#[derive(Default)]
pub struct MetadataAvailability {
    inspected: AtomicU64,
    with_timestamp: AtomicU64,
    with_user_name: AtomicU64,
    with_nonzero_uid: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataAvailabilitySnapshot {
    pub inspected: u64,
    pub with_timestamp: u64,
    pub with_user_name: u64,
    pub with_nonzero_uid: u64,
}

/// Observations gathered locally, over one block on one thread, before being
/// added to a shared [`MetadataAvailability`] in one step. Both the normal
/// per-element path and the skipped-block path count here, so the shared
/// counters are written once per block, never per element.
///
/// Counting takes `&self`: the per-element code hands the accumulator to
/// nested closures that already hold other borrows.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MetadataObservations {
    inspected: Cell<u64>,
    with_timestamp: Cell<u64>,
    with_user_name: Cell<u64>,
    with_nonzero_uid: Cell<u64>,
}

impl MetadataObservations {
    pub fn observe(&self, metadata: Option<&MetadataFields>) {
        let count = |counter: &Cell<u64>| counter.set(counter.get() + 1);
        count(&self.inspected);

        let Some(metadata) = metadata else {
            return;
        };

        if metadata.timestamp_millis.is_some() {
            count(&self.with_timestamp);
        }
        if metadata.user.is_some_and(|user| !user.is_empty()) {
            count(&self.with_user_name);
        }
        if metadata.uid.is_some_and(|uid| uid != 0) {
            count(&self.with_nonzero_uid);
        }
    }
}

impl MetadataAvailability {
    #[cfg(test)]
    pub fn record(&self, metadata: Option<&MetadataFields>) {
        let observations = MetadataObservations::default();
        observations.observe(metadata);
        self.record_all(&observations);
    }

    /// Add observations made elsewhere; equivalent to one `record` call per
    /// observed element.
    pub fn record_all(&self, observations: &MetadataObservations) {
        for (counter, count) in [
            (&self.inspected, observations.inspected.get()),
            (&self.with_timestamp, observations.with_timestamp.get()),
            (&self.with_user_name, observations.with_user_name.get()),
            (&self.with_nonzero_uid, observations.with_nonzero_uid.get()),
        ] {
            if count > 0 {
                counter.fetch_add(count, Ordering::Relaxed);
            }
        }
    }

    /// True once every kind of metadata has been observed at least once.
    /// The counters only grow and only "zero or not" is ever reported, so
    /// from then on further observations cannot change any outcome.
    pub fn is_saturated(&self) -> bool {
        let snapshot = self.snapshot();
        snapshot.inspected > 0
            && snapshot.with_timestamp > 0
            && snapshot.with_user_name > 0
            && snapshot.with_nonzero_uid > 0
    }

    pub fn snapshot(&self) -> MetadataAvailabilitySnapshot {
        MetadataAvailabilitySnapshot {
            inspected: self.inspected.load(Ordering::Relaxed),
            with_timestamp: self.with_timestamp.load(Ordering::Relaxed),
            with_user_name: self.with_user_name.load(Ordering::Relaxed),
            with_nonzero_uid: self.with_nonzero_uid.load(Ordering::Relaxed),
        }
    }
}

impl MetadataAvailabilitySnapshot {
    pub fn has_stripped_user_names(self) -> bool {
        self.with_timestamp > 0 && self.with_user_name == 0
    }

    pub fn has_stripped_user_ids(self) -> bool {
        self.with_timestamp > 0 && self.with_nonzero_uid == 0
    }
}

pub fn build_metadata_from_info<'a>(
    id: i64,
    element_type: ElementType,
    info: &Info<'a>,
) -> MetadataFields<'a> {
    MetadataFields {
        id,
        element_type,
        visible: Some(info.visible()),
        version: info.version().map(i64::from),
        changeset: info.changeset(),
        timestamp_millis: info.milli_timestamp(),
        uid: info.uid().map(i64::from),
        user: info.user().and_then(|user| user.ok()),
    }
}

pub fn build_metadata_from_dense_info<'a>(id: i64, info: &DenseNodeInfo<'a>) -> MetadataFields<'a> {
    MetadataFields {
        id,
        element_type: ElementType::Node,
        visible: Some(info.visible()),
        version: Some(i64::from(info.version())),
        changeset: Some(info.changeset()),
        timestamp_millis: Some(info.milli_timestamp()),
        uid: Some(i64::from(info.uid())),
        user: info.user().ok(),
    }
}

pub fn format_timestamp_millis(millis: i64) -> Option<String> {
    let nanos = i128::from(millis) * 1_000_000;
    let dt = OffsetDateTime::from_unix_timestamp_nanos(nanos).ok()?;
    dt.format(&Rfc3339).ok()
}

pub fn metadata_value_string(
    field: MetadataField,
    metadata: Option<&MetadataFields>,
) -> Option<String> {
    let meta = metadata?;
    match field {
        MetadataField::Id => Some(meta.id.to_string()),
        MetadataField::Type => Some(meta.element_type.as_str().to_string()),
        MetadataField::Visible => meta.visible.map(|v| v.to_string()),
        MetadataField::Version => meta.version.map(|v| v.to_string()),
        MetadataField::Changeset => meta.changeset.map(|v| v.to_string()),
        MetadataField::Timestamp => meta.timestamp_millis.and_then(format_timestamp_millis),
        MetadataField::Uid => meta.uid.map(|v| v.to_string()),
        MetadataField::User => meta.user.map(str::to_string),
    }
}

/// The value of a string-valued field (`type`, `user`) without allocating;
/// `None` for the other fields, which [`metadata_value_string`] formats.
pub fn metadata_value_str<'a>(
    field: MetadataField,
    metadata: Option<&MetadataFields<'a>>,
) -> Option<&'a str> {
    let meta = metadata?;
    match field {
        MetadataField::Type => Some(meta.element_type.as_str()),
        MetadataField::User => meta.user,
        _ => None,
    }
}

pub fn metadata_integer_value(
    field: MetadataField,
    metadata: Option<&MetadataFields>,
) -> Option<i64> {
    let meta = metadata?;
    match field {
        MetadataField::Id => Some(meta.id),
        MetadataField::Version => meta.version,
        MetadataField::Changeset => meta.changeset,
        MetadataField::Uid => meta.uid,
        _ => None,
    }
}

pub fn metadata_value_exists(field: MetadataField, metadata: Option<&MetadataFields>) -> bool {
    match field {
        MetadataField::Id | MetadataField::Type => metadata.is_some(),
        MetadataField::Visible => metadata.and_then(|m| m.visible).is_some(),
        MetadataField::Version => metadata.and_then(|m| m.version).is_some(),
        MetadataField::Changeset => metadata.and_then(|m| m.changeset).is_some(),
        MetadataField::Timestamp => metadata.and_then(|m| m.timestamp_millis).is_some(),
        MetadataField::Uid => metadata.and_then(|m| m.uid).is_some(),
        MetadataField::User => metadata.and_then(|m| m.user).is_some(),
    }
}

pub fn extract_meta_value(key: &str, metadata: Option<&MetadataFields>) -> Option<String> {
    key.parse::<MetadataField>()
        .ok()
        .and_then(|field| metadata_value_string(field, metadata))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata() -> MetadataFields<'static> {
        MetadataFields {
            id: 42,
            element_type: ElementType::Way,
            visible: Some(true),
            version: Some(3),
            changeset: Some(99),
            timestamp_millis: Some(1_704_067_200_000),
            uid: Some(7),
            user: Some("Jane Doe"),
        }
    }

    #[test]
    fn extracts_supported_metadata_values() {
        let meta = metadata();

        assert_eq!(extract_meta_value("id", Some(&meta)).as_deref(), Some("42"));
        assert_eq!(
            extract_meta_value("type", Some(&meta)).as_deref(),
            Some("way")
        );
        assert_eq!(
            extract_meta_value("visible", Some(&meta)).as_deref(),
            Some("true")
        );
        assert_eq!(
            extract_meta_value("version", Some(&meta)).as_deref(),
            Some("3")
        );
        assert_eq!(
            extract_meta_value("changeset", Some(&meta)).as_deref(),
            Some("99")
        );
        assert_eq!(
            extract_meta_value("timestamp", Some(&meta)).as_deref(),
            Some("2024-01-01T00:00:00Z")
        );
        assert_eq!(extract_meta_value("uid", Some(&meta)).as_deref(), Some("7"));
        assert_eq!(
            extract_meta_value("user", Some(&meta)).as_deref(),
            Some("Jane Doe")
        );
    }

    #[test]
    fn borrowed_string_values_agree_with_formatted_ones() {
        let meta = metadata();
        let mut anonymous = metadata();
        anonymous.user = None;
        for field in [
            MetadataField::Id,
            MetadataField::Type,
            MetadataField::Visible,
            MetadataField::Version,
            MetadataField::Changeset,
            MetadataField::Timestamp,
            MetadataField::Uid,
            MetadataField::User,
        ] {
            for metadata in [Some(&meta), Some(&anonymous), None] {
                let borrowed = metadata_value_str(field, metadata);
                if field.kind() == MetadataFieldKind::String {
                    assert_eq!(
                        borrowed.map(str::to_string),
                        metadata_value_string(field, metadata),
                        "{field:?}"
                    );
                } else {
                    assert_eq!(borrowed, None, "{field:?}");
                }
            }
        }
    }

    #[test]
    fn rejects_unknown_metadata_field() {
        let err = "unknown".parse::<MetadataField>().unwrap_err();

        assert!(err.contains("Unknown metadata field 'meta:unknown'"));
        assert!(err.contains(MetadataField::SUPPORTED));
        assert_eq!(extract_meta_value("unknown", Some(&metadata())), None);
    }

    #[test]
    fn detects_stripped_user_names_when_timestamps_are_present() {
        let stats = MetadataAvailability::default();
        let mut meta = metadata();
        meta.user = Some("");
        meta.uid = Some(7);

        stats.record(Some(&meta));

        assert!(stats.snapshot().has_stripped_user_names());
        assert!(!stats.snapshot().has_stripped_user_ids());
    }

    #[test]
    fn batched_observations_equal_individual_records() {
        let mut stripped = metadata();
        stripped.user = Some("");
        stripped.uid = Some(0);
        let mut bare = metadata();
        bare.timestamp_millis = None;
        bare.user = None;
        bare.uid = None;
        let elements = [Some(metadata()), Some(stripped), Some(bare), None];

        let individually = MetadataAvailability::default();
        let batched = MetadataAvailability::default();
        // One accumulator per block, added once per block, as the passes do.
        for block in elements.chunks(3) {
            let observations = MetadataObservations::default();
            for element in block {
                individually.record(element.as_ref());
                observations.observe(element.as_ref());
            }
            batched.record_all(&observations);
        }
        batched.record_all(&MetadataObservations::default());

        assert_eq!(batched.snapshot(), individually.snapshot());
        assert_eq!(
            individually.snapshot(),
            MetadataAvailabilitySnapshot {
                inspected: 4,
                with_timestamp: 2,
                with_user_name: 1,
                with_nonzero_uid: 1,
            }
        );
        assert!(individually.is_saturated());
        assert!(!MetadataAvailability::default().is_saturated());
    }

    #[test]
    fn detects_stripped_user_ids_when_timestamps_are_present() {
        let stats = MetadataAvailability::default();
        let mut meta = metadata();
        meta.uid = Some(0);

        stats.record(Some(&meta));

        assert!(stats.snapshot().has_stripped_user_ids());
        assert!(!stats.snapshot().has_stripped_user_names());
    }
}
