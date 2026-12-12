use osmpbf::HeaderBlock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::config::{CompiledConfig, UserMetadataReferences};
use crate::metadata::MetadataAvailabilitySnapshot;
use crate::sinks::OutputFormat;

use super::sections::SORT_FEATURE;

pub fn summarize_filters_compiled(config: &CompiledConfig) -> String {
    let table_count = config.tables.len();
    let mut total_cols = 0;
    let mut has_node = false;
    let mut has_way = false;
    let mut has_rel = false;

    for table in config.tables.values() {
        total_cols += table.columns.len();
        has_node |= table.geometry.node;
        has_way |= table.geometry.processes_ways();
        has_rel |= table.geometry.relation;
    }

    format!(
        "{table_count} table(s), {total_cols} total columns (nodes: {has_node}, ways: {has_way}, relations: {has_rel})"
    )
}

pub fn output_format_label(format: &OutputFormat) -> &'static str {
    format.metadata().canonical_name
}

/// Log, once per run, that the header declares the type-then-ID ordering.
///
/// Called for header blobs met while reading a whole file, which happens only
/// when the input has no section index. (osmium and other writers declare the
/// order as `Sort.Type_then_ID`; there are no per-type sort features.)
pub fn log_sorted_header(header: &HeaderBlock, logged: &Arc<AtomicBool>) {
    if super::sections::declares_sorted(header) && !logged.swap(true, Ordering::SeqCst) {
        tracing::info!("Input header declares {}.", SORT_FEATURE);
    }
}

/// Wording of [`SortOrderNotice::UnsortedNodeIds`]. No file paths, no figures.
pub const UNSORTED_NODE_IDS_WARNING: &str = "Input node IDs are not sorted. Processing will be \
     slower: every pass reads the whole file and the sparse node cache cannot be used. \
     Sort the input with `osmium sort` to avoid this.";

/// Wording of [`SortOrderNotice::SortedButUndeclared`]. No file paths.
pub const UNDECLARED_SORT_ORDER_INFO: &str = "Input node IDs are sorted, but the file header \
     does not declare the type-then-ID sort order, so every pass reads the whole file. \
     Rewriting the input with `osmium sort` adds the declaration.";

/// What to tell the user about the input's ordering once the node pre-scan
/// has read every node ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortOrderNotice {
    /// Node IDs are out of order: a warning.
    UnsortedNodeIds,
    /// Node IDs are in order but the header does not say so: informational.
    SortedButUndeclared,
}

impl SortOrderNotice {
    /// `node_ids_sorted` is the pre-scan's finding. An input with a section
    /// index is declared and laid out in order, so it is never reported; a
    /// declared input without an index has already been reported by the index.
    pub fn for_input(
        node_ids_sorted: bool,
        has_section_index: bool,
        header_declares_sorted: bool,
    ) -> Option<Self> {
        if !node_ids_sorted {
            Some(Self::UnsortedNodeIds)
        } else if !has_section_index && !header_declares_sorted {
            Some(Self::SortedButUndeclared)
        } else {
            None
        }
    }

    pub fn emit(self) {
        match self {
            Self::UnsortedNodeIds => tracing::warn!("{}", UNSORTED_NODE_IDS_WARNING),
            Self::SortedButUndeclared => tracing::info!("{}", UNDECLARED_SORT_ORDER_INFO),
        }
    }
}

pub fn user_metadata_warning(
    usage: UserMetadataReferences,
    metadata: MetadataAvailabilitySnapshot,
) -> Option<&'static str> {
    if !usage.user_name && !usage.uid {
        return None;
    }

    if metadata.inspected == 0 {
        return None;
    }

    if metadata.with_timestamp == 0
        && metadata.with_user_name == 0
        && metadata.with_nonzero_uid == 0
    {
        return Some(
            "Filter/output references user metadata, but this input appears to have no element metadata. Filters on meta:user or meta:uid will match nothing.",
        );
    }

    match (
        usage.user_name && metadata.has_stripped_user_names(),
        usage.uid && metadata.has_stripped_user_ids(),
    ) {
        (true, true) => Some(
            "Filter/output references meta:user and meta:uid, but this input appears to have user metadata stripped. Observed timestamps, but user names are empty and uids are 0; filters on meta:user or meta:uid will match nothing.",
        ),
        (true, false) => Some(
            "Filter/output references meta:user, but this input appears to have user names stripped. Observed timestamps, but user names are empty; filters on meta:user will match nothing.",
        ),
        (false, true) => Some(
            "Filter/output references meta:uid, but this input appears to have user ids stripped. Observed timestamps, but uids are 0; filters on meta:uid will match nothing.",
        ),
        (false, false) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sort_order_notice_covers_each_input_kind() {
        use SortOrderNotice::*;
        // Sorted, declared, indexed: silent.
        assert_eq!(SortOrderNotice::for_input(true, true, true), None);
        // Sorted and declared, but the index rejected the layout (it warned).
        assert_eq!(SortOrderNotice::for_input(true, false, true), None);
        // Sorted but undeclared.
        assert_eq!(
            SortOrderNotice::for_input(true, false, false),
            Some(SortedButUndeclared)
        );
        // Unsorted node IDs, whatever the header says.
        for (indexed, declared) in [(false, false), (false, true), (true, true)] {
            assert_eq!(
                SortOrderNotice::for_input(false, indexed, declared),
                Some(UnsortedNodeIds)
            );
        }
    }

    #[test]
    fn sort_order_messages_are_path_free_and_quote_no_figures() {
        for message in [UNSORTED_NODE_IDS_WARNING, UNDECLARED_SORT_ORDER_INFO] {
            assert!(message.contains("osmium sort"));
            assert!(!message.contains('/') && !message.contains(".pbf"));
            assert!(!message.chars().any(|c| c.is_ascii_digit()));
        }
    }

    #[test]
    fn user_metadata_warning_mentions_stripped_names_when_user_filter_depends_on_them() {
        let usage = UserMetadataReferences {
            user_name: true,
            uid: false,
        };
        let metadata = MetadataAvailabilitySnapshot {
            inspected: 10,
            with_timestamp: 10,
            with_user_name: 0,
            with_nonzero_uid: 10,
        };

        let warning = user_metadata_warning(usage, metadata).unwrap();

        assert!(warning.contains("meta:user"));
        assert!(warning.contains("user names are empty"));
        assert!(warning.contains("this input"));
    }

    #[test]
    fn user_metadata_warning_is_suppressed_without_user_metadata_references() {
        let warning = user_metadata_warning(
            UserMetadataReferences::default(),
            MetadataAvailabilitySnapshot {
                inspected: 10,
                with_timestamp: 10,
                with_user_name: 0,
                with_nonzero_uid: 0,
            },
        );

        assert!(warning.is_none());
    }

    #[test]
    fn user_metadata_warning_is_suppressed_when_requested_user_names_are_present() {
        let warning = user_metadata_warning(
            UserMetadataReferences {
                user_name: true,
                uid: false,
            },
            MetadataAvailabilitySnapshot {
                inspected: 10,
                with_timestamp: 0,
                with_user_name: 10,
                with_nonzero_uid: 10,
            },
        );

        assert!(warning.is_none());
    }
}
