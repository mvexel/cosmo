//! Block-level prefilter based on the PBF string table.
//!
//! Every tag key, tag value and user name used by the elements of a
//! `PrimitiveBlock` is stored in that block's string table. A filter that can
//! only match an element carrying some string therefore cannot match anything
//! in a block whose string table lacks it, and the block's elements need not
//! be iterated at all.
//!
//! [`required_strings`] derives, from a compiled filter, a [`Requirement`]: a
//! boolean formula over "string S is present in the block" that is *implied*
//! by the filter matching any element of the block. It is deliberately
//! one-sided: the formula may hold for a block without a match (the block is
//! then processed as before), but it must never be false for a block that has
//! one. Everything that cannot be expressed as string presence is `Unknown`.

use osmpbf::PrimitiveBlock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::config::CompiledTable;
use crate::dsl::{FilterAst, TagValue};
use crate::metadata::MetadataField;

/// A necessary condition for a filter to match some element of a block.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Requirement<S> {
    /// Nothing can be concluded from the string table: the block must be read.
    #[default]
    Unknown,
    /// The filter matches no element at all.
    Never,
    /// The string must be present in the block's string table.
    Present(S),
    /// Every condition must hold. Never empty, never contains constants.
    All(Vec<Requirement<S>>),
    /// At least one condition must hold. Never empty, never contains constants.
    Any(Vec<Requirement<S>>),
}

impl<S> Requirement<S> {
    /// A string that must be present. The empty string is not used as
    /// evidence: by convention it is in every string table, and nothing is
    /// gained by depending on that convention.
    fn present(string: S) -> Self
    where
        S: AsRef<[u8]>,
    {
        if string.as_ref().is_empty() {
            Self::Unknown
        } else {
            Self::Present(string)
        }
    }

    /// Conjunction. `Unknown` terms carry no information and are dropped.
    fn all(terms: impl IntoIterator<Item = Self>) -> Self {
        let mut flat = Vec::new();
        for term in terms {
            match term {
                Self::Unknown => {}
                Self::Never => return Self::Never,
                Self::All(inner) => flat.extend(inner),
                other => flat.push(other),
            }
        }
        match flat.len() {
            0 => Self::Unknown,
            1 => flat.swap_remove(0),
            _ => Self::All(flat),
        }
    }

    /// Disjunction. One `Unknown` alternative makes the whole thing unknown.
    fn any(terms: impl IntoIterator<Item = Self>) -> Self {
        let mut flat = Vec::new();
        for term in terms {
            match term {
                Self::Unknown => return Self::Unknown,
                Self::Never => {}
                Self::Any(inner) => flat.extend(inner),
                other => flat.push(other),
            }
        }
        match flat.len() {
            0 => Self::Never,
            1 => flat.swap_remove(0),
            _ => Self::Any(flat),
        }
    }

    /// Whether a block can contain a match, given which strings it has.
    pub fn may_match(&self, has: &impl Fn(&S) -> bool) -> bool {
        match self {
            Self::Unknown => true,
            Self::Never => false,
            Self::Present(string) => has(string),
            Self::All(terms) => terms.iter().all(|term| term.may_match(has)),
            Self::Any(terms) => terms.iter().any(|term| term.may_match(has)),
        }
    }

    fn map<T>(self, f: &mut impl FnMut(S) -> T) -> Requirement<T> {
        match self {
            Self::Unknown => Requirement::Unknown,
            Self::Never => Requirement::Never,
            Self::Present(string) => Requirement::Present(f(string)),
            Self::All(terms) => Requirement::All(terms.into_iter().map(|t| t.map(f)).collect()),
            Self::Any(terms) => Requirement::Any(terms.into_iter().map(|t| t.map(f)).collect()),
        }
    }
}

/// Strings a block must contain for `filter` to match one of its elements.
///
/// Mirrors `dsl::eval::evaluate_filter_with_context` case by case; a filter
/// node is only translated when its evaluation returning `true` proves that
/// a string was read from the block's string table and compared for equality.
pub fn required_strings(filter: &FilterAst) -> Requirement<String> {
    match filter {
        FilterAst::True => Requirement::Unknown,

        // `key`: the element has a tag with this key.
        FilterAst::TagExists {
            key,
            negated: false,
        } => Requirement::present(key.clone()),
        // `!key` matches elements that do not mention the key at all.
        FilterAst::TagExists { negated: true, .. } => Requirement::Unknown,

        // `key=a|b`: the tag exists and its value equals one of the exact
        // values. `*` and glob values accept strings we cannot enumerate, so
        // only the key remains required.
        FilterAst::TagMatch { key, values } => Requirement::all([
            Requirement::present(key.clone()),
            Requirement::any(values.iter().map(value_requirement)),
        ]),

        // `key>=n`: false when the tag is missing, so the key is required.
        // The value is parsed as a number and is not a known string.
        FilterAst::NumericCompare { key, .. } => Requirement::present(key.clone()),

        // `meta:user=a|b`: the user name is read from the string table.
        FilterAst::MetadataMatch {
            field: MetadataField::User,
            values,
        } => Requirement::any(values.iter().map(value_requirement)),

        // Other metadata values (id, type, version, changeset, timestamp,
        // uid, visible) are not strings of the block.
        FilterAst::MetadataMatch { .. }
        | FilterAst::MetadataExists { .. }
        | FilterAst::MetadataCompare { .. } => Requirement::Unknown,

        FilterAst::And(exprs) => Requirement::all(exprs.iter().map(required_strings)),
        FilterAst::Or(exprs) => Requirement::any(exprs.iter().map(required_strings)),

        // A negation matches when its operand does not, which says nothing
        // about which strings are present.
        FilterAst::Not(_) => Requirement::Unknown,
    }
}

fn value_requirement(value: &TagValue) -> Requirement<String> {
    match value {
        TagValue::Exact(expected) => Requirement::present(expected.clone()),
        TagValue::Any | TagValue::Glob(_) => Requirement::Unknown,
    }
}

/// Which elements of a block the caller is going to test.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrefilterScope {
    /// Feature extraction: any table may select an element.
    Extraction,
    /// Relation pre-scan: only relation-enabled tables select anything.
    RelationScan,
    /// Scan for the ways a table selects (the needed-nodes strategy): only
    /// way-processing tables select anything. Says nothing about ways that
    /// are wanted for another reason, such as relation member ways.
    WayScan,
}

/// With at most this many distinct required strings, each string table entry
/// is compared against all of them; above it a hash lookup is used.
const LINEAR_SCAN_MAX: usize = 8;

/// Decides from a block's string table whether any table can match in it.
///
/// The default value never rules out a block.
#[derive(Debug, Default)]
pub struct BlockPrefilter {
    /// Distinct required strings; `Requirement::Present` holds indices into it.
    strings: Vec<Vec<u8>>,
    index: HashMap<Vec<u8>, usize>,
    /// Some table can match: the disjunction over all tables.
    extraction: Requirement<usize>,
    /// Some relation-enabled table can match.
    relation_scan: Requirement<usize>,
    /// Some way-processing table can match.
    way_scan: Requirement<usize>,
    extraction_blocks_tested: AtomicU64,
    extraction_blocks_skipped: AtomicU64,
}

impl BlockPrefilter {
    pub fn new<'a>(tables: impl IntoIterator<Item = &'a CompiledTable>) -> Self {
        let mut strings: Vec<Vec<u8>> = Vec::new();
        let mut index: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut intern = |string: String| -> usize {
            let bytes = string.into_bytes();
            if let Some(&position) = index.get(&bytes) {
                return position;
            }
            let position = strings.len();
            index.insert(bytes.clone(), position);
            strings.push(bytes);
            position
        };

        let mut all_tables = Vec::new();
        let mut relation_tables = Vec::new();
        let mut way_tables = Vec::new();
        for table in tables {
            let requirement = required_strings(&table.filter).map(&mut intern);
            if table.geometry.relation {
                relation_tables.push(requirement.clone());
            }
            if table.geometry.processes_ways() {
                way_tables.push(requirement.clone());
            }
            all_tables.push(requirement);
        }

        Self {
            extraction: Requirement::any(all_tables),
            relation_scan: Requirement::any(relation_tables),
            way_scan: Requirement::any(way_tables),
            strings,
            index,
            extraction_blocks_tested: AtomicU64::new(0),
            extraction_blocks_skipped: AtomicU64::new(0),
        }
    }

    /// True when no element of `block` that the caller would test can be
    /// selected by any table, so the block's elements need not be iterated.
    pub fn rules_out(&self, block: &PrimitiveBlock, scope: PrefilterScope) -> bool {
        self.rules_out_table(block.raw_stringtable().iter().map(Vec::as_slice), scope)
    }

    /// [`Self::rules_out`] for a block held in another form, from the
    /// entries of its string table; counts the block just the same.
    pub fn rules_out_table<'a>(
        &self,
        string_table: impl IntoIterator<Item = &'a [u8]>,
        scope: PrefilterScope,
    ) -> bool {
        let ruled_out = self.rules_out_entries(string_table, scope);
        if scope == PrefilterScope::Extraction && self.extraction != Requirement::Unknown {
            self.extraction_blocks_tested
                .fetch_add(1, Ordering::Relaxed);
            if ruled_out {
                self.extraction_blocks_skipped
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        ruled_out
    }

    #[cfg(test)]
    fn rules_out_strings(&self, string_table: &[Vec<u8>], scope: PrefilterScope) -> bool {
        self.rules_out_entries(string_table.iter().map(Vec::as_slice), scope)
    }

    fn requirement(&self, scope: PrefilterScope) -> &Requirement<usize> {
        match scope {
            PrefilterScope::Extraction => &self.extraction,
            PrefilterScope::RelationScan => &self.relation_scan,
            PrefilterScope::WayScan => &self.way_scan,
        }
    }

    /// False when no string table can rule out a block in this scope, so a
    /// caller holding a block in another form need not extract its strings.
    pub fn can_rule_out(&self, scope: PrefilterScope) -> bool {
        *self.requirement(scope) != Requirement::Unknown
    }

    /// The decision of [`Self::rules_out`] from the entries of a block's
    /// string table, for a caller that has not parsed the block. Counts
    /// nothing: a caller that skips the block on a `true` reports it with
    /// [`Self::record_extraction_skip`], and one that goes on to parse it
    /// lets [`Self::rules_out`] do the counting.
    pub fn rules_out_entries<'a>(
        &self,
        string_table: impl IntoIterator<Item = &'a [u8]>,
        scope: PrefilterScope,
    ) -> bool {
        let requirement = self.requirement(scope);
        match requirement {
            Requirement::Unknown => false,
            Requirement::Never => true,
            _ => {
                let present = self.present_strings(string_table);
                !requirement.may_match(&|&position: &usize| present[position])
            }
        }
    }

    /// Count an extraction block skipped on [`Self::rules_out_entries`], as
    /// [`Self::rules_out`] would have counted it.
    pub fn record_extraction_skip(&self) {
        self.extraction_blocks_tested
            .fetch_add(1, Ordering::Relaxed);
        self.extraction_blocks_skipped
            .fetch_add(1, Ordering::Relaxed);
    }

    /// For each required string, whether the string table contains it.
    fn present_strings<'a>(&self, string_table: impl IntoIterator<Item = &'a [u8]>) -> Vec<bool> {
        let mut present = vec![false; self.strings.len()];
        let mut missing = present.len();
        for entry in string_table {
            if missing == 0 {
                break;
            }
            if self.strings.len() <= LINEAR_SCAN_MAX {
                for (position, required) in self.strings.iter().enumerate() {
                    if !present[position] && entry == required.as_slice() {
                        present[position] = true;
                        missing -= 1;
                    }
                }
            } else if let Some(&position) = self.index.get(entry) {
                if !present[position] {
                    present[position] = true;
                    missing -= 1;
                }
            }
        }
        present
    }

    /// Which entries of a block's string table are required strings, for a
    /// caller that tests the elements of the block one at a time with
    /// [`BlockStrings::element_may_match`].
    ///
    /// Unlike [`Self::rules_out_entries`] every entry is looked at: a string
    /// stored twice is recognised at both of its indexes.
    pub fn block_strings<'a>(
        &self,
        string_table: impl IntoIterator<Item = &'a [u8]>,
        scope: PrefilterScope,
    ) -> BlockStrings<'_> {
        let mut positions = Vec::new();
        let mut present = vec![false; self.strings.len()];
        for entry in string_table {
            let position = if self.strings.len() <= LINEAR_SCAN_MAX {
                self.strings
                    .iter()
                    .position(|required| entry == required.as_slice())
            } else {
                self.index.get(entry).copied()
            };
            if let Some(position) = position {
                present[position] = true;
            }
            positions.push(position.map_or(NOT_REQUIRED, |position| position as u32));
        }
        let requirement = self.requirement(scope);
        let block_may_match = requirement.may_match(&|&position: &usize| present[position]);
        BlockStrings {
            requirement,
            positions,
            required: self.strings.len(),
            block_may_match,
        }
    }

    /// Extraction blocks whose string table was checked, and how many of
    /// those were skipped. Both are zero when the filters allow no skipping.
    pub fn extraction_stats(&self) -> (u64, u64) {
        (
            self.extraction_blocks_tested.load(Ordering::Relaxed),
            self.extraction_blocks_skipped.load(Ordering::Relaxed),
        )
    }

    pub fn log_extraction_stats(&self) {
        let (tested, skipped) = self.extraction_stats();
        if tested > 0 {
            tracing::debug!(
                "Block prefilter: skipped {} of {} blocks ({} required string(s))",
                skipped,
                tested,
                self.strings.len()
            );
        }
    }
}

/// [`BlockStrings::positions`] entry of a string no filter requires.
const NOT_REQUIRED: u32 = u32::MAX;

/// The required strings of one block, by string table index: what it takes
/// to apply a scope's [`Requirement`] to a single element instead of to the
/// whole block.
///
/// The requirement is a necessary condition for a filter to match an element
/// given the strings *that element* refers to (its tag keys, its tag values
/// and its user name): that is the property the block-level test rests on,
/// a block's string table being the union over its elements. Tested per
/// element it selects a superset of the elements a table selects, usually a
/// tight one, without reading a single string.
#[derive(Debug)]
pub struct BlockStrings<'p> {
    requirement: &'p Requirement<usize>,
    /// Per string table index: the position of that string among the
    /// required strings, or `NOT_REQUIRED`.
    positions: Vec<u32>,
    required: usize,
    block_may_match: bool,
}

impl BlockStrings<'_> {
    /// Whether the block's string table has no entry at all.
    pub fn is_empty(&self) -> bool {
        self.positions.is_empty()
    }

    /// Number of distinct required strings: the length of the `present`
    /// slice [`Self::element_may_match`] takes.
    pub fn required(&self) -> usize {
        self.required
    }

    /// False when no element of the block can match (the block-level
    /// decision, [`BlockPrefilter::rules_out_entries`] negated).
    pub fn block_may_match(&self) -> bool {
        self.block_may_match
    }

    /// The position among the required strings of the string at
    /// `string_index`. The outer `None` is an index outside the table.
    #[inline]
    pub fn position(&self, string_index: usize) -> Option<Option<usize>> {
        let position = *self.positions.get(string_index)?;
        Some((position != NOT_REQUIRED).then_some(position as usize))
    }

    /// Whether an element can match, given for each required string whether
    /// the element refers to it.
    pub fn element_may_match(&self, present: &[bool]) -> bool {
        self.requirement
            .may_match(&|&position: &usize| present[position])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dsl::{
        evaluate_filter_with_context, parse_filter, CompareOp, FilterContext, MetadataCompareValue,
    };
    use crate::metadata::{ElementType, MetadataFields};
    use std::collections::HashSet;

    type Req = Requirement<String>;

    fn p(s: &str) -> Req {
        Requirement::Present(s.to_string())
    }

    fn derive(filter: &str) -> Req {
        required_strings(&parse_filter(filter).unwrap())
    }

    #[test]
    fn tag_existence_requires_the_key() {
        assert_eq!(derive("name"), p("name"));
        assert_eq!(derive("addr:housenumber"), p("addr:housenumber"));
    }

    #[test]
    fn tag_match_requires_key_and_one_of_the_exact_values() {
        assert_eq!(
            derive("highway=primary"),
            Req::All(vec![p("highway"), p("primary")])
        );
        assert_eq!(
            derive("highway=primary|secondary"),
            Req::All(vec![
                p("highway"),
                Req::Any(vec![p("primary"), p("secondary")])
            ])
        );
        assert_eq!(
            derive(r#"name="Main Street""#),
            Req::All(vec![p("name"), p("Main Street")])
        );
        // Numbers are compared as strings by `=`.
        assert_eq!(derive("lanes=2"), Req::All(vec![p("lanes"), p("2")]));
    }

    #[test]
    fn wildcard_and_glob_values_only_require_the_key() {
        assert_eq!(derive("highway=*"), p("highway"));
        assert_eq!(derive("highway=*_link"), p("highway"));
        assert_eq!(derive("highway=primary|*_link"), p("highway"));
        assert_eq!(derive("highway=motor*"), p("highway"));
    }

    #[test]
    fn numeric_comparison_requires_only_the_key() {
        for filter in [
            "lanes>=2",
            "lanes>2",
            "lanes<2",
            "lanes<=2",
            "lanes!=2",
            "maxspeed>50",
        ] {
            let key = filter.split(['>', '<', '!']).next().unwrap();
            assert_eq!(derive(filter), p(key), "{filter}");
        }
    }

    #[test]
    fn user_name_match_requires_one_of_the_names() {
        assert_eq!(derive("meta:user=mvexel"), p("mvexel"));
        assert_eq!(derive(r#"meta:user="Jane Doe""#), p("Jane Doe"));
        assert_eq!(
            derive("meta:user=alice|bob"),
            Req::Any(vec![p("alice"), p("bob")])
        );
    }

    #[test]
    fn user_name_wildcards_are_conservative() {
        assert_eq!(derive("meta:user=*"), Req::Unknown);
        assert_eq!(derive("meta:user=mv*"), Req::Unknown);
        assert_eq!(derive("meta:user=alice|b*"), Req::Unknown);
        assert_eq!(derive("meta:user"), Req::Unknown);
        assert_eq!(derive("!meta:user"), Req::Unknown);
    }

    #[test]
    fn other_metadata_is_conservative() {
        for filter in [
            "meta:type=node",
            "meta:type=node|way",
            "meta:id=42",
            "meta:uid=7",
            "meta:uid>=7",
            "meta:version>=2",
            "meta:changeset=99",
            "meta:visible=true",
            r#"meta:timestamp>="2024-01-01""#,
            r#"meta:timestamp<"2024-01-01""#,
            "meta:timestamp",
            "meta:version",
        ] {
            assert_eq!(derive(filter), Req::Unknown, "{filter}");
        }
    }

    #[test]
    fn negations_are_conservative() {
        for filter in [
            "!name",
            "!(highway=primary)",
            "!(meta:user=mvexel)",
            "!(!name)",
            "!(name & highway)",
            "!(name | highway)",
        ] {
            assert_eq!(derive(filter), Req::Unknown, "{filter}");
        }
    }

    #[test]
    fn match_all_filter_is_conservative() {
        assert_eq!(required_strings(&FilterAst::True), Req::Unknown);
        assert_eq!(required_strings(&FilterAst::And(vec![])), Req::Unknown);
    }

    #[test]
    fn and_keeps_the_terms_it_can_reason_about() {
        assert_eq!(
            derive("building & name"),
            Req::All(vec![p("building"), p("name")])
        );
        assert_eq!(
            derive("highway=primary & lanes>=2"),
            Req::All(vec![p("highway"), p("primary"), p("lanes")])
        );
        // Unknown terms are dropped; the rest is still required.
        assert_eq!(derive("building & !name"), p("building"));
        assert_eq!(derive("!name & !building"), Req::Unknown);
        assert_eq!(derive("highway=* & meta:version>=2"), p("highway"));
    }

    #[test]
    fn motivating_planet_filter_requires_the_user_name() {
        assert_eq!(
            derive(
                r#"meta:timestamp >= "2026-01-01" & meta:timestamp < "2026-04-01" & meta:user = "mvexel""#
            ),
            p("mvexel")
        );
    }

    #[test]
    fn or_is_unknown_as_soon_as_one_alternative_is() {
        assert_eq!(
            derive("building | amenity"),
            Req::Any(vec![p("building"), p("amenity")])
        );
        assert_eq!(derive("building | !name"), Req::Unknown);
        assert_eq!(derive("building | meta:version>=2"), Req::Unknown);
        assert_eq!(derive("building | meta:user=*"), Req::Unknown);
        assert_eq!(
            derive("(amenity=cafe & name) | meta:user=mvexel"),
            Req::Any(vec![
                Req::All(vec![p("amenity"), p("cafe"), p("name")]),
                p("mvexel")
            ])
        );
        assert_eq!(
            derive("(building | amenity) & (name | ref)"),
            Req::All(vec![
                Req::Any(vec![p("building"), p("amenity")]),
                Req::Any(vec![p("name"), p("ref")])
            ])
        );
    }

    #[test]
    fn impossible_filters_never_match() {
        // Not expressible in the DSL, but valid ASTs: both evaluate to false.
        let no_values = FilterAst::TagMatch {
            key: "highway".into(),
            values: vec![],
        };
        assert_eq!(required_strings(&no_values), Req::Never);
        assert_eq!(required_strings(&FilterAst::Or(vec![])), Req::Never);
        let no_users = FilterAst::MetadataMatch {
            field: MetadataField::User,
            values: vec![],
        };
        assert_eq!(required_strings(&no_users), Req::Never);
        assert_eq!(
            required_strings(&FilterAst::And(vec![
                no_values.clone(),
                parse_filter("name").unwrap()
            ])),
            Req::Never
        );
        assert_eq!(
            required_strings(&FilterAst::Or(vec![
                no_values.clone(),
                parse_filter("name").unwrap()
            ])),
            p("name")
        );
        // A negated impossible filter matches everything.
        assert_eq!(
            required_strings(&FilterAst::Not(Box::new(no_values))),
            Req::Unknown
        );
    }

    #[test]
    fn empty_strings_are_not_used_as_evidence() {
        assert_eq!(derive(r#"name="""#), p("name"));
        assert_eq!(derive(r#"meta:user="""#), Req::Unknown);
        let empty_key = FilterAst::TagExists {
            key: String::new(),
            negated: false,
        };
        assert_eq!(required_strings(&empty_key), Req::Unknown);
    }

    #[test]
    fn may_match_evaluates_the_formula() {
        let has =
            |present: &'static [&'static str]| move |s: &String| present.contains(&s.as_str());
        let formula = derive("(amenity=cafe & name) | meta:user=mvexel");
        assert!(formula.may_match(&has(&["amenity", "cafe", "name"])));
        assert!(formula.may_match(&has(&["mvexel"])));
        assert!(!formula.may_match(&has(&["amenity", "cafe"])));
        assert!(!formula.may_match(&has(&["amenity", "name", "restaurant"])));
        assert!(!formula.may_match(&has(&[])));
        assert!(Req::Unknown.may_match(&has(&[])));
        assert!(!Req::Never.may_match(&has(&["anything"])));
    }

    // ---- soundness: a matching element always satisfies the formula ----

    /// Deterministic generator (SplitMix64), so failures are reproducible.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }

        fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
            items[self.below(items.len())]
        }
    }

    const KEYS: [&str; 4] = ["a", "b", "c", ""];
    const VALUES: [&str; 6] = ["x", "y", "xy", "2", "-1.5", ""];
    const USERS: [&str; 4] = ["u1", "u2", "x", ""];
    const GLOBS: [&str; 4] = ["x*", "*y", "*x*", "*"];

    fn random_values(rng: &mut Rng, exact: &[&str]) -> Vec<TagValue> {
        (0..rng.below(4))
            .map(|_| match rng.below(6) {
                0 => TagValue::Any,
                1 => TagValue::Glob(rng.pick(&GLOBS).to_string()),
                _ => TagValue::Exact(rng.pick(exact).to_string()),
            })
            .collect()
    }

    fn random_op(rng: &mut Rng) -> CompareOp {
        [
            CompareOp::Eq,
            CompareOp::Ne,
            CompareOp::Lt,
            CompareOp::Le,
            CompareOp::Gt,
            CompareOp::Ge,
        ][rng.below(6)]
    }

    fn random_field(rng: &mut Rng) -> MetadataField {
        [
            MetadataField::Id,
            MetadataField::Type,
            MetadataField::Visible,
            MetadataField::Version,
            MetadataField::Changeset,
            MetadataField::Timestamp,
            MetadataField::Uid,
            MetadataField::User,
            MetadataField::User,
            MetadataField::User,
        ][rng.below(10)]
    }

    fn random_filter(rng: &mut Rng, depth: usize) -> FilterAst {
        let leaf_kinds = 7;
        let kind = if depth == 0 {
            rng.below(leaf_kinds)
        } else {
            rng.below(leaf_kinds + 6)
        };
        match kind {
            0 => FilterAst::True,
            1 => FilterAst::TagExists {
                key: rng.pick(&KEYS).to_string(),
                negated: rng.below(3) == 0,
            },
            2 => FilterAst::TagMatch {
                key: rng.pick(&KEYS).to_string(),
                values: random_values(rng, &VALUES),
            },
            3 => FilterAst::NumericCompare {
                key: rng.pick(&KEYS).to_string(),
                op: random_op(rng),
                value: [2.0, -1.5, 0.0][rng.below(3)],
            },
            4 => FilterAst::MetadataExists {
                field: random_field(rng),
                negated: rng.below(2) == 0,
            },
            5 => {
                let field = random_field(rng);
                let exact: &[&str] = if field == MetadataField::User {
                    &USERS
                } else {
                    &["node", "way", "true", "1", "x"]
                };
                FilterAst::MetadataMatch {
                    field,
                    values: random_values(rng, exact),
                }
            }
            6 => FilterAst::MetadataCompare {
                field: random_field(rng),
                op: random_op(rng),
                value: if rng.below(2) == 0 {
                    MetadataCompareValue::Integer(1)
                } else {
                    MetadataCompareValue::TimestampMillis(1000)
                },
            },
            7 | 8 => FilterAst::And(
                (0..rng.below(4))
                    .map(|_| random_filter(rng, depth - 1))
                    .collect(),
            ),
            9 | 10 => FilterAst::Or(
                (0..rng.below(4))
                    .map(|_| random_filter(rng, depth - 1))
                    .collect(),
            ),
            _ => FilterAst::Not(Box::new(random_filter(rng, depth - 1))),
        }
    }

    struct Element {
        tags: HashMap<String, String>,
        metadata: Option<MetadataFields<'static>>,
    }

    impl Element {
        /// Exactly the strings this element contributes to a string table.
        fn strings(&self) -> HashSet<String> {
            let mut strings: HashSet<String> = HashSet::new();
            for (key, value) in &self.tags {
                strings.insert(key.clone());
                strings.insert(value.clone());
            }
            if let Some(user) = self.metadata.as_ref().and_then(|m| m.user) {
                strings.insert(user.to_string());
            }
            strings
        }
    }

    fn random_element(rng: &mut Rng) -> Element {
        let mut tags = HashMap::new();
        for _ in 0..rng.below(4) {
            tags.insert(rng.pick(&KEYS).to_string(), rng.pick(&VALUES).to_string());
        }
        let metadata = (rng.below(5) != 0).then(|| MetadataFields {
            id: 1,
            element_type: [ElementType::Node, ElementType::Way, ElementType::Relation]
                [rng.below(3)],
            visible: Some(true),
            version: (rng.below(4) != 0).then_some(1),
            changeset: Some(1),
            timestamp_millis: (rng.below(4) != 0).then_some(1000),
            uid: Some(rng.below(2) as i64),
            user: (rng.below(4) != 0).then(|| rng.pick(&USERS)),
        });
        Element { tags, metadata }
    }

    /// The property the whole optimization rests on, checked against the real
    /// evaluator: whenever a filter matches an element, the derived formula
    /// holds for a block containing only that element's strings (and hence,
    /// the formula being monotone, for any block containing the element).
    #[test]
    fn matching_elements_always_satisfy_the_derived_formula() {
        let mut rng = Rng(0x00c0_5a10);
        let mut matches = 0u32;
        let mut ruled_out = 0u32;
        for _ in 0..4_000 {
            let filter = random_filter(&mut rng, 3);
            for simplified in [false, true] {
                let filter = if simplified {
                    filter.clone().simplify()
                } else {
                    filter.clone()
                };
                let formula = required_strings(&filter);
                for _ in 0..25 {
                    let element = random_element(&mut rng);
                    let strings = element.strings();
                    let matched = evaluate_filter_with_context(
                        &filter,
                        &FilterContext {
                            tags: &element.tags,
                            metadata: element.metadata.as_ref(),
                        },
                    );
                    let may_match = formula.may_match(&|s: &String| strings.contains(s));
                    assert!(
                        !matched || may_match,
                        "filter {filter:?} matches tags {:?} metadata {:?} but formula {formula:?} rules the block out",
                        element.tags,
                        element.metadata
                    );
                    matches += u32::from(matched);
                    ruled_out += u32::from(!may_match);
                }
            }
        }
        // The generator must exercise both outcomes to mean anything.
        assert!(matches > 10_000, "only {matches} matches");
        assert!(ruled_out > 10_000, "only {ruled_out} blocks ruled out");
    }

    /// Formulas only use presence positively, so adding strings to a block
    /// (other elements) can never turn "may match" into "ruled out".
    #[test]
    fn formulas_are_monotone_in_the_string_set() {
        let mut rng = Rng(7);
        let universe: Vec<&str> = KEYS
            .iter()
            .chain(VALUES.iter())
            .chain(USERS.iter())
            .copied()
            .collect();
        for _ in 0..2_000 {
            let formula = required_strings(&random_filter(&mut rng, 3));
            let mut strings: HashSet<String> = HashSet::new();
            let mut previous = formula.may_match(&|s: &String| strings.contains(s));
            for _ in 0..8 {
                strings.insert(rng.pick(&universe).to_string());
                let current = formula.may_match(&|s: &String| strings.contains(s));
                assert!(current || !previous, "{formula:?} with {strings:?}");
                previous = current;
            }
        }
    }

    // ---- BlockPrefilter ----

    fn table(filter: &str, relation: bool) -> CompiledTable {
        CompiledTable::new(
            "t".to_string(),
            parse_filter(filter).unwrap(),
            Vec::new(),
            crate::config::GeometryConfig {
                relation,
                ..Default::default()
            },
        )
    }

    fn string_table(strings: &[&str]) -> Vec<Vec<u8>> {
        std::iter::once("")
            .chain(strings.iter().copied())
            .map(|s| s.as_bytes().to_vec())
            .collect()
    }

    fn rules_out(prefilter: &BlockPrefilter, strings: &[&str]) -> bool {
        prefilter.rules_out_strings(&string_table(strings), PrefilterScope::Extraction)
    }

    #[test]
    fn default_prefilter_never_rules_out_a_block() {
        let prefilter = BlockPrefilter::default();
        assert!(!rules_out(&prefilter, &[]));
        assert!(!prefilter.rules_out_strings(&string_table(&[]), PrefilterScope::RelationScan));
    }

    #[test]
    fn block_is_ruled_out_only_when_no_table_can_match() {
        let tables = [
            table("amenity=cafe", false),
            table("meta:user=mvexel", false),
        ];
        let prefilter = BlockPrefilter::new(&tables);
        assert!(rules_out(&prefilter, &[]));
        assert!(rules_out(&prefilter, &["amenity", "restaurant", "highway"]));
        assert!(rules_out(&prefilter, &["cafe", "name"]));
        assert!(!rules_out(&prefilter, &["cafe", "amenity"]));
        assert!(!rules_out(&prefilter, &["highway", "mvexel"]));
        // Byte-exact comparison: no prefix, case or substring matches.
        assert!(rules_out(&prefilter, &["mvexel2", "Mvexel", "mvexe"]));
    }

    #[test]
    fn one_unconstrained_table_disables_skipping() {
        for open in ["!name", "meta:version>=2", "!name | highway=*"] {
            let tables = [table("amenity=cafe", false), table(open, false)];
            let prefilter = BlockPrefilter::new(&tables);
            assert!(!rules_out(&prefilter, &[]), "{open}");
        }
        let match_all = CompiledTable {
            filter: FilterAst::True,
            ..table("name", false)
        };
        let prefilter = BlockPrefilter::new(&[table("amenity=cafe", false), match_all]);
        assert!(!rules_out(&prefilter, &[]));
    }

    #[test]
    fn relation_scan_only_considers_relation_tables() {
        let tables = [
            table("!name", false),
            table("boundary=administrative", true),
        ];
        let prefilter = BlockPrefilter::new(&tables);
        let scan = |strings: &[&str]| {
            prefilter.rules_out_strings(&string_table(strings), PrefilterScope::RelationScan)
        };
        // Extraction cannot skip (the first table is unconstrained), the
        // relation scan can.
        assert!(!rules_out(&prefilter, &[]));
        assert!(scan(&[]));
        assert!(scan(&["boundary", "type"]));
        assert!(!scan(&["boundary", "administrative"]));

        // No relation table at all: nothing is selected by the scan.
        let prefilter = BlockPrefilter::new(&[table("!name", false)]);
        assert!(prefilter.rules_out_strings(&string_table(&["x"]), PrefilterScope::RelationScan));
        // An unconstrained relation table keeps every block.
        let prefilter = BlockPrefilter::new(&[table("!name", true)]);
        assert!(!prefilter.rules_out_strings(&string_table(&[]), PrefilterScope::RelationScan));
    }

    #[test]
    fn many_required_strings_use_the_hash_lookup() {
        let values: Vec<String> = (0..40).map(|i| format!("v{i}")).collect();
        let filter = format!("k={}", values.join("|"));
        let prefilter = BlockPrefilter::new(&[table(&filter, false)]);
        assert!(prefilter.strings.len() > LINEAR_SCAN_MAX);
        assert!(rules_out(&prefilter, &["k"]));
        assert!(rules_out(&prefilter, &["v3", "v39"]));
        assert!(rules_out(&prefilter, &["k", "v40", "v"]));
        for value in &values {
            assert!(!rules_out(&prefilter, &["zzz", value, "k"]), "{value}");
        }
    }

    #[test]
    fn block_strings_judge_single_elements() {
        let tables = [
            table("highway=primary & name", false),
            table("meta:user=alice", false),
        ];
        let prefilter = BlockPrefilter::new(&tables);
        // "primary" is stored twice; index 0 is the empty string.
        let strings = string_table(&["highway", "primary", "bob", "name", "primary", "alice"]);
        let block = prefilter.block_strings(
            strings.iter().map(Vec::as_slice),
            PrefilterScope::Extraction,
        );
        assert!(block.block_may_match());
        assert!(!block.is_empty());
        assert_eq!(block.required(), 4);
        assert_eq!(block.position(0), Some(None));
        assert_eq!(block.position(3), Some(None));
        assert_eq!(block.position(2), block.position(5));
        assert!(block.position(2).unwrap().is_some());
        assert_eq!(block.position(7), None);

        // An element is judged by the string table indexes it refers to.
        let element = |indexes: &[usize]| {
            let mut present = vec![false; block.required()];
            for &index in indexes {
                if let Some(position) = block.position(index).unwrap() {
                    present[position] = true;
                }
            }
            block.element_may_match(&present)
        };
        assert!(element(&[1, 2, 4]));
        assert!(element(&[1, 5, 4]));
        assert!(element(&[6]));
        assert!(!element(&[1, 2]));
        assert!(!element(&[1, 4, 3]));
        assert!(!element(&[]));

        // A block without one of the strings: no element can match, and
        // the way-scan scope has no table at all here.
        let strings = string_table(&["highway", "name", "bob"]);
        let block = prefilter.block_strings(
            strings.iter().map(Vec::as_slice),
            PrefilterScope::Extraction,
        );
        assert!(!block.block_may_match());
        let scan =
            prefilter.block_strings(std::iter::empty::<&[u8]>(), PrefilterScope::RelationScan);
        assert!(scan.is_empty() && !scan.block_may_match());
    }

    #[test]
    fn repeated_strings_are_interned_once() {
        let tables = [
            table("highway=primary & name", false),
            table("highway=primary|secondary", true),
        ];
        let prefilter = BlockPrefilter::new(&tables);
        assert_eq!(prefilter.strings.len(), 4);
        assert!(!rules_out(&prefilter, &["secondary", "highway"]));
        assert!(rules_out(&prefilter, &["primary", "name"]));
    }
}
