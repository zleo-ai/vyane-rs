//! Caller-supplied declarative rules manifest.
//!
//! The manifest path is an argument. This module does not look in a default
//! directory. Documents must be schema version 1, written as a block-YAML
//! subset: no tags, anchors, aliases, flow collections, tabs, or duplicate keys.
//!
//! [`load`] fails closed. [`load_optional`] turns every load error into
//! [`RulesLoad::Degraded`] and does not panic. Fragment paths stay inside the
//! manifest file's parent directory.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use thiserror::Error;

/// Schema version this loader accepts.
pub const SCHEMA_VERSION: u32 = 1;

/// Separator between rendered rule sections.
pub const SECTION_SEPARATOR: &str = "\n\n";

const ABSOLUTE_MAX_BYTES: u64 = 1_048_576;
const MAX_SCALAR_LEN: usize = 16 * 1024;
const MAX_LINES: usize = 8_192;
const MAX_RULES: usize = 256;
const MAX_TARGETS: usize = 32;
const MAX_DEPTH: usize = 32;
const MAX_REL_PATH: usize = 512;
const MAX_MARKER_LEN: usize = 512;
const MAX_PATTERN_LEN: usize = 128;
const MAX_GLOB_STARS: usize = 16;
const MAX_ID_LEN: usize = 128;
const MAX_TARGET_LEN: usize = 256;
const MAX_DESCRIPTION_LEN: usize = 1_024;
const MAX_TITLE_LEN: usize = 256;
const CORE_BEGIN: &str = "<!-- CORE:BEGIN -->";
const CORE_END: &str = "<!-- CORE:END -->";

/// Rule layer. L1 through L3 are prefix-stable. L4 is the family-change delta.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Layer {
    /// Stable core layer.
    L1,
    /// Stable context layer.
    L2,
    /// Stable local layer.
    L3,
    /// Delta layer, included only when the caller asks for it.
    L4,
}

impl Layer {
    fn as_str(self) -> &'static str {
        match self {
            Self::L1 => "L1",
            Self::L2 => "L2",
            Self::L3 => "L3",
            Self::L4 => "L4",
        }
    }

    fn parse(value: impl AsRef<str>) -> Result<Self, RulesManifestError> {
        match value.as_ref() {
            "L1" => Ok(Self::L1),
            "L2" => Ok(Self::L2),
            "L3" => Ok(Self::L3),
            "L4" => Ok(Self::L4),
            _ => Err(invalid("layer must be L1, L2, L3, or L4")),
        }
    }
}

/// How a rule participates in the rendered prefix or delta.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CacheStability {
    /// Safe to keep in the stable prefix (L1, L2, and L3).
    PrefixStable,
    /// Recomputed when the caller changes model family (L4).
    DeltaOnFamilyChange,
}

impl CacheStability {
    fn as_str(self) -> &'static str {
        match self {
            Self::PrefixStable => "prefix_stable",
            Self::DeltaOnFamilyChange => "delta_on_family_change",
        }
    }

    fn parse(value: impl AsRef<str>) -> Result<Self, RulesManifestError> {
        match value.as_ref() {
            "prefix_stable" => Ok(Self::PrefixStable),
            "delta_on_family_change" => Ok(Self::DeltaOnFamilyChange),
            _ => Err(invalid(
                "cache_stability must be prefix_stable or delta_on_family_change",
            )),
        }
    }

    fn required(layer: Layer) -> Self {
        match layer {
            Layer::L4 => Self::DeltaOnFamilyChange,
            Layer::L1 | Layer::L2 | Layer::L3 => Self::PrefixStable,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExtractMode {
    Full,
    CoreSpanOrFull,
}

impl ExtractMode {
    fn parse(value: impl AsRef<str>) -> Result<Self, RulesManifestError> {
        match value.as_ref() {
            "full" => Ok(Self::Full),
            "core_span_or_full" => Ok(Self::CoreSpanOrFull),
            _ => Err(invalid("extract must be full or core_span_or_full")),
        }
    }
}

/// One fragment after the file has been read, extracted, and hashed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleFragment {
    /// Stable rule id (`word.word`, lowercase).
    pub id: String,
    /// Declared layer.
    pub layer: Layer,
    /// Sort key. Lower values render first. Missing keys default to 0.
    pub priority: i64,
    /// Position in the manifest, used as a tie-break for equal priorities.
    pub source_index: usize,
    /// Manifest-relative fragment path. Never an absolute path.
    pub path: String,
    /// Marker that later selections use to drop a repeated injection.
    pub dedupe_marker: String,
    /// Extracted section body. The marker is present in this text.
    pub content: String,
    /// SHA-256 hex of `content`.
    pub sha256: String,
    /// Prefix or delta grouping.
    pub cache_stability: CacheStability,
    /// Targets that skip this rule when they match.
    pub skip_targets: Vec<String>,
    /// Targets that select this rule. Matching is case-insensitive.
    pub targets: Vec<String>,
}

/// Loaded manifest. Paths that were opened are not retained.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RulesManifest {
    /// Document schema version. Always [`SCHEMA_VERSION`] for a loaded value.
    pub schema_version: u32,
    /// Optional human description. Empty when the document omitted it.
    pub description: String,
    /// Rules in source order.
    pub rules: Vec<RuleFragment>,
    budgets: Budgets,
}

/// Caller filter for [`RulesManifest::select`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectQuery {
    target: String,
    allow_layers: Option<Vec<Layer>>,
    skip_layers: Vec<Layer>,
    existing_text: String,
}

impl SelectQuery {
    /// Select rules for `target`.
    ///
    /// A blank or whitespace-only target selects nothing. It does not match
    /// a `*` pattern.
    #[must_use]
    pub fn new(target: impl Into<String>) -> Self {
        Self {
            target: target.into(),
            allow_layers: None,
            skip_layers: Vec::new(),
            existing_text: String::new(),
        }
    }

    /// Keep only these layers. An empty allow-list keeps nothing.
    #[must_use]
    pub fn allow_layers(mut self, layers: impl IntoIterator<Item = Layer>) -> Self {
        self.allow_layers = Some(layers.into_iter().collect());
        self
    }

    /// Drop these layers before target matching.
    #[must_use]
    pub fn skip_layers(mut self, layers: impl IntoIterator<Item = Layer>) -> Self {
        self.skip_layers = layers.into_iter().collect();
        self
    }

    /// Text already injected. Matching sections are omitted.
    #[must_use]
    pub fn existing_text(mut self, text: impl Into<String>) -> Self {
        self.existing_text = text.into();
        self
    }
}

/// One selected section.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSection {
    /// Rule id.
    pub id: String,
    /// Layer.
    pub layer: Layer,
    /// Priority from the manifest.
    pub priority: i64,
    /// Relative fragment path.
    pub path: String,
    /// Dedupe marker.
    pub dedupe_marker: String,
    /// Section body.
    pub content: String,
    /// SHA-256 hex of `content`.
    pub sha256: String,
    /// Prefix or delta grouping.
    pub cache_stability: CacheStability,
}

/// Prefix and delta sections for one selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRules {
    /// Prefix-stable sections, priority order.
    pub prefix: Vec<ResolvedSection>,
    /// Delta sections, priority order.
    pub delta: Vec<ResolvedSection>,
    /// Ids dropped by `skip_targets` or by dedupe. Layer filters are not listed.
    pub skipped_ids: Vec<String>,
    /// `prefix` joined with [`SECTION_SEPARATOR`].
    pub prefix_text: String,
    /// `delta` joined with [`SECTION_SEPARATOR`].
    pub delta_text: String,
    /// SHA-256 hex of `prefix_text`.
    pub prefix_sha256: String,
    /// SHA-256 hex of `delta_text`.
    pub delta_sha256: String,
    /// SHA-256 hex of `prefix_sha256`, a colon, and `delta_sha256`.
    pub combined_sha256: String,
}

impl ResolvedRules {
    /// Prefix sections followed by delta sections.
    pub fn sections(&self) -> impl Iterator<Item = &ResolvedSection> + '_ {
        self.prefix.iter().chain(self.delta.iter())
    }

    /// Prefix and delta texts joined by [`SECTION_SEPARATOR`], omitting empty sides.
    #[must_use]
    pub fn render(&self) -> String {
        match (self.prefix_text.is_empty(), self.delta_text.is_empty()) {
            (true, true) => String::new(),
            (false, true) => self.prefix_text.clone(),
            (true, false) => self.delta_text.clone(),
            (false, false) => {
                format!("{}{SECTION_SEPARATOR}{}", self.prefix_text, self.delta_text)
            }
        }
    }
}

/// Why a manifest could not be loaded or selected.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RulesManifestError {
    /// The manifest path does not exist.
    #[error("rules manifest was not found")]
    NotFound,
    /// The document is not the accepted YAML subset, or a field is invalid.
    #[error("rules manifest is not valid: {message}")]
    InvalidYaml {
        /// Short reason. It does not include an absolute path.
        message: String,
    },
    /// `schema_version` is an integer other than [`SCHEMA_VERSION`].
    #[error("unsupported rules manifest schema version {version}")]
    UnsupportedVersion {
        /// Declared version.
        version: i64,
    },
    /// A relative fragment path does not exist inside the manifest root.
    #[error("rules fragment is missing: {path}")]
    MissingFragment {
        /// Manifest-relative path.
        path: String,
    },
    /// The fragment path is absolute, walks upward, or follows a symlink.
    #[error("rules fragment path escapes the manifest root: {path}")]
    PathEscape {
        /// Relative path, or `absolute` / `manifest` when the raw value is unsafe to echo.
        path: String,
    },
    /// A fragment or a combined selection is over its byte budget.
    #[error("rules budget exceeded: {what}")]
    BudgetExceeded {
        /// `prefix`, `delta`, `manifest`, `existing_text`, or a relative fragment path.
        what: String,
    },
    /// The file exists but could not be read. The operating-system text is omitted.
    #[error("rules manifest could not be read")]
    ReadFailed,
    /// The fragment was empty, not UTF-8, not a file, or failed a content check.
    #[error("rules fragment was rejected: {path} ({reason})")]
    RejectedFragment {
        /// Manifest-relative path.
        path: String,
        /// Static reason such as `empty`, `secret`, or `missing marker`.
        reason: String,
    },
}

/// Result of [`load_optional`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RulesLoad {
    /// The manifest and every fragment passed.
    Loaded(RulesManifest),
    /// The manifest was missing, invalid, or unsafe. Callers should continue without it.
    Degraded {
        /// The same error [`load`] would have returned.
        reason: RulesManifestError,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Budgets {
    l1_max_bytes: u64,
    l2_max_bytes: u64,
    l3_max_bytes: u64,
    l4_max_bytes: u64,
    combined_prefix_max_bytes: u64,
    combined_delta_max_bytes: u64,
}

impl Budgets {
    fn for_layer(&self, layer: Layer) -> u64 {
        match layer {
            Layer::L1 => self.l1_max_bytes,
            Layer::L2 => self.l2_max_bytes,
            Layer::L3 => self.l3_max_bytes,
            Layer::L4 => self.l4_max_bytes,
        }
    }
}

/// Load and validate a rules manifest.
///
/// `path` is the manifest file. Fragment paths are resolved against its parent
/// directory and must remain inside that directory.
pub fn load(path: &Path) -> Result<RulesManifest, RulesManifestError> {
    let text = read_manifest_text(path)?;
    let root = manifest_root(path)?;
    let value = parse_yaml_subset(&text)?;
    compile_manifest(value, &root)
}

/// Load a manifest, or return [`RulesLoad::Degraded`] for every error.
///
/// This function does not panic when the file is missing, the YAML is corrupt,
/// the schema version is unsupported, or a fragment escapes the root.
#[must_use]
pub fn load_optional(path: &Path) -> RulesLoad {
    match load(path) {
        Ok(manifest) => RulesLoad::Loaded(manifest),
        Err(reason) => RulesLoad::Degraded { reason },
    }
}

impl RulesManifest {
    /// Select, order, and dedupe rules for `query`.
    ///
    /// Combined prefix and delta budgets are checked after dedupe. A blank
    /// target returns an empty resolution and does not consult `*` patterns.
    pub fn select(&self, query: &SelectQuery) -> Result<ResolvedRules, RulesManifestError> {
        let target = query.target.trim().to_ascii_lowercase();
        if target.is_empty() {
            return Ok(empty_resolved());
        }
        if target.len() > MAX_TARGET_LEN {
            return Err(invalid("target is too long"));
        }
        if query.existing_text.len() > ABSOLUTE_MAX_BYTES as usize {
            return Err(RulesManifestError::BudgetExceeded {
                what: "existing_text".to_string(),
            });
        }

        let existing = normalize_newlines(&query.existing_text);
        let chunks = chunk_hashes(&existing);
        let mut skipped = Vec::new();
        let mut picked = Vec::new();
        for rule in &self.rules {
            if !layer_selected(rule.layer, query) {
                continue;
            }
            if target_matches(&rule.skip_targets, &target) {
                skipped.push(rule.id.clone());
                continue;
            }
            if target_matches(&rule.targets, &target) {
                picked.push(rule);
            }
        }
        picked.sort_by(|left, right| {
            left.priority
                .cmp(&right.priority)
                .then(left.source_index.cmp(&right.source_index))
        });

        let mut kept_text = String::new();
        let mut kept_hashes = HashSet::new();
        let mut prefix = Vec::new();
        let mut delta = Vec::new();
        for rule in picked {
            if is_duplicate(rule, &existing, &chunks, &kept_text, &kept_hashes) {
                skipped.push(rule.id.clone());
                continue;
            }
            if !kept_text.is_empty() {
                kept_text.push_str(SECTION_SEPARATOR);
            }
            kept_text.push_str(&rule.content);
            kept_hashes.insert(rule.sha256.clone());
            let section = to_section(rule);
            if rule.cache_stability == CacheStability::PrefixStable {
                prefix.push(section);
            } else {
                delta.push(section);
            }
        }

        let prefix_text = join_sections(&prefix);
        let delta_text = join_sections(&delta);
        if prefix_text.len() as u64 > self.budgets.combined_prefix_max_bytes {
            return Err(RulesManifestError::BudgetExceeded {
                what: "prefix".to_string(),
            });
        }
        if delta_text.len() as u64 > self.budgets.combined_delta_max_bytes {
            return Err(RulesManifestError::BudgetExceeded {
                what: "delta".to_string(),
            });
        }
        let (prefix_sha256, delta_sha256, combined_sha256) = hash_pair(&prefix_text, &delta_text);
        Ok(ResolvedRules {
            prefix,
            delta,
            skipped_ids: skipped,
            prefix_text,
            delta_text,
            prefix_sha256,
            delta_sha256,
            combined_sha256,
        })
    }
}

fn empty_resolved() -> ResolvedRules {
    let (prefix_sha256, delta_sha256, combined_sha256) = hash_pair("", "");
    ResolvedRules {
        prefix: Vec::new(),
        delta: Vec::new(),
        skipped_ids: Vec::new(),
        prefix_text: String::new(),
        delta_text: String::new(),
        prefix_sha256,
        delta_sha256,
        combined_sha256,
    }
}

fn layer_selected(layer: Layer, query: &SelectQuery) -> bool {
    if query.skip_layers.contains(&layer) {
        return false;
    }
    match &query.allow_layers {
        Some(allow) => allow.contains(&layer),
        None => true,
    }
}

fn is_duplicate(
    rule: &RuleFragment,
    existing: &str,
    chunks: &HashSet<String>,
    kept_text: &str,
    kept_hashes: &HashSet<String>,
) -> bool {
    let marker = rule.dedupe_marker.as_str();
    let content = rule.content.as_str();
    let digest = rule.sha256.as_str();
    contains_needle(existing, marker)
        || contains_needle(kept_text, marker)
        || contains_needle(existing, content)
        || contains_needle(kept_text, content)
        || contains_needle(existing, digest)
        || contains_needle(kept_text, digest)
        || chunks.contains(digest)
        || kept_hashes.contains(digest)
}

fn contains_needle(haystack: &str, needle: &str) -> bool {
    !needle.is_empty() && haystack.contains(needle)
}

fn to_section(rule: &RuleFragment) -> ResolvedSection {
    ResolvedSection {
        id: rule.id.clone(),
        layer: rule.layer,
        priority: rule.priority,
        path: rule.path.clone(),
        dedupe_marker: rule.dedupe_marker.clone(),
        content: rule.content.clone(),
        sha256: rule.sha256.clone(),
        cache_stability: rule.cache_stability,
    }
}

fn join_sections(sections: &[ResolvedSection]) -> String {
    let mut out = String::new();
    for (index, section) in sections.iter().enumerate() {
        if index > 0 {
            out.push_str(SECTION_SEPARATOR);
        }
        out.push_str(&section.content);
    }
    out
}

fn hash_pair(prefix: &str, delta: &str) -> (String, String, String) {
    let prefix_sha256 = sha256_text(prefix);
    let delta_sha256 = sha256_text(delta);
    let combined_sha256 = sha256_text(&format!("{prefix_sha256}:{delta_sha256}"));
    (prefix_sha256, delta_sha256, combined_sha256)
}

fn sha256_text(text: &str) -> String {
    sha256_hex(text.as_bytes())
}

fn sha256_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        hex.push(char::from(HEX[usize::from(byte >> 4)]));
        hex.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    hex
}

fn chunk_hashes(text: &str) -> HashSet<String> {
    text.split(SECTION_SEPARATOR)
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(sha256_text)
        .collect()
}

fn target_matches(patterns: &[String], target: &str) -> bool {
    if target.is_empty() {
        return false;
    }
    patterns.iter().any(|pattern| glob_match(pattern, target))
}

fn glob_match(pattern: &str, text: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();
    let stars = pattern.iter().filter(|ch| **ch == '*').count();
    if stars > MAX_GLOB_STARS {
        return false;
    }
    let mut dp = vec![vec![false; text.len() + 1]; pattern.len() + 1];
    dp[0][0] = true;
    for i in 1..=pattern.len() {
        if pattern[i - 1] == '*' {
            dp[i][0] = dp[i - 1][0];
        }
    }
    for i in 1..=pattern.len() {
        for j in 1..=text.len() {
            if pattern[i - 1] == '*' {
                dp[i][j] = dp[i - 1][j] || dp[i][j - 1];
            } else if pattern[i - 1] == '?' || pattern[i - 1] == text[j - 1] {
                dp[i][j] = dp[i - 1][j - 1];
            }
        }
    }
    dp[pattern.len()][text.len()]
}

fn read_manifest_text(path: &Path) -> Result<String, RulesManifestError> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Err(RulesManifestError::NotFound);
        }
        Err(_) => return Err(RulesManifestError::ReadFailed),
    };
    if meta.file_type().is_symlink() {
        return Err(RulesManifestError::PathEscape {
            path: "manifest".to_string(),
        });
    }
    if !meta.is_file() {
        return Err(invalid("manifest is not a regular file"));
    }
    if meta.len() > ABSOLUTE_MAX_BYTES {
        return Err(RulesManifestError::BudgetExceeded {
            what: "manifest".to_string(),
        });
    }
    let bytes = read_capped(path, ABSOLUTE_MAX_BYTES)?;
    String::from_utf8(bytes).map_err(|_| invalid("manifest is not valid utf-8"))
}

fn read_capped(path: &Path, limit: u64) -> Result<Vec<u8>, RulesManifestError> {
    let file = File::open(path).map_err(|_| RulesManifestError::ReadFailed)?;
    let mut bytes = Vec::new();
    file.take(limit.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|_| RulesManifestError::ReadFailed)?;
    if bytes.len() as u64 > limit {
        return Err(RulesManifestError::BudgetExceeded {
            what: "manifest".to_string(),
        });
    }
    Ok(bytes)
}

fn manifest_root(path: &Path) -> Result<PathBuf, RulesManifestError> {
    let parent = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    fs::canonicalize(parent).map_err(|_| RulesManifestError::ReadFailed)
}

/// Single containment gate for a fragment path.
///
/// Lexical rejection, symlink rejection, and the canonical-prefix check all
/// live here. Callers must not accept a path that this function rejects.
fn contain_fragment(root: &Path, relative: &str) -> Result<PathBuf, RulesManifestError> {
    reject_lexical_path(relative)?;
    let cursor = walk_no_symlink(root, relative)?;
    let root_canon = fs::canonicalize(root).map_err(|_| RulesManifestError::ReadFailed)?;
    let file_canon = fs::canonicalize(&cursor).map_err(|_| RulesManifestError::ReadFailed)?;
    match file_canon.strip_prefix(&root_canon) {
        Ok(rest) if !rest.as_os_str().is_empty() => Ok(file_canon),
        _ => Err(RulesManifestError::PathEscape {
            path: relative.to_string(),
        }),
    }
}

fn reject_lexical_path(relative: &str) -> Result<(), RulesManifestError> {
    let bad = || RulesManifestError::PathEscape {
        path: escape_label(relative),
    };
    if relative.is_empty()
        || relative.len() > MAX_REL_PATH
        || relative.contains('\0')
        || relative.contains('\\')
        || relative.starts_with('/')
        || relative.ends_with('/')
    {
        return Err(bad());
    }
    let bytes = relative.as_bytes();
    if bytes.len() >= 2 && bytes[1] == b':' {
        return Err(bad());
    }
    for segment in relative.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." || segment.contains(':') {
            return Err(bad());
        }
        if segment.chars().any(char::is_control) {
            return Err(bad());
        }
    }
    Ok(())
}

fn escape_label(relative: &str) -> String {
    let bytes = relative.as_bytes();
    let absolute = relative.contains('\\')
        || relative.starts_with('/')
        || (bytes.len() >= 2 && bytes[1] == b':');
    if absolute || relative.contains('\0') || relative.len() > MAX_REL_PATH {
        "absolute".to_string()
    } else {
        relative.to_string()
    }
}

fn walk_no_symlink(root: &Path, relative: &str) -> Result<PathBuf, RulesManifestError> {
    let mut cursor = root.to_path_buf();
    let parts: Vec<&str> = relative.split('/').collect();
    for (index, segment) in parts.iter().enumerate() {
        cursor.push(segment);
        let meta = match fs::symlink_metadata(&cursor) {
            Ok(meta) => meta,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Err(RulesManifestError::MissingFragment {
                    path: relative.to_string(),
                });
            }
            Err(_) => return Err(RulesManifestError::ReadFailed),
        };
        if meta.file_type().is_symlink() {
            return Err(RulesManifestError::PathEscape {
                path: relative.to_string(),
            });
        }
        let last = index + 1 == parts.len();
        if last {
            if !meta.is_file() {
                return Err(rejected(relative, "not a file"));
            }
        } else if !meta.is_dir() {
            return Err(rejected(relative, "not a directory"));
        }
    }
    Ok(cursor)
}

fn read_fragment(
    root: &Path,
    relative: &str,
    max_bytes: u64,
) -> Result<String, RulesManifestError> {
    let full = contain_fragment(root, relative)?;
    let meta = match fs::symlink_metadata(&full) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Err(RulesManifestError::MissingFragment {
                path: relative.to_string(),
            });
        }
        Err(_) => return Err(RulesManifestError::ReadFailed),
    };
    if meta.file_type().is_symlink() {
        return Err(RulesManifestError::PathEscape {
            path: relative.to_string(),
        });
    }
    if !meta.is_file() {
        return Err(rejected(relative, "not a file"));
    }
    if meta.len() > ABSOLUTE_MAX_BYTES {
        return Err(RulesManifestError::BudgetExceeded {
            what: relative.to_string(),
        });
    }
    let bytes = read_limited(&full, ABSOLUTE_MAX_BYTES, relative)?;
    if bytes.len() as u64 > ABSOLUTE_MAX_BYTES {
        return Err(RulesManifestError::BudgetExceeded {
            what: relative.to_string(),
        });
    }
    let text = String::from_utf8(bytes).map_err(|_| rejected(relative, "not utf-8"))?;
    let normalized = normalize_newlines(&text);
    if normalized.len() as u64 > max_bytes {
        return Err(RulesManifestError::BudgetExceeded {
            what: relative.to_string(),
        });
    }
    if has_disallowed_controls(&normalized) {
        return Err(rejected(relative, "control character"));
    }
    if contains_secret(&normalized) {
        return Err(rejected(relative, "secret"));
    }
    Ok(normalized)
}

fn read_limited(path: &Path, limit: u64, relative: &str) -> Result<Vec<u8>, RulesManifestError> {
    let file = File::open(path).map_err(|_| RulesManifestError::ReadFailed)?;
    let mut bytes = Vec::new();
    file.take(limit.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|_| RulesManifestError::ReadFailed)?;
    if bytes.len() as u64 > limit {
        return Err(RulesManifestError::BudgetExceeded {
            what: relative.to_string(),
        });
    }
    Ok(bytes)
}

fn normalize_newlines(text: &str) -> String {
    text.replace("\r\n", "\n").replace('\r', "\n")
}

fn has_disallowed_controls(text: &str) -> bool {
    text.chars()
        .any(|ch| ch.is_control() && ch != '\n' && ch != '\t')
}

fn contains_secret(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    if lower.contains("-----begin ") && lower.contains("private key-----") {
        return true;
    }
    const PREFIXES: [(&str, usize); 9] = [
        ("github_pat_", 8),
        ("ghp_", 8),
        ("sk-", 8),
        ("AKIA", 8),
        ("AIza", 8),
        ("xoxb-", 8),
        ("xoxp-", 8),
        ("xoxa-", 8),
        ("xoxs-", 8),
    ];
    PREFIXES
        .iter()
        .any(|(prefix, tail)| token_prefix(text, prefix, *tail))
}

fn token_prefix(text: &str, prefix: &str, min_tail: usize) -> bool {
    let bytes = text.as_bytes();
    let needle = prefix.as_bytes();
    if needle.len() > bytes.len() {
        return false;
    }
    let last = bytes.len() - needle.len();
    for start in 0..=last {
        if !bytes[start..].starts_with(needle) {
            continue;
        }
        let boundary_ok = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
        if !boundary_ok {
            continue;
        }
        let tail = bytes[start + needle.len()..]
            .iter()
            .take_while(|byte| byte.is_ascii_alphanumeric() || **byte == b'_' || **byte == b'-')
            .count();
        if tail >= min_tail {
            return true;
        }
    }
    false
}

fn rejected(path: &str, reason: &str) -> RulesManifestError {
    RulesManifestError::RejectedFragment {
        path: path.to_string(),
        reason: reason.to_string(),
    }
}

fn extract_content(text: &str, mode: ExtractMode, marker: &str) -> Result<String, ExtractFailure> {
    let normalized = text.trim();
    if normalized.is_empty() {
        return Err(ExtractFailure::Empty);
    }
    let body = match mode {
        ExtractMode::Full => normalized.to_string(),
        ExtractMode::CoreSpanOrFull => {
            let spans = core_spans(normalized);
            if spans.is_empty() {
                normalized.to_string()
            } else {
                let joined = spans.join(SECTION_SEPARATOR);
                if !joined.contains(marker) && normalized.contains(marker) {
                    format!("{marker}\n{joined}")
                } else {
                    joined
                }
            }
        }
    };
    if body.trim().is_empty() {
        return Err(ExtractFailure::Empty);
    }
    if !body.contains(marker) {
        return Err(ExtractFailure::MissingMarker);
    }
    Ok(body)
}

enum ExtractFailure {
    Empty,
    MissingMarker,
}

fn core_spans(text: &str) -> Vec<String> {
    let mut spans = Vec::new();
    let mut buffer: Option<Vec<&str>> = None;
    for line in text.lines() {
        let stripped = line.trim();
        if stripped == CORE_BEGIN {
            buffer = Some(Vec::new());
            continue;
        }
        if stripped == CORE_END {
            if let Some(lines) = buffer.take() {
                let chunk = lines.join("\n");
                let chunk = chunk.trim_matches('\n');
                if !chunk.is_empty() {
                    spans.push(chunk.to_string());
                }
            }
            continue;
        }
        if let Some(lines) = buffer.as_mut() {
            lines.push(line);
        }
    }
    if let Some(lines) = buffer {
        let chunk = lines.join("\n");
        let chunk = chunk.trim_matches('\n');
        if !chunk.is_empty() {
            spans.push(chunk.to_string());
        }
    }
    spans
}

struct LayerLimit {
    max_bytes: u64,
    stability: CacheStability,
}

struct RuleSpec {
    id: String,
    layer: Layer,
    priority: i64,
    path: String,
    extract: ExtractMode,
    stability: CacheStability,
    max_bytes: u64,
    marker: String,
    skip_targets: Vec<String>,
    targets: Vec<String>,
}

fn compile_manifest(value: YamlValue, root: &Path) -> Result<RulesManifest, RulesManifestError> {
    let mut root_map = YMap::take(value, "manifest")?;
    let version = as_i64(root_map.require("schema_version")?, "schema_version")?;
    if version != i64::from(SCHEMA_VERSION) {
        return Err(RulesManifestError::UnsupportedVersion { version });
    }
    let description = match root_map.optional("description") {
        Some(value) => as_limited_str(value, "description", MAX_DESCRIPTION_LEN)?,
        None => String::new(),
    };
    let budgets = parse_budgets(root_map.require("budgets")?)?;
    let limits = parse_layers(root_map.require("layers")?, &budgets)?;
    let rules = parse_rules(root_map.require("rules")?, &limits, &budgets, root)?;
    root_map.finish("manifest")?;
    Ok(RulesManifest {
        schema_version: SCHEMA_VERSION,
        description,
        rules,
        budgets,
    })
}

fn parse_budgets(value: YamlValue) -> Result<Budgets, RulesManifestError> {
    let mut map = YMap::take(value, "budgets")?;
    let budgets = Budgets {
        l1_max_bytes: require_budget(map.require("l1_max_bytes")?, "budgets.l1_max_bytes")?,
        l2_max_bytes: require_budget(map.require("l2_max_bytes")?, "budgets.l2_max_bytes")?,
        l3_max_bytes: require_budget(map.require("l3_max_bytes")?, "budgets.l3_max_bytes")?,
        l4_max_bytes: require_budget(map.require("l4_max_bytes")?, "budgets.l4_max_bytes")?,
        combined_prefix_max_bytes: require_budget(
            map.require("combined_prefix_max_bytes")?,
            "budgets.combined_prefix_max_bytes",
        )?,
        combined_delta_max_bytes: require_budget(
            map.require("combined_delta_max_bytes")?,
            "budgets.combined_delta_max_bytes",
        )?,
    };
    map.finish("budgets")?;
    Ok(budgets)
}

fn parse_layers(
    value: YamlValue,
    budgets: &Budgets,
) -> Result<[LayerLimit; 4], RulesManifestError> {
    let mut map = YMap::take(value, "layers")?;
    let mut limits = Vec::with_capacity(4);
    for name in ["L1", "L2", "L3", "L4"] {
        let layer = Layer::parse(name)?;
        let mut spec = YMap::take(map.require(name)?, name)?;
        let title = as_limited_str(spec.require("title")?, "title", MAX_TITLE_LEN)?;
        let _ = title;
        let stability = CacheStability::parse(as_str(
            spec.require("default_cache_stability")?,
            "default_cache_stability",
        )?)?;
        if stability != CacheStability::required(layer) {
            return Err(invalid(format!(
                "{name} default_cache_stability must be {}",
                CacheStability::required(layer).as_str()
            )));
        }
        let max_bytes = require_budget(spec.require("max_bytes")?, "layers.max_bytes")?;
        if max_bytes > budgets.for_layer(layer) {
            return Err(invalid(format!(
                "{name} max_bytes exceeds the layer budget"
            )));
        }
        spec.finish(name)?;
        limits.push(LayerLimit {
            max_bytes,
            stability,
        });
    }
    map.finish("layers")?;
    Ok([
        limits.remove(0),
        limits.remove(0),
        limits.remove(0),
        limits.remove(0),
    ])
}

fn parse_rules(
    value: YamlValue,
    limits: &[LayerLimit; 4],
    budgets: &Budgets,
    root: &Path,
) -> Result<Vec<RuleFragment>, RulesManifestError> {
    let YamlValue::Seq(items) = value else {
        return Err(invalid("rules must be a list"));
    };
    if items.is_empty() {
        return Err(invalid("rules must be a non-empty list"));
    }
    if items.len() > MAX_RULES {
        return Err(invalid("rules has too many entries"));
    }
    let mut seen_ids = HashSet::new();
    let mut seen_paths = HashSet::new();
    let mut seen_markers = HashSet::new();
    let mut rules = Vec::with_capacity(items.len());
    for (index, item) in items.into_iter().enumerate() {
        let spec = parse_rule_spec(item, index, limits, budgets)?;
        if !seen_ids.insert(spec.id.clone()) {
            return Err(invalid(format!("duplicate rule id '{}'", spec.id)));
        }
        if !seen_paths.insert(spec.path.clone()) {
            return Err(invalid(format!("duplicate rule path '{}'", spec.path)));
        }
        if !seen_markers.insert(spec.marker.clone()) {
            return Err(invalid("duplicate dedupe marker"));
        }
        rules.push(load_rule(spec, index, root)?);
    }
    Ok(rules)
}

fn parse_rule_spec(
    value: YamlValue,
    index: usize,
    limits: &[LayerLimit; 4],
    budgets: &Budgets,
) -> Result<RuleSpec, RulesManifestError> {
    let where_rule = format!("rules[{index}]");
    let mut map = YMap::take(value, &where_rule)?;
    let id = as_limited_str(map.require("id")?, "id", MAX_ID_LEN)?;
    if !valid_rule_id(&id) {
        return Err(invalid(format!("rules[{index}].id is invalid")));
    }
    let layer = Layer::parse(as_str(map.require("layer")?, "layer")?)?;
    let path = as_limited_str(map.require("path")?, "path", MAX_REL_PATH)?;
    let priority = match map.optional("priority") {
        Some(value) => as_i64(value, "priority")?,
        None => 0,
    };
    let extract = match map.optional("extract") {
        Some(value) => ExtractMode::parse(as_str(value, "extract")?)?,
        None => ExtractMode::Full,
    };
    let stability =
        CacheStability::parse(as_str(map.require("cache_stability")?, "cache_stability")?)?;
    if stability != CacheStability::required(layer) {
        return Err(invalid(format!(
            "{id} cache_stability must be {}",
            CacheStability::required(layer).as_str()
        )));
    }
    let max_bytes = require_budget(map.require("max_bytes")?, "max_bytes")?;
    let limit = &limits[layer_index(layer)];
    if stability != limit.stability {
        return Err(invalid("rule cache_stability does not match its layer"));
    }
    let ceiling = limit.max_bytes.min(budgets.for_layer(layer));
    if max_bytes > ceiling {
        return Err(invalid(format!(
            "{id} max_bytes exceeds the {layer} ceiling",
            layer = layer.as_str()
        )));
    }
    let marker = match map.optional("dedupe_marker") {
        Some(value) => as_limited_str(value, "dedupe_marker", MAX_MARKER_LEN)?,
        None => default_marker(&id),
    };
    if marker.chars().any(char::is_control) {
        return Err(invalid("dedupe_marker contains a control character"));
    }
    let skip_targets = match map.optional("skip_targets") {
        Some(value) => normalize_patterns(
            as_string_list(value, "skip_targets")?,
            "skip_targets",
            false,
        )?,
        None => Vec::new(),
    };
    let mut match_map = YMap::take(map.require("match")?, "match")?;
    let targets = normalize_patterns(
        as_string_list(match_map.require("target")?, "match.target")?,
        "match.target",
        true,
    )?;
    match_map.finish("match")?;
    map.finish(&where_rule)?;
    Ok(RuleSpec {
        id,
        layer,
        priority,
        path,
        extract,
        stability,
        max_bytes,
        marker,
        skip_targets,
        targets,
    })
}

fn load_rule(
    spec: RuleSpec,
    source_index: usize,
    root: &Path,
) -> Result<RuleFragment, RulesManifestError> {
    let raw = read_fragment(root, &spec.path, spec.max_bytes)?;
    let content = match extract_content(&raw, spec.extract, &spec.marker) {
        Ok(content) => content,
        Err(ExtractFailure::Empty) => return Err(rejected(&spec.path, "empty")),
        Err(ExtractFailure::MissingMarker) => return Err(rejected(&spec.path, "missing marker")),
    };
    if content.len() as u64 > spec.max_bytes {
        return Err(RulesManifestError::BudgetExceeded { what: spec.path });
    }
    let sha256 = sha256_text(&content);
    Ok(RuleFragment {
        id: spec.id,
        layer: spec.layer,
        priority: spec.priority,
        source_index,
        path: spec.path,
        dedupe_marker: spec.marker,
        content,
        sha256,
        cache_stability: spec.stability,
        skip_targets: spec.skip_targets,
        targets: spec.targets,
    })
}

fn layer_index(layer: Layer) -> usize {
    match layer {
        Layer::L1 => 0,
        Layer::L2 => 1,
        Layer::L3 => 2,
        Layer::L4 => 3,
    }
}

fn default_marker(id: &str) -> String {
    format!("<!-- RULE:{id} -->")
}

fn valid_rule_id(id: &str) -> bool {
    let mut parts = id.split('.');
    let Some(first) = parts.next() else {
        return false;
    };
    if !is_id_head(first) {
        return false;
    }
    let mut extra = false;
    for part in parts {
        extra = true;
        if part.is_empty()
            || !part.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'-'
            })
        {
            return false;
        }
    }
    extra
}

fn is_id_head(part: &str) -> bool {
    !part.is_empty()
        && part
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
}

fn normalize_patterns(
    items: Vec<String>,
    label: &str,
    allow_star: bool,
) -> Result<Vec<String>, RulesManifestError> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let pattern = item.to_ascii_lowercase();
        if !valid_pattern(&pattern) {
            return Err(invalid(format!("{label} has an invalid pattern")));
        }
        if !allow_star && pattern == "*" {
            return Err(invalid(format!("{label} must not be a match-all pattern")));
        }
        if out.contains(&pattern) {
            return Err(invalid(format!("{label} contains a duplicate pattern")));
        }
        out.push(pattern);
    }
    Ok(out)
}

fn valid_pattern(pattern: &str) -> bool {
    if pattern.is_empty() || pattern.len() > MAX_PATTERN_LEN {
        return false;
    }
    if pattern.chars().filter(|ch| *ch == '*').count() > MAX_GLOB_STARS {
        return false;
    }
    pattern.chars().all(|ch| {
        ch.is_ascii_lowercase() || ch.is_ascii_digit() || matches!(ch, '_' | '.' | '*' | '?' | '-')
    })
}

fn require_budget(value: YamlValue, label: &str) -> Result<u64, RulesManifestError> {
    let value = as_i64(value, label)?;
    let Ok(n) = u64::try_from(value) else {
        return Err(invalid(format!("{label} must be a positive integer")));
    };
    if n == 0 || n > ABSOLUTE_MAX_BYTES {
        return Err(invalid(format!(
            "{label} must be between 1 and {ABSOLUTE_MAX_BYTES} bytes"
        )));
    }
    Ok(n)
}

fn invalid(message: impl Into<String>) -> RulesManifestError {
    RulesManifestError::InvalidYaml {
        message: message.into(),
    }
}

struct YMap {
    entries: Vec<(String, YamlValue)>,
}

impl YMap {
    fn take(value: YamlValue, label: &str) -> Result<Self, RulesManifestError> {
        match value {
            YamlValue::Map(entries) => Ok(Self { entries }),
            _ => Err(invalid(format!("{label} must be a mapping"))),
        }
    }

    fn require(&mut self, key: &str) -> Result<YamlValue, RulesManifestError> {
        let Some(position) = self.entries.iter().position(|(name, _)| name == key) else {
            return Err(invalid(format!("missing key '{key}'")));
        };
        Ok(self.entries.swap_remove(position).1)
    }

    fn optional(&mut self, key: &str) -> Option<YamlValue> {
        let position = self.entries.iter().position(|(name, _)| name == key)?;
        Some(self.entries.swap_remove(position).1)
    }

    fn finish(self, label: &str) -> Result<(), RulesManifestError> {
        if let Some((key, _)) = self.entries.first() {
            return Err(invalid(format!("{label} has unknown key '{key}'")));
        }
        Ok(())
    }
}

fn as_str(value: YamlValue, label: &str) -> Result<String, RulesManifestError> {
    match value {
        YamlValue::Str(text) => {
            if text.is_empty() {
                return Err(invalid(format!("{label} must be a non-empty string")));
            }
            if text.chars().any(char::is_control) {
                return Err(invalid(format!("{label} contains a control character")));
            }
            Ok(text)
        }
        _ => Err(invalid(format!("{label} must be a string"))),
    }
}

fn as_limited_str(
    value: YamlValue,
    label: &str,
    max_len: usize,
) -> Result<String, RulesManifestError> {
    let text = as_str(value, label)?;
    if text.len() > max_len {
        return Err(invalid(format!("{label} is too long")));
    }
    Ok(text)
}

fn as_i64(value: YamlValue, label: &str) -> Result<i64, RulesManifestError> {
    match value {
        YamlValue::Int(value) => Ok(value),
        _ => Err(invalid(format!("{label} must be an integer"))),
    }
}

fn as_string_list(value: YamlValue, label: &str) -> Result<Vec<String>, RulesManifestError> {
    let YamlValue::Seq(items) = value else {
        return Err(invalid(format!("{label} must be a list")));
    };
    if items.is_empty() {
        return Err(invalid(format!("{label} must be a non-empty list")));
    }
    if items.len() > MAX_TARGETS {
        return Err(invalid(format!("{label} has too many items")));
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(as_str(item, label)?);
    }
    Ok(out)
}

#[derive(Debug)]
enum YamlValue {
    Int(i64),
    Str(String),
    Seq(Vec<YamlValue>),
    Map(Vec<(String, YamlValue)>),
}

struct YamlLine {
    number: usize,
    indent: usize,
    text: String,
}

fn parse_yaml_subset(text: &str) -> Result<YamlValue, RulesManifestError> {
    let lines = preprocess_yaml(text)?;
    if lines.is_empty() {
        return Err(invalid("manifest is empty"));
    }
    let first = &lines[0];
    if first.indent != 0 {
        return Err(invalid("root mapping must start at column 0"));
    }
    if first.text.starts_with('-') {
        return Err(invalid("root must be a mapping"));
    }
    let (value, next) = parse_map(&lines, 0, 0, 1)?;
    if next != lines.len() {
        return Err(invalid(format!(
            "trailing yaml content at line {}",
            lines[next].number
        )));
    }
    Ok(value)
}

fn preprocess_yaml(text: &str) -> Result<Vec<YamlLine>, RulesManifestError> {
    if text.contains('\t') {
        return Err(invalid("tabs are not allowed"));
    }
    reject_bare_carriage_return(text)?;
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let normalized = text.replace("\r\n", "\n");
    let mut lines = Vec::new();
    for (index, raw) in normalized.split('\n').enumerate() {
        let indent = raw.chars().take_while(|ch| *ch == ' ').count();
        let body = strip_comment(&raw[indent..]).trim_end();
        if body.is_empty() {
            continue;
        }
        if body == "---" || body == "..." || body.starts_with('%') {
            return Err(invalid(format!(
                "unsupported yaml syntax at line {}",
                index + 1
            )));
        }
        lines.push(YamlLine {
            number: index + 1,
            indent,
            text: body.to_string(),
        });
        if lines.len() > MAX_LINES {
            return Err(invalid("manifest has too many lines"));
        }
    }
    Ok(lines)
}

fn reject_bare_carriage_return(text: &str) -> Result<(), RulesManifestError> {
    let bytes = text.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\r' {
            let followed_by_lf = index + 1 < bytes.len() && bytes[index + 1] == b'\n';
            if !followed_by_lf {
                return Err(invalid("carriage return is not allowed"));
            }
            index += 2;
            continue;
        }
        index += 1;
    }
    Ok(())
}

fn strip_comment(input: &str) -> &str {
    let mut in_single = false;
    let mut in_double = false;
    let mut escape = false;
    let chars: Vec<(usize, char)> = input.char_indices().collect();
    for (index, &(byte_index, ch)) in chars.iter().enumerate() {
        if in_double && escape {
            escape = false;
            continue;
        }
        if in_double {
            if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_double = false;
            }
            continue;
        }
        if in_single {
            if ch == '\'' {
                in_single = false;
            }
            continue;
        }
        if ch == '"' {
            in_double = true;
            continue;
        }
        if ch == '\'' {
            in_single = true;
            continue;
        }
        let preceded_by_space = index == 0 || chars[index - 1].1.is_whitespace();
        if ch == '#' && preceded_by_space {
            return input[..byte_index].trim_end();
        }
    }
    input.trim_end()
}

fn parse_map(
    lines: &[YamlLine],
    mut index: usize,
    indent: usize,
    depth: usize,
) -> Result<(YamlValue, usize), RulesManifestError> {
    if depth > MAX_DEPTH {
        return Err(invalid("document is too deeply nested"));
    }
    if index >= lines.len() || lines[index].indent != indent {
        return Err(invalid("expected a mapping"));
    }
    let mut entries = Vec::new();
    while index < lines.len() && lines[index].indent == indent {
        if lines[index].text.starts_with('-') {
            return Err(invalid(format!(
                "expected a mapping key at line {}",
                lines[index].number
            )));
        }
        let number = lines[index].number;
        let (key, scalar) = split_entry(&lines[index].text, number)?;
        if entries.iter().any(|(name, _)| name == &key) {
            return Err(invalid(format!("duplicate key '{key}' at line {number}")));
        }
        index += 1;
        let value = if scalar.is_empty() {
            let (nested, next) = parse_nested(lines, index, indent, depth + 1)?;
            index = next;
            nested
        } else {
            parse_scalar(&scalar, number)?
        };
        entries.push((key, value));
    }
    if entries.is_empty() {
        return Err(invalid("expected a mapping"));
    }
    Ok((YamlValue::Map(entries), index))
}

fn parse_seq(
    lines: &[YamlLine],
    mut index: usize,
    indent: usize,
    depth: usize,
) -> Result<(YamlValue, usize), RulesManifestError> {
    if depth > MAX_DEPTH {
        return Err(invalid("document is too deeply nested"));
    }
    let mut items = Vec::new();
    while index < lines.len() && lines[index].indent == indent {
        let number = lines[index].number;
        let text = lines[index].text.as_str();
        let (rest, key_column) = if text == "-" {
            ("", indent + 1)
        } else if let Some(rest) = text.strip_prefix("- ") {
            (rest, indent + 2)
        } else {
            return Err(invalid(format!(
                "list item requires a space after '-' at line {number}"
            )));
        };
        index += 1;
        if rest.is_empty() {
            let (value, next) = parse_nested(lines, index, indent, depth + 1)?;
            index = next;
            items.push(value);
            continue;
        }
        if entry_looks_like_key(rest) {
            let (key, scalar) = split_entry(rest, number)?;
            let mut entries = Vec::new();
            let first = if scalar.is_empty() {
                let (value, next) = parse_nested(lines, index, key_column, depth + 1)?;
                index = next;
                value
            } else {
                parse_scalar(&scalar, number)?
            };
            entries.push((key, first));
            while index < lines.len()
                && lines[index].indent == key_column
                && !lines[index].text.starts_with('-')
            {
                let next_number = lines[index].number;
                let (key, scalar) = split_entry(&lines[index].text, next_number)?;
                if entries.iter().any(|(name, _)| name == &key) {
                    return Err(invalid(format!(
                        "duplicate key '{key}' at line {next_number}"
                    )));
                }
                index += 1;
                let value = if scalar.is_empty() {
                    let (value, next) = parse_nested(lines, index, key_column, depth + 1)?;
                    index = next;
                    value
                } else {
                    parse_scalar(&scalar, next_number)?
                };
                entries.push((key, value));
            }
            items.push(YamlValue::Map(entries));
        } else {
            items.push(parse_scalar(rest, number)?);
        }
    }
    if items.is_empty() {
        return Err(invalid("expected a list"));
    }
    Ok((YamlValue::Seq(items), index))
}

fn parse_nested(
    lines: &[YamlLine],
    index: usize,
    parent_indent: usize,
    depth: usize,
) -> Result<(YamlValue, usize), RulesManifestError> {
    if index >= lines.len() || lines[index].indent <= parent_indent {
        let number = lines
            .get(index)
            .map(|line| line.number)
            .unwrap_or(parent_indent);
        return Err(invalid(format!("expected a nested value at line {number}")));
    }
    let indent = lines[index].indent;
    if lines[index].text.starts_with('-') {
        parse_seq(lines, index, indent, depth)
    } else {
        parse_map(lines, index, indent, depth)
    }
}

fn entry_looks_like_key(text: &str) -> bool {
    if text.starts_with('"') || text.starts_with('\'') {
        return false;
    }
    split_entry(text, 0).is_ok()
}

fn split_entry(text: &str, number: usize) -> Result<(String, String), RulesManifestError> {
    let mut in_single = false;
    let mut in_double = false;
    let mut escape = false;
    for (index, ch) in text.char_indices() {
        if in_double && escape {
            escape = false;
            continue;
        }
        if in_double {
            if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_double = false;
            }
            continue;
        }
        if in_single {
            if ch == '\'' {
                in_single = false;
            }
            continue;
        }
        if ch == '"' {
            in_double = true;
            continue;
        }
        if ch == '\'' {
            in_single = true;
            continue;
        }
        if ch == ':' {
            let key = parse_key(text[..index].trim(), number)?;
            let after = &text[index + 1..];
            if !after.is_empty() && !after.starts_with(' ') {
                return Err(invalid(format!(
                    "mapping colon must be followed by a space at line {number}"
                )));
            }
            return Ok((key, after.trim().to_string()));
        }
    }
    Err(invalid(format!(
        "mapping entry requires a colon at line {number}"
    )))
}

fn parse_key(raw: &str, number: usize) -> Result<String, RulesManifestError> {
    let key = if raw.starts_with('"') || raw.starts_with('\'') {
        match parse_quoted(raw, number)? {
            Some(text) => text,
            None => {
                return Err(invalid(format!("invalid key at line {number}")));
            }
        }
    } else {
        raw.to_string()
    };
    if key.is_empty()
        || key.len() > 128
        || !key
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
    {
        return Err(invalid(format!("invalid key at line {number}")));
    }
    Ok(key)
}

fn parse_scalar(raw: &str, number: usize) -> Result<YamlValue, RulesManifestError> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(invalid(format!("empty scalar at line {number}")));
    }
    if raw.len() > MAX_SCALAR_LEN {
        return Err(invalid(format!("scalar is too long at line {number}")));
    }
    if let Some(text) = parse_quoted(raw, number)? {
        if text.chars().any(char::is_control) {
            return Err(invalid(format!(
                "scalar contains a control character at line {number}"
            )));
        }
        return Ok(YamlValue::Str(text));
    }
    let Some(first) = raw.chars().next() else {
        return Err(invalid(format!("empty scalar at line {number}")));
    };
    if matches!(
        first,
        '&' | '*' | '!' | '{' | '[' | '>' | '|' | '%' | '?' | '`'
    ) && raw != "*"
    {
        return Err(invalid(format!("unsupported yaml syntax at line {number}")));
    }
    if raw == "*" {
        return Ok(YamlValue::Str("*".to_string()));
    }
    if matches!(
        raw,
        "null" | "Null" | "NULL" | "~" | "true" | "True" | "TRUE" | "false" | "False" | "FALSE"
    ) {
        return Err(invalid(format!("unsupported yaml scalar at line {number}")));
    }
    if let Some(value) = parse_i64_token(raw) {
        return Ok(YamlValue::Int(value));
    }
    if raw.chars().any(char::is_control)
        || raw.contains('[')
        || raw.contains(']')
        || raw.contains('{')
        || raw.contains('}')
        || raw.contains(',')
    {
        return Err(invalid(format!("unsupported yaml syntax at line {number}")));
    }
    Ok(YamlValue::Str(raw.to_string()))
}

fn parse_quoted(raw: &str, number: usize) -> Result<Option<String>, RulesManifestError> {
    if let Some(inner) = raw.strip_prefix('"') {
        let Some(inner) = inner.strip_suffix('"') else {
            return Err(invalid(format!("unterminated string at line {number}")));
        };
        if raw.len() < 2 {
            return Err(invalid(format!("unterminated string at line {number}")));
        }
        return Ok(Some(unescape_double(inner, number)?));
    }
    if let Some(inner) = raw.strip_prefix('\'') {
        let Some(inner) = inner.strip_suffix('\'') else {
            return Err(invalid(format!("unterminated string at line {number}")));
        };
        if inner.contains('\\') {
            return Err(invalid(format!(
                "unsupported string escape at line {number}"
            )));
        }
        return Ok(Some(inner.replace("''", "'")));
    }
    Ok(None)
}

fn unescape_double(inner: &str, number: usize) -> Result<String, RulesManifestError> {
    let mut out = String::new();
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('\\') => out.push('\\'),
            Some('"') => out.push('"'),
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            _ => {
                return Err(invalid(format!(
                    "unsupported string escape at line {number}"
                )));
            }
        }
    }
    Ok(out)
}

fn parse_i64_token(raw: &str) -> Option<i64> {
    if raw == "0" {
        return Some(0);
    }
    let (negative, digits) = if let Some(rest) = raw.strip_prefix('-') {
        (true, rest)
    } else {
        (false, raw)
    };
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    if digits.starts_with('0') {
        return None;
    }
    let value = digits.parse::<i64>().ok()?;
    Some(if negative { -value } else { value })
}
