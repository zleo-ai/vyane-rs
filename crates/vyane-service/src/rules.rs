//! Opt-in rules-manifest injection for service dispatch.
//!
//! A [`VyaneService`](crate::VyaneService) carries no rules by default, and
//! dispatch then leaves the task's system prompt untouched. A caller that
//! passes a [`ServiceRulesConfig`] to
//! [`VyaneService::with_rules_manifest`](crate::VyaneService::with_rules_manifest)
//! loads one manifest through [`vyane_config::load`], which fails closed.
//! Each dispatch and broadcast task then gets the selected sections rendered
//! by [`ResolvedRules::render`], placed before any caller system prompt.
//! Sections whose dedupe marker is already in that system prompt are skipped,
//! so applying the same rules twice changes nothing.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use vyane_config::{
    Layer, ResolvedRules, RulesManifest, SECTION_SEPARATOR, SelectQuery, load as load_rules,
};
use vyane_core::TaskSpec;

/// Explicit request to load a rules manifest for one service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceRulesConfig {
    manifest_path: PathBuf,
    target: String,
    include_delta: bool,
}

impl ServiceRulesConfig {
    /// Load the manifest at `manifest_path` and select rules for `target`.
    ///
    /// The L4 delta layer is left out unless [`Self::include_delta`] turns
    /// it on.
    #[must_use]
    pub fn new(manifest_path: impl Into<PathBuf>, target: impl Into<String>) -> Self {
        Self {
            manifest_path: manifest_path.into(),
            target: target.into(),
            include_delta: false,
        }
    }

    /// Include the L4 delta layer after the prefix-stable layers.
    #[must_use]
    pub fn include_delta(mut self, include: bool) -> Self {
        self.include_delta = include;
        self
    }

    /// Manifest file the rules are loaded from.
    #[must_use]
    pub fn manifest_path(&self) -> &Path {
        &self.manifest_path
    }

    /// Selection target passed to [`SelectQuery::new`].
    #[must_use]
    pub fn target(&self) -> &str {
        &self.target
    }
}

/// Loaded manifest plus the selection the service applies to every task.
#[derive(Debug, Clone)]
pub(crate) struct ServiceRules {
    manifest: RulesManifest,
    target: String,
    include_delta: bool,
}

impl ServiceRules {
    /// Load and validate the manifest. Every loader error is returned.
    ///
    /// The error text names the failure kind only; the manifest path is not
    /// echoed.
    pub(crate) fn load(config: &ServiceRulesConfig) -> Result<Self> {
        let manifest = load_rules(&config.manifest_path).context("load rules manifest")?;
        Ok(Self {
            manifest,
            target: config.target.clone(),
            include_delta: config.include_delta,
        })
    }

    /// Select rules against `existing_system`, which is used for dedupe.
    pub(crate) fn resolve(&self, existing_system: Option<&str>) -> Result<ResolvedRules> {
        let mut query = SelectQuery::new(self.target.clone())
            .existing_text(existing_system.unwrap_or_default().to_owned());
        if !self.include_delta {
            query = query.skip_layers([Layer::L4]);
        }
        self.manifest
            .select(&query)
            .context("select rules from manifest")
    }

    /// Place the rendered rules before the task's system prompt.
    ///
    /// An empty selection leaves the task unchanged.
    pub(crate) fn apply(&self, task: &mut TaskSpec) -> Result<()> {
        let rendered = self.resolve(task.system.as_deref())?.render();
        if rendered.is_empty() {
            return Ok(());
        }
        task.system = Some(match task.system.take() {
            Some(system) if !system.is_empty() => {
                format!("{rendered}{SECTION_SEPARATOR}{system}")
            }
            _ => rendered,
        });
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::fs;

    use super::*;

    const MARKER_CORE: &str = "<!-- rule:sample.core -->";
    const MARKER_LOCAL: &str = "<!-- rule:sample.local -->";
    const MARKER_DELTA: &str = "<!-- rule:sample.delta -->";

    fn rule(id: &str, layer: &str, path: &str, priority: i64, stability: &str) -> String {
        format!(
            "  - id: {id}\n    layer: {layer}\n    path: {path}\n    priority: {priority}\n    \
             dedupe_marker: \"<!-- rule:{id} -->\"\n    cache_stability: {stability}\n    \
             max_bytes: 2048\n    extract: full\n    match:\n      target:\n        - worker\n"
        )
    }

    fn layer(name: &str, stability: &str) -> String {
        format!(
            "  {name}:\n    title: {name}\n    default_cache_stability: {stability}\n    \
             max_bytes: 4096\n"
        )
    }

    /// Write a three-rule manifest (L1, L3, L4) and return its path.
    fn sample_manifest(dir: &Path) -> PathBuf {
        fs::write(
            dir.join("core.md"),
            format!("{MARKER_CORE}\nKeep answers concrete.\n"),
        )
        .unwrap();
        fs::write(
            dir.join("local.md"),
            format!("{MARKER_LOCAL}\nUse the project vocabulary.\n"),
        )
        .unwrap();
        fs::write(
            dir.join("delta.md"),
            format!("{MARKER_DELTA}\nFollow the latest correction.\n"),
        )
        .unwrap();
        let yaml = format!(
            "schema_version: 1\nbudgets:\n  l1_max_bytes: 4096\n  l2_max_bytes: 4096\n  \
             l3_max_bytes: 4096\n  l4_max_bytes: 4096\n  combined_prefix_max_bytes: 8192\n  \
             combined_delta_max_bytes: 4096\nlayers:\n{}{}{}{}rules:\n{}{}{}",
            layer("L1", "prefix_stable"),
            layer("L2", "prefix_stable"),
            layer("L3", "prefix_stable"),
            layer("L4", "delta_on_family_change"),
            rule("sample.local", "L3", "local.md", 20, "prefix_stable"),
            rule("sample.core", "L1", "core.md", 10, "prefix_stable"),
            rule(
                "sample.delta",
                "L4",
                "delta.md",
                10,
                "delta_on_family_change"
            ),
        );
        let path = dir.join("rules.yaml");
        fs::write(&path, yaml).unwrap();
        path
    }

    #[test]
    fn sample_manifest_loads() {
        let dir = tempfile::tempdir().unwrap();
        let path = sample_manifest(dir.path());
        ServiceRules::load(&ServiceRulesConfig::new(path, "worker")).unwrap();
    }

    #[test]
    fn apply_prepends_prefix_layers_in_priority_order_and_skips_delta_by_default() {
        let dir = tempfile::tempdir().unwrap();
        let path = sample_manifest(dir.path());
        let rules = ServiceRules::load(&ServiceRulesConfig::new(path, "worker")).unwrap();
        let mut task = TaskSpec::new("hello");
        task.system = Some("caller system".to_owned());
        rules.apply(&mut task).unwrap();
        let system = task.system.unwrap();
        let core = system.find(MARKER_CORE).unwrap();
        let local = system.find(MARKER_LOCAL).unwrap();
        assert!(core < local, "priority order: {system}");
        assert!(!system.contains(MARKER_DELTA));
        assert!(system.ends_with(&format!("{SECTION_SEPARATOR}caller system")));
    }

    #[test]
    fn include_delta_appends_l4_after_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let path = sample_manifest(dir.path());
        let rules =
            ServiceRules::load(&ServiceRulesConfig::new(path, "worker").include_delta(true))
                .unwrap();
        let mut task = TaskSpec::new("hello");
        rules.apply(&mut task).unwrap();
        let system = task.system.unwrap();
        assert!(system.find(MARKER_LOCAL).unwrap() < system.find(MARKER_DELTA).unwrap());
    }

    #[test]
    fn apply_is_deterministic_and_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let path = sample_manifest(dir.path());
        let config = ServiceRulesConfig::new(path, "worker");
        let first = ServiceRules::load(&config).unwrap();
        let second = ServiceRules::load(&config).unwrap();
        assert_eq!(
            first.resolve(None).unwrap().combined_sha256,
            second.resolve(None).unwrap().combined_sha256
        );

        let mut task = TaskSpec::new("hello");
        first.apply(&mut task).unwrap();
        let once = task.system.clone();
        first.apply(&mut task).unwrap();
        assert_eq!(
            task.system, once,
            "dedupe markers keep a second apply inert"
        );
    }

    #[test]
    fn unmatched_target_leaves_task_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let path = sample_manifest(dir.path());
        let rules = ServiceRules::load(&ServiceRulesConfig::new(path, "reviewer")).unwrap();
        let mut task = TaskSpec::new("hello");
        rules.apply(&mut task).unwrap();
        assert_eq!(task.system, None);
        task.system = Some("kept".to_owned());
        rules.apply(&mut task).unwrap();
        assert_eq!(task.system.as_deref(), Some("kept"));
    }

    #[test]
    fn missing_manifest_fails_closed_without_echoing_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("private-dir-name").join("absent.yaml");
        let error = ServiceRules::load(&ServiceRulesConfig::new(path, "worker")).unwrap_err();
        let text = format!("{error:#}");
        assert!(text.contains("rules manifest was not found"), "{text}");
        assert!(!text.contains("private-dir-name"), "{text}");
    }

    #[test]
    fn invalid_manifest_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rules.yaml");
        fs::write(&path, "schema_version: 2\n").unwrap();
        assert!(ServiceRules::load(&ServiceRulesConfig::new(path, "worker")).is_err());
    }
}
