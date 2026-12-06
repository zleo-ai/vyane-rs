//! Integration tests for the declarative rules manifest loader.

#![allow(clippy::unwrap_used)]

use std::fs;
use std::path::{Path, PathBuf};

use vyane_config::{
    CacheStability, Layer, RulesLoad, RulesManifestError, SCHEMA_VERSION, SECTION_SEPARATOR,
    SelectQuery, load, load_optional,
};

#[test]
fn layered_load_is_deterministic() {
    assert_eq!(SCHEMA_VERSION, 1);
    assert_eq!(SECTION_SEPARATOR, "\n\n");

    let rules = [
        sample_rule(
            "sample.l1.core",
            "L1",
            "core.md",
            30,
            "prefix_stable",
            &["worker"],
            &[],
        ),
        sample_rule(
            "sample.l2.context",
            "L2",
            "context.md",
            10,
            "prefix_stable",
            &["worker"],
            &[],
        ),
        sample_rule(
            "sample.l3.local",
            "L3",
            "local.md",
            20,
            "prefix_stable",
            &["worker"],
            &[],
        ),
        sample_rule(
            "sample.l4.delta",
            "L4",
            "delta.md",
            10,
            "delta_on_family_change",
            &["worker"],
            &[],
        ),
    ];
    let yaml = document(&rules.concat(), 8_192, 4_096);
    let files = [
        (
            "core.md",
            fragment("sample.l1.core", "Keep the answer concrete."),
        ),
        (
            "context.md",
            fragment("sample.l2.context", "Name the audience."),
        ),
        (
            "local.md",
            fragment("sample.l3.local", "Prefer the project vocabulary."),
        ),
        (
            "delta.md",
            fragment("sample.l4.delta", "Follow the latest correction."),
        ),
    ];
    let (dir, manifest) = write_manifest(&files, &yaml);
    let loaded = load(&manifest).unwrap();
    let first = loaded.select(&SelectQuery::new("worker")).unwrap();
    let second = loaded.select(&SelectQuery::new("Worker")).unwrap();
    assert_eq!(first.combined_sha256, second.combined_sha256);
    assert_eq!(
        first
            .prefix
            .iter()
            .map(|section| section.id.as_str())
            .collect::<Vec<_>>(),
        vec!["sample.l2.context", "sample.l3.local", "sample.l1.core"]
    );
    assert_eq!(first.delta.len(), 1);
    assert_eq!(first.delta[0].id, "sample.l4.delta");
    assert_eq!(
        first.prefix[0].cache_stability,
        CacheStability::PrefixStable
    );
    assert_eq!(
        first.delta[0].cache_stability,
        CacheStability::DeltaOnFamilyChange
    );
    assert_eq!(first.prefix[0].layer, Layer::L2);
    assert_eq!(first.delta[0].layer, Layer::L4);
    assert!(!first.prefix_text.is_empty());
    assert!(!first.delta_text.is_empty());
    assert_eq!(
        first.render(),
        format!(
            "{}{SECTION_SEPARATOR}{}",
            first.prefix_text, first.delta_text
        )
    );
    assert_eq!(
        first.combined_sha256,
        independent_combined(&first.prefix_text, &first.delta_text)
    );
    assert_eq!(first.prefix_sha256, independent_sha(&first.prefix_text));
    assert_eq!(first.delta_sha256, independent_sha(&first.delta_text));

    let again = load(&manifest)
        .unwrap()
        .select(&SelectQuery::new("worker"))
        .unwrap();
    assert_eq!(again.combined_sha256, first.combined_sha256);

    let crlf = fs::read_to_string(&manifest).unwrap().replace('\n', "\r\n");
    fs::write(&manifest, crlf).unwrap();
    let from_crlf = load(&manifest)
        .unwrap()
        .select(&SelectQuery::new("worker"))
        .unwrap();
    assert_eq!(from_crlf.combined_sha256, first.combined_sha256);
    drop(dir);
}

#[test]
fn target_and_layer_filters() {
    let rules = [
        sample_rule(
            "sample.l1.core",
            "L1",
            "core.md",
            30,
            "prefix_stable",
            &["cli", "api"],
            &[],
        ),
        sample_rule(
            "sample.l2.context",
            "L2",
            "context.md",
            10,
            "prefix_stable",
            &["*"],
            &["batch"],
        ),
        sample_rule(
            "sample.l3.local",
            "L3",
            "local.md",
            20,
            "prefix_stable",
            &["worker"],
            &[],
        ),
        sample_rule(
            "sample.l4.delta",
            "L4",
            "delta.md",
            10,
            "delta_on_family_change",
            &["*"],
            &[],
        ),
    ];
    let (dir, manifest) =
        write_manifest(&standard_files(), &document(&rules.concat(), 8_192, 4_096));
    let loaded = load(&manifest).unwrap();

    let cli = loaded.select(&SelectQuery::new("CLI")).unwrap();
    assert_eq!(
        ids(&cli.prefix),
        vec!["sample.l2.context", "sample.l1.core"]
    );
    assert_eq!(ids(&cli.delta), vec!["sample.l4.delta"]);

    let worker = loaded.select(&SelectQuery::new("worker")).unwrap();
    assert_eq!(
        ids(&worker.prefix),
        vec!["sample.l2.context", "sample.l3.local"]
    );
    assert_eq!(ids(&worker.delta), vec!["sample.l4.delta"]);

    let batch = loaded.select(&SelectQuery::new("batch")).unwrap();
    assert!(batch.prefix.is_empty());
    assert_eq!(ids(&batch.delta), vec!["sample.l4.delta"]);
    assert_eq!(batch.skipped_ids, vec!["sample.l2.context".to_string()]);

    for target in ["", "   ", "\t"] {
        let empty = loaded.select(&SelectQuery::new(target)).unwrap();
        assert!(empty.prefix.is_empty());
        assert!(empty.delta.is_empty());
        assert!(empty.skipped_ids.is_empty());
        assert_eq!(empty.combined_sha256, independent_combined("", ""));
    }

    let only_delta = loaded
        .select(&SelectQuery::new("worker").allow_layers([Layer::L4]))
        .unwrap();
    assert!(only_delta.prefix.is_empty());
    assert_eq!(ids(&only_delta.delta), vec!["sample.l4.delta"]);

    let no_delta = loaded
        .select(&SelectQuery::new("worker").skip_layers([Layer::L4]))
        .unwrap();
    assert!(no_delta.delta.is_empty());
    assert_eq!(
        ids(&no_delta.prefix),
        vec!["sample.l2.context", "sample.l3.local"]
    );

    let none = loaded
        .select(&SelectQuery::new("worker").allow_layers([]))
        .unwrap();
    assert!(none.prefix.is_empty());
    assert!(none.delta.is_empty());
    drop(dir);
}

#[test]
fn duplicate_injection_is_removed() {
    let rule = sample_rule(
        "sample.l1.core",
        "L1",
        "core.md",
        1,
        "prefix_stable",
        &["worker"],
        &[],
    );
    let (dir, manifest) = write_manifest(
        &[(
            "core.md",
            fragment("sample.l1.core", "Keep the answer concrete."),
        )],
        &document(&rule, 8_192, 4_096),
    );
    let loaded = load(&manifest).unwrap();
    let marker = loaded.rules[0].dedupe_marker.clone();
    let digest = loaded.rules[0].sha256.clone();
    let content = loaded.rules[0].content.clone();
    assert!(!content.contains(&digest));

    let by_marker = loaded
        .select(&SelectQuery::new("worker").existing_text(format!("\r\n{marker}\r\n")))
        .unwrap();
    assert!(by_marker.prefix.is_empty());
    assert_eq!(by_marker.skipped_ids, vec!["sample.l1.core".to_string()]);

    let by_digest = loaded
        .select(&SelectQuery::new("worker").existing_text(digest))
        .unwrap();
    assert!(by_digest.prefix.is_empty());

    let by_body = loaded
        .select(&SelectQuery::new("worker").existing_text(content))
        .unwrap();
    assert!(by_body.prefix.is_empty());
    drop(dir);

    let first = sample_rule(
        "sample.l1.core",
        "L1",
        "core.md",
        1,
        "prefix_stable",
        &["worker"],
        &[],
    );
    let second = sample_rule(
        "sample.l1.extra",
        "L1",
        "extra.md",
        2,
        "prefix_stable",
        &["worker"],
        &[],
    );
    let first_body = fragment(
        "sample.l1.core",
        "Keep the answer concrete.\n<!-- RULE:sample.l1.extra -->",
    );
    let (dir, manifest) = write_manifest(
        &[
            ("core.md", first_body),
            ("extra.md", fragment("sample.l1.extra", "A later section.")),
        ],
        &document(&format!("{first}{second}"), 8_192, 4_096),
    );
    let loaded = load(&manifest).unwrap();
    let resolved = loaded.select(&SelectQuery::new("worker")).unwrap();
    assert_eq!(ids(&resolved.prefix), vec!["sample.l1.core"]);
    assert_eq!(resolved.skipped_ids, vec!["sample.l1.extra".to_string()]);
    drop(dir);
}

#[test]
fn parent_segment_cannot_escape() {
    let dir = tempfile::tempdir().unwrap();
    let bundle = dir.path().join("bundle");
    fs::create_dir_all(&bundle).unwrap();
    let outside = dir.path().join("outside.md");
    fs::write(&outside, fragment("sample.l1.core", "outside the root")).unwrap();

    for relative in ["../outside.md", "nested/../../outside.md"] {
        let manifest = write_yaml(
            &bundle,
            &document(
                &sample_rule(
                    "sample.l1.core",
                    "L1",
                    relative,
                    1,
                    "prefix_stable",
                    &["worker"],
                    &[],
                ),
                8_192,
                4_096,
            ),
        );
        let err = load(&manifest).unwrap_err();
        match &err {
            RulesManifestError::PathEscape { path } if path == relative => {}
            _ => panic!("expected path escape for {relative}, got {err:?}"),
        }
        assert!(matches!(
            load_optional(&manifest),
            RulesLoad::Degraded {
                reason: RulesManifestError::PathEscape { .. }
            }
        ));
    }
}

#[test]
fn absolute_path_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let bundle = dir.path().join("bundle");
    fs::create_dir_all(&bundle).unwrap();
    let outside = dir.path().join("outside.md");
    fs::write(
        &outside,
        fragment("sample.l1.core", "UNIQUE-SENTINEL-DO-NOT-LEAK"),
    )
    .unwrap();
    let manifest = write_yaml(
        &bundle,
        &document(
            &sample_rule(
                "sample.l1.core",
                "L1",
                &outside.display().to_string(),
                1,
                "prefix_stable",
                &["worker"],
                &[],
            ),
            8_192,
            4_096,
        ),
    );
    match load(&manifest).unwrap_err() {
        RulesManifestError::PathEscape { path } => assert_eq!(path, "absolute"),
        other => panic!("expected an absolute-path escape, got {other:?}"),
    }
}

#[test]
fn symlink_escape_is_rejected_when_the_os_allows_it() {
    let dir = tempfile::tempdir().unwrap();
    let bundle = dir.path().join("bundle");
    fs::create_dir_all(&bundle).unwrap();
    let outside = dir.path().join("outside.md");
    fs::write(&outside, fragment("sample.l1.core", "outside the root")).unwrap();
    let link = bundle.join("link.md");
    if let Err(err) = symlink_file(&outside, &link) {
        eprintln!("symlink creation unavailable: {err}");
        return;
    }
    let manifest = write_yaml(
        &bundle,
        &document(
            &sample_rule(
                "sample.l1.core",
                "L1",
                "link.md",
                1,
                "prefix_stable",
                &["worker"],
                &[],
            ),
            8_192,
            4_096,
        ),
    );
    assert!(matches!(
        load(&manifest).unwrap_err(),
        RulesManifestError::PathEscape { .. }
    ));

    let linked_manifest = bundle.join("linked.yaml");
    if symlink_file(&manifest, &linked_manifest).is_ok() {
        assert!(matches!(
            load(&linked_manifest).unwrap_err(),
            RulesManifestError::PathEscape { path } if path == "manifest"
        ));
    }
}

#[test]
fn corrupt_yaml_degrades() {
    let dir = tempfile::tempdir().unwrap();
    let bundle = dir.path().join("bundle");
    fs::create_dir_all(&bundle).unwrap();
    let corrupt = write_yaml(&bundle, "schema_version: [\n");
    assert!(matches!(
        load_optional(&corrupt),
        RulesLoad::Degraded {
            reason: RulesManifestError::InvalidYaml { .. }
        }
    ));

    let duplicate = write_yaml(&bundle, "schema_version: 1\nschema_version: 1\n");
    match load_optional(&duplicate) {
        RulesLoad::Degraded {
            reason: RulesManifestError::InvalidYaml { message },
        } => assert!(message.contains("duplicate")),
        other => panic!("expected a duplicate-key failure, got {other:?}"),
    }

    let unsupported = write_yaml(&bundle, "schema_version: 2\n");
    assert!(matches!(
        load_optional(&unsupported),
        RulesLoad::Degraded {
            reason: RulesManifestError::UnsupportedVersion { version: 2 }
        }
    ));
}

#[test]
fn missing_manifest_and_fragment_degrade() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.yaml");
    assert!(matches!(
        load(&missing).unwrap_err(),
        RulesManifestError::NotFound
    ));
    assert!(matches!(
        load_optional(&missing),
        RulesLoad::Degraded {
            reason: RulesManifestError::NotFound
        }
    ));

    let bundle = dir.path().join("bundle");
    fs::create_dir_all(&bundle).unwrap();
    let manifest = write_yaml(
        &bundle,
        &document(
            &sample_rule(
                "sample.l1.core",
                "L1",
                "missing.md",
                1,
                "prefix_stable",
                &["worker"],
                &[],
            ),
            8_192,
            4_096,
        ),
    );
    assert!(matches!(
        load_optional(&manifest),
        RulesLoad::Degraded {
            reason: RulesManifestError::MissingFragment { .. }
        }
    ));
}

#[test]
fn multibyte_budget_rejects_without_splitting() {
    let marker = "<!-- RULE:sample.l1.core -->";
    let raw = format!("{marker}\n你");
    assert!(!raw.is_char_boundary(raw.len() - 1));
    let file_len = raw.len() as u64;

    let (dir, manifest) = write_manifest(
        &[("core.md", raw.clone())],
        &document(
            &sample_rule(
                "sample.l1.core",
                "L1",
                "core.md",
                1,
                "prefix_stable",
                &["worker"],
                &[],
            )
            .replace("max_bytes: 1024", &format!("max_bytes: {file_len}")),
            8_192,
            4_096,
        ),
    );
    let loaded = load(&manifest).unwrap();
    assert!(loaded.rules[0].content.contains('你'));
    drop(dir);

    let (dir, manifest) = write_manifest(
        &[("core.md", raw)],
        &document(
            &sample_rule(
                "sample.l1.core",
                "L1",
                "core.md",
                1,
                "prefix_stable",
                &["worker"],
                &[],
            )
            .replace("max_bytes: 1024", &format!("max_bytes: {}", file_len - 1)),
            8_192,
            4_096,
        ),
    );
    assert!(matches!(
        load(&manifest).unwrap_err(),
        RulesManifestError::BudgetExceeded { .. }
    ));
    drop(dir);
}

#[test]
fn combined_budget_is_enforced_after_load() {
    let (dir, manifest) = write_manifest(
        &[(
            "core.md",
            fragment("sample.l1.core", "Keep the answer concrete."),
        )],
        &document(
            &sample_rule(
                "sample.l1.core",
                "L1",
                "core.md",
                1,
                "prefix_stable",
                &["worker"],
                &[],
            ),
            1,
            4_096,
        ),
    );
    let loaded = load(&manifest).unwrap();
    let empty = loaded.select(&SelectQuery::new("   ")).unwrap();
    assert!(empty.prefix.is_empty());
    match loaded.select(&SelectQuery::new("worker")).unwrap_err() {
        RulesManifestError::BudgetExceeded { what } => assert_eq!(what, "prefix"),
        other => panic!("expected a combined prefix budget error, got {other:?}"),
    }
    drop(dir);
}

#[test]
fn core_span_keeps_the_declared_marker() {
    let body = "\
<!-- RULE:sample.l1.core -->
outside prose that the span omits
<!-- CORE:BEGIN -->
inside the core span
<!-- CORE:END -->
";
    let rule = sample_rule(
        "sample.l1.core",
        "L1",
        "core.md",
        1,
        "prefix_stable",
        &["worker"],
        &[],
    )
    .replace("extract: full", "extract: core_span_or_full");
    let (dir, manifest) = write_manifest(
        &[("core.md", body.to_string())],
        &document(&rule, 8_192, 4_096),
    );
    let loaded = load(&manifest).unwrap();
    let content = &loaded.rules[0].content;
    assert!(content.starts_with("<!-- RULE:sample.l1.core -->\n"));
    assert!(content.contains("inside the core span"));
    assert!(!content.contains("outside prose"));
    drop(dir);
}

#[test]
fn secret_material_is_rejected() {
    let body = fragment("sample.l1.core", "-----BEGIN OPENSSH PRIVATE KEY-----");
    let (dir, manifest) = write_manifest(
        &[("core.md", body)],
        &document(
            &sample_rule(
                "sample.l1.core",
                "L1",
                "core.md",
                1,
                "prefix_stable",
                &["worker"],
                &[],
            ),
            8_192,
            4_096,
        ),
    );
    match load(&manifest).unwrap_err() {
        RulesManifestError::RejectedFragment { reason, .. } => assert_eq!(reason, "secret"),
        other => panic!("expected a secret rejection, got {other:?}"),
    }
    drop(dir);
}

fn standard_files() -> [(&'static str, String); 4] {
    [
        (
            "core.md",
            fragment("sample.l1.core", "Keep the answer concrete."),
        ),
        (
            "context.md",
            fragment("sample.l2.context", "Name the audience."),
        ),
        (
            "local.md",
            fragment("sample.l3.local", "Prefer the project vocabulary."),
        ),
        (
            "delta.md",
            fragment("sample.l4.delta", "Follow the latest correction."),
        ),
    ]
}

fn fragment(id: &str, body: &str) -> String {
    format!("<!-- RULE:{id} -->\n{body}\n")
}

fn sample_rule(
    id: &str,
    layer: &str,
    path: &str,
    priority: i64,
    stability: &str,
    targets: &[&str],
    skip: &[&str],
) -> String {
    let mut target_lines = String::new();
    for target in targets {
        target_lines.push_str(&format!("        - {target}\n"));
    }
    let mut skip_lines = String::new();
    if !skip.is_empty() {
        skip_lines.push_str("    skip_targets:\n");
        for target in skip {
            skip_lines.push_str(&format!("      - {target}\n"));
        }
    }
    format!(
        "  - id: {id}\n    layer: {layer}\n    path: {path}\n    priority: {priority}\n    extract: full\n    cache_stability: {stability}\n    max_bytes: 1024\n    dedupe_marker: \"<!-- RULE:{id} -->\"\n{skip_lines}    match:\n      target:\n{target_lines}"
    )
}

fn document(rules: &str, prefix_budget: u64, delta_budget: u64) -> String {
    format!(
        "\
schema_version: 1
description: Generic layered rules
layers:
  L1:
    title: Core
    default_cache_stability: prefix_stable
    max_bytes: 4096
  L2:
    title: Context
    default_cache_stability: prefix_stable
    max_bytes: 4096
  L3:
    title: Local
    default_cache_stability: prefix_stable
    max_bytes: 4096
  L4:
    title: Delta
    default_cache_stability: delta_on_family_change
    max_bytes: 4096
budgets:
  l1_max_bytes: 4096
  l2_max_bytes: 4096
  l3_max_bytes: 4096
  l4_max_bytes: 4096
  combined_prefix_max_bytes: {prefix_budget}
  combined_delta_max_bytes: {delta_budget}
rules:
{rules}"
    )
}

fn write_manifest(files: &[(&str, String)], yaml: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let bundle = dir.path().join("bundle");
    fs::create_dir_all(&bundle).unwrap();
    for (name, body) in files {
        let path = bundle.join(name);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, body).unwrap();
    }
    let manifest = write_yaml(&bundle, yaml);
    (dir, manifest)
}

fn write_yaml(bundle: &Path, yaml: &str) -> PathBuf {
    let manifest = bundle.join("rules.yaml");
    fs::write(&manifest, yaml).unwrap();
    manifest
}

fn ids(sections: &[vyane_config::ResolvedSection]) -> Vec<&str> {
    sections.iter().map(|section| section.id.as_str()).collect()
}

fn independent_combined(prefix: &str, delta: &str) -> String {
    let prefix_sha = independent_sha(prefix);
    let delta_sha = independent_sha(delta);
    independent_sha(&format!("{prefix_sha}:{delta_sha}"))
}

fn independent_sha(text: &str) -> String {
    use sha2::Digest as _;
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = sha2::Sha256::digest(text.as_bytes());
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        hex.push(char::from(HEX[usize::from(byte >> 4)]));
        hex.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    hex
}

fn symlink_file(target: &Path, link: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        std::os::windows::fs::symlink_file(target, link)
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = (target, link);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "symlink",
        ))
    }
}
