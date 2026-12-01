//! Discovery of bounded `AGENTS.md` text. The collector is not wired into a
//! harness adapter; these tests call it directly.

use std::path::{Path, PathBuf};

use vyane_harness::agents_md::{
    AGENTS_FILENAME, DEFAULT_MAX_LEVELS, SINGLE_FILE_LIMIT_BYTES, TOTAL_LIMIT_BYTES,
};
use vyane_harness::{build_agents_md_context, collect_agents_md};

fn write_bytes(path: &Path, bytes: &[u8]) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create parent directories");
    }
    std::fs::write(path, bytes).expect("write file");
}

fn contents(entries: &[(PathBuf, String)]) -> Vec<&str> {
    entries.iter().map(|(_, text)| text.as_str()).collect()
}

fn ancestor(path: &Path, levels: usize) -> PathBuf {
    let mut cursor = path.to_path_buf();
    for _ in 0..levels {
        assert!(cursor.pop(), "path ended before the requested parent");
    }
    cursor
}

/// Marker length used by the total-budget case. The kept tail is that marker
/// only when the remaining budget is longer than this.
const TRUNCATION_MARKER_LEN: usize = 32;

fn padded(label: &str, len: usize) -> Vec<u8> {
    let mut body = label.as_bytes().to_vec();
    body.push(b'\n');
    assert!(
        body.len() <= len,
        "label is longer than the requested file size"
    );
    body.resize(len, b'x');
    body
}

#[test]
fn outermost_file_is_rendered_before_the_nearest_file() {
    let root = tempfile::tempdir().expect("temp dir");
    let workdir = root.path().join("sub").join("deep");
    write_bytes(&root.path().join(AGENTS_FILENAME), b"ROOT RULES");
    write_bytes(&workdir.join(AGENTS_FILENAME), b"LOCAL RULES");

    let entries = collect_agents_md(&workdir, Some(root.path()));
    assert_eq!(contents(&entries), ["ROOT RULES", "LOCAL RULES"]);

    let rendered = build_agents_md_context(&workdir, Some(root.path()));
    let root_at = rendered.find("ROOT RULES").expect("root text is rendered");
    let local_at = rendered
        .find("LOCAL RULES")
        .expect("local text is rendered");
    assert!(root_at < local_at);
    assert!(rendered.contains("## AGENTS.md project instructions"));
    assert!(rendered.contains("--- BEGIN AGENTS.md:"));
    assert!(rendered.contains("--- END AGENTS.md:"));
    assert!(rendered.ends_with('\n'));
    assert!(!rendered.ends_with("\n\n"));
}

#[test]
fn directory_without_agents_file_renders_empty() {
    let root = tempfile::tempdir().expect("temp dir");
    write_bytes(&root.path().join("README.md"), b"NOT AGENTS");

    assert_eq!(
        collect_agents_md(root.path(), Some(root.path())),
        Vec::<(PathBuf, String)>::new()
    );
    assert_eq!(build_agents_md_context(root.path(), Some(root.path())), "");
}

#[test]
fn stop_root_bounds_the_walk() {
    let root = tempfile::tempdir().expect("temp dir");
    let workdir = root.path().join("proj");
    write_bytes(&root.path().join(AGENTS_FILENAME), b"ABOVE STOP");
    write_bytes(&workdir.join(AGENTS_FILENAME), b"IN SCOPE");

    let entries = collect_agents_md(&workdir, Some(&workdir));
    assert_eq!(contents(&entries), ["IN SCOPE"]);
    let rendered = build_agents_md_context(&workdir, Some(&workdir));
    assert!(!rendered.contains("ABOVE STOP"));
    assert!(rendered.contains("IN SCOPE"));
}

#[test]
fn workdir_outside_stop_root_reads_nothing() {
    let root = tempfile::tempdir().expect("temp dir");
    let elsewhere = root.path().join("elsewhere");
    let stop = root.path().join("proj");
    write_bytes(&elsewhere.join(AGENTS_FILENAME), b"X");

    assert_eq!(
        collect_agents_md(&elsewhere, Some(&stop)),
        Vec::<(PathBuf, String)>::new()
    );
    assert_eq!(build_agents_md_context(&elsewhere, Some(&stop)), "");
}

#[test]
fn oversized_file_is_truncated_not_dropped() {
    let root = tempfile::tempdir().expect("temp dir");
    let big = vec![b'A'; SINGLE_FILE_LIMIT_BYTES + 5_000];
    write_bytes(&root.path().join(AGENTS_FILENAME), &big);

    let entries = collect_agents_md(root.path(), Some(root.path()));
    assert_eq!(entries.len(), 1);
    let content = &entries[0].1;
    assert_eq!(content.len(), SINGLE_FILE_LIMIT_BYTES);
    assert!(content.len() <= SINGLE_FILE_LIMIT_BYTES);
    assert!(content.starts_with('A'));
    assert!(content.contains("[AGENTS.md content truncated]"));
    assert!(content.len() < big.len());

    let rendered = build_agents_md_context(root.path(), Some(root.path()));
    assert!(rendered.contains("[AGENTS.md content truncated]"));
    assert!(!rendered.is_empty());
}

#[test]
fn directory_named_agents_md_is_skipped() {
    let root = tempfile::tempdir().expect("temp dir");
    std::fs::create_dir(root.path().join(AGENTS_FILENAME)).expect("create directory");
    write_bytes(
        &root.path().join(AGENTS_FILENAME).join("inside.txt"),
        b"NESTED",
    );

    assert_eq!(
        collect_agents_md(root.path(), Some(root.path())),
        Vec::<(PathBuf, String)>::new()
    );
    assert_eq!(build_agents_md_context(root.path(), Some(root.path())), "");
}

#[test]
fn walk_stops_after_max_levels() {
    let root = tempfile::tempdir().expect("temp dir");
    let mut deep = root.path().to_path_buf();
    for index in 0..12 {
        deep.push(format!("l{index}"));
    }
    write_bytes(&deep.join(AGENTS_FILENAME), b"NEAR");
    let edge = ancestor(&deep, DEFAULT_MAX_LEVELS - 1);
    let past = ancestor(&deep, DEFAULT_MAX_LEVELS);
    write_bytes(&edge.join(AGENTS_FILENAME), b"EDGE");
    write_bytes(&past.join(AGENTS_FILENAME), b"PAST");
    write_bytes(&root.path().join(AGENTS_FILENAME), b"FAR_ABOVE");

    let entries = collect_agents_md(&deep, None);
    assert_eq!(contents(&entries), ["EDGE", "NEAR"]);
}

#[test]
fn total_budget_keeps_nearer_files_and_truncates_the_last_fit() {
    let root = tempfile::tempdir().expect("temp dir");
    let labels = ["FAR", "PART", "C2", "C3", "C4", "C5", "NEAR"];
    let mut dir = root.path().to_path_buf();
    let mut levels = Vec::new();
    for _ in labels {
        dir.push("nest");
        levels.push(dir.clone());
    }
    let chunk = 50_000usize;
    let full_files = 5usize;
    let remainder = TOTAL_LIMIT_BYTES - chunk * full_files;
    assert!(remainder > TRUNCATION_MARKER_LEN);
    assert!(remainder < SINGLE_FILE_LIMIT_BYTES);

    for (index, level) in levels.iter().enumerate() {
        let size = if (2..2 + full_files).contains(&index) {
            chunk
        } else {
            SINGLE_FILE_LIMIT_BYTES + 80
        };
        write_bytes(&level.join(AGENTS_FILENAME), &padded(labels[index], size));
    }
    let workdir = levels.last().expect("deepest directory");
    let entries = collect_agents_md(workdir, Some(root.path()));
    let texts = contents(&entries);
    let first_lines: Vec<&str> = texts
        .iter()
        .map(|text| text.lines().next().expect("file label"))
        .collect();
    assert_eq!(first_lines, ["PART", "C2", "C3", "C4", "C5", "NEAR"]);
    assert!(texts.iter().all(|text| !text.starts_with("FAR\n")));
    assert_eq!(texts[0].len(), remainder);
    assert!(texts[0].contains("[AGENTS.md content truncated]"));
    assert_eq!(texts[5].len(), chunk);
    assert!(!texts[5].contains("truncated"));
    let kept: usize = texts.iter().map(|text| text.len()).sum();
    assert_eq!(kept, TOTAL_LIMIT_BYTES);
}

#[test]
fn invalid_utf8_is_kept_with_replacement() {
    let root = tempfile::tempdir().expect("temp dir");
    write_bytes(
        &root.path().join(AGENTS_FILENAME),
        b"\xff\xfe valid-ish \x80text",
    );

    let entries = collect_agents_md(root.path(), Some(root.path()));
    assert_eq!(entries.len(), 1);
    assert!(entries[0].1.contains("valid-ish"));
    assert!(entries[0].1.contains('\u{FFFD}'));
}

#[cfg(unix)]
#[test]
fn symlink_outside_stop_root_is_skipped_and_inside_symlink_is_kept() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().expect("temp dir");
    let stop = root.path().join("proj");
    let workdir = stop.join("work");
    std::fs::create_dir_all(&workdir).expect("workdir");
    let outside = root.path().join("outside.txt");
    write_bytes(&outside, b"OUTSIDE");
    symlink(&outside, workdir.join(AGENTS_FILENAME)).expect("symlink outside");

    assert_eq!(
        collect_agents_md(&workdir, Some(&stop)),
        Vec::<(PathBuf, String)>::new()
    );

    std::fs::remove_file(workdir.join(AGENTS_FILENAME)).expect("remove symlink");
    let inside = stop.join("real.md");
    write_bytes(&inside, b"INSIDE");
    symlink(&inside, workdir.join(AGENTS_FILENAME)).expect("symlink inside");

    let entries = collect_agents_md(&workdir, Some(&stop));
    assert_eq!(contents(&entries), ["INSIDE"]);
    assert_eq!(
        entries[0].0.file_name().and_then(|name| name.to_str()),
        Some(AGENTS_FILENAME)
    );
    assert!(
        entries[0]
            .0
            .ends_with(Path::new("work").join(AGENTS_FILENAME))
    );
}
