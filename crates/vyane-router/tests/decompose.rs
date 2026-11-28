//! Public behavior of the unwired dependency-wave planner.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::error::Error;

use vyane_router::dag::{self, CycleMode, DagError, UnknownDependencyMode};
use vyane_router::decompose::{self, DECOMPOSE_SYSTEM_PROMPT, DecompositionPlan, Subtask};
use vyane_router::{build_merge_prompt, parse_decomposition, topological_layers};

fn deps(edges: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
    edges
        .iter()
        .map(|(id, dependencies)| {
            (
                (*id).to_string(),
                dependencies.iter().map(|dep| (*dep).to_string()).collect(),
            )
        })
        .collect()
}

fn wave(
    ids: &[&str],
    edges: &[(&str, &[&str])],
    unknown_mode: UnknownDependencyMode,
    cycle_mode: CycleMode,
    sort_layers: bool,
) -> Result<Vec<Vec<String>>, DagError> {
    topological_layers(ids, &deps(edges), unknown_mode, cycle_mode, sort_layers)
}

fn names(layers: &[&[&str]]) -> Vec<Vec<String>> {
    layers
        .iter()
        .map(|layer| layer.iter().map(|id| (*id).to_string()).collect())
        .collect()
}

fn sub(name: &str, task: &str, dependencies: &[&str]) -> Subtask {
    Subtask {
        depends_on: dependencies.iter().map(|dep| (*dep).to_string()).collect(),
        ..Subtask::new(name, task)
    }
}

fn plan(subtasks: Vec<Subtask>) -> DecompositionPlan {
    DecompositionPlan {
        should_decompose: true,
        subtasks,
        raw_response: String::new(),
    }
}

fn wave_names(waves: &[Vec<Subtask>]) -> Vec<Vec<String>> {
    waves
        .iter()
        .map(|wave| wave.iter().map(|subtask| subtask.name.clone()).collect())
        .collect()
}

#[test]
fn unknown_and_cycle_modes() {
    let blocked = &[("ready", &[][..]), ("blocked", &["missing"][..])];
    assert_eq!(
        wave(
            &["ready", "blocked"],
            blocked,
            UnknownDependencyMode::Block,
            CycleMode::Error,
            false,
        ),
        Err(DagError::Cycle {
            remaining: vec!["blocked".to_string()],
        }),
    );
    assert_eq!(
        wave(
            &["b", "a"],
            &[("a", &["missing"][..]), ("b", &["missing"][..])],
            UnknownDependencyMode::Block,
            CycleMode::Error,
            true,
        ),
        Err(DagError::Cycle {
            remaining: vec!["a".to_string(), "b".to_string()],
        }),
    );
    assert_eq!(
        wave(
            &["blocked", "ready"],
            blocked,
            UnknownDependencyMode::Block,
            CycleMode::Remaining,
            false,
        ),
        Ok(names(&[&["ready"], &["blocked"]])),
    );
    assert_eq!(
        wave(
            &["a", "b", "c"],
            &[("b", &["a", "outside"][..]), ("c", &["b"][..]),],
            UnknownDependencyMode::Ignore,
            CycleMode::Error,
            true,
        ),
        Ok(names(&[&["a"], &["b"], &["c"]])),
    );
    assert_eq!(
        wave(
            &["known", "n"],
            &[("n", &["known", "missing"][..])],
            UnknownDependencyMode::Error,
            CycleMode::Remaining,
            false,
        ),
        Err(DagError::UnknownDependency {
            node: "n".to_string(),
            dependency: "missing".to_string(),
        }),
    );
}

#[test]
fn duplicates_self_loops_and_longer_cycles() {
    assert_eq!(
        wave(
            &["a", "b", "a"],
            &[],
            UnknownDependencyMode::Ignore,
            CycleMode::Remaining,
            false,
        ),
        Err(DagError::DuplicateNode("a".to_string())),
    );
    let duplicate = DagError::DuplicateNode("a".to_string());
    assert!(duplicate.to_string().contains("a"));
    let reported: &dyn Error = &duplicate;
    assert_eq!(reported.to_string(), duplicate.to_string());

    assert_eq!(
        wave(
            &["a"],
            &[("a", &["a"][..])],
            UnknownDependencyMode::Error,
            CycleMode::Error,
            true,
        ),
        Err(DagError::Cycle {
            remaining: vec!["a".to_string()],
        }),
    );
    assert_eq!(
        wave(
            &["b", "a"],
            &[("a", &["b"][..]), ("b", &["a"][..])],
            UnknownDependencyMode::Error,
            CycleMode::Error,
            false,
        ),
        Err(DagError::Cycle {
            remaining: vec!["a".to_string(), "b".to_string()],
        }),
    );
    assert_eq!(
        wave(
            &["c", "a", "b"],
            &[("a", &["c"][..]), ("b", &["a"][..]), ("c", &["b"][..]),],
            UnknownDependencyMode::Block,
            CycleMode::Error,
            true,
        ),
        Err(DagError::Cycle {
            remaining: vec!["a".to_string(), "b".to_string(), "c".to_string()],
        }),
    );
    assert_eq!(
        wave(
            &["a", "b"],
            &[("b", &["a", "a"][..])],
            UnknownDependencyMode::Error,
            CycleMode::Error,
            false,
        ),
        Ok(names(&[&["a"], &["b"]])),
    );
}

#[test]
fn empty_pipeline_star_diamond_and_mesh() {
    let empty: BTreeMap<String, Vec<String>> = BTreeMap::new();
    assert_eq!(
        topological_layers(
            Vec::<String>::new(),
            &empty,
            UnknownDependencyMode::Error,
            CycleMode::Error,
            true,
        ),
        Ok(Vec::new()),
    );
    assert_eq!(
        wave(
            &["solo"],
            &[],
            UnknownDependencyMode::Error,
            CycleMode::Error,
            false,
        ),
        Ok(names(&[&["solo"]])),
    );
    assert_eq!(
        wave(
            &["a", "b", "c", "d"],
            &[("b", &["a"][..]), ("c", &["b"][..]), ("d", &["c"][..]),],
            UnknownDependencyMode::Error,
            CycleMode::Error,
            true,
        ),
        Ok(names(&[&["a"], &["b"], &["c"], &["d"]])),
    );

    let star = &[
        ("L3", &["center"][..]),
        ("L1", &["center"][..]),
        ("L2", &["center"][..]),
    ];
    assert_eq!(
        wave(
            &["center", "L3", "L1", "L2"],
            star,
            UnknownDependencyMode::Error,
            CycleMode::Error,
            false,
        ),
        Ok(names(&[&["center"], &["L3", "L1", "L2"]])),
    );
    assert_eq!(
        wave(
            &["center", "L3", "L1", "L2"],
            star,
            UnknownDependencyMode::Error,
            CycleMode::Error,
            true,
        ),
        Ok(names(&[&["center"], &["L1", "L2", "L3"]])),
    );

    assert_eq!(
        wave(
            &["a", "c", "b", "d"],
            &[("c", &["a"][..]), ("b", &["a"][..]), ("d", &["b", "c"][..]),],
            UnknownDependencyMode::Error,
            CycleMode::Error,
            false,
        ),
        Ok(names(&[&["a"], &["c", "b"], &["d"]])),
    );
    assert_eq!(
        wave(
            &["b", "a", "d", "c"],
            &[("c", &["a", "b"][..]), ("d", &["c"][..])],
            UnknownDependencyMode::Ignore,
            CycleMode::Remaining,
            false,
        ),
        Ok(names(&[&["b", "a"], &["c"], &["d"]])),
    );
    assert_eq!(
        wave(
            &["b", "a", "d", "c"],
            &[("c", &["a", "b"][..]), ("d", &["c"][..])],
            UnknownDependencyMode::Ignore,
            CycleMode::Remaining,
            true,
        ),
        Ok(names(&[&["a", "b"], &["c"], &["d"]])),
    );
}

#[test]
fn sort_layers_and_collection_shapes() {
    assert_eq!(
        wave(
            &["b", "a", "c"],
            &[],
            UnknownDependencyMode::Error,
            CycleMode::Error,
            false,
        ),
        Ok(names(&[&["b", "a", "c"]])),
    );
    assert_eq!(
        wave(
            &["b", "a", "c"],
            &[],
            UnknownDependencyMode::Error,
            CycleMode::Error,
            true,
        ),
        Ok(names(&[&["a", "b", "c"]])),
    );
    assert_eq!(
        wave(
            &["b", "a"],
            &[("a", &["b"][..]), ("b", &["a"][..])],
            UnknownDependencyMode::Error,
            CycleMode::Remaining,
            false,
        ),
        Ok(names(&[&["b", "a"]])),
    );
    assert_eq!(
        wave(
            &["b", "a"],
            &[("a", &["b"][..]), ("b", &["a"][..])],
            UnknownDependencyMode::Error,
            CycleMode::Remaining,
            true,
        ),
        Ok(names(&[&["a", "b"]])),
    );

    let ids = ["a".to_string(), "b".to_string()];
    let mut owned: BTreeMap<String, Vec<&str>> = BTreeMap::new();
    owned.insert("b".to_string(), vec!["a"]);
    assert_eq!(
        dag::topological_layers(
            ids.iter(),
            &owned,
            UnknownDependencyMode::Error,
            CycleMode::Error,
            false,
        ),
        Ok(names(&[&["a"], &["b"]])),
    );

    let slice: &[&str] = &["b", "a"];
    let none: &[&str] = &[];
    let repeated: &[&str] = &["a", "a"];
    let mut borrowed: BTreeMap<String, &[&str]> = BTreeMap::new();
    borrowed.insert("a".to_string(), none);
    borrowed.insert("b".to_string(), repeated);
    assert_eq!(
        topological_layers(
            slice,
            &borrowed,
            UnknownDependencyMode::Block,
            CycleMode::Error,
            true,
        ),
        Ok(names(&[&["a"], &["b"]])),
    );
}

#[test]
fn parse_decomposition_accepts_objects_fences_and_prose() {
    let plain = "  {\"should_decompose\": false, \"subtasks\": [{\"name\": \"single\", \"task\": \"Do the thing\"}]}  ";
    let plan = parse_decomposition(plain);
    assert!(!plan.should_decompose);
    assert_eq!(plan.subtasks[0].provider, "auto");
    assert!(plan.subtasks[0].depends_on.is_empty());
    assert_eq!(plan.raw_response, plain);

    let multi = serde_json::json!({
        "should_decompose": true,
        "subtasks": [
            {"name": "a", "task": "Task A"},
            {"name": "b", "task": "Task B", "provider": "codex", "depends_on": ["a"]}
        ]
    });
    let multi = multi.to_string();
    let parsed = parse_decomposition(&multi);
    assert!(parsed.should_decompose);
    assert_eq!(parsed.subtasks[0].provider, "auto");
    assert_eq!(parsed.subtasks[1].depends_on, vec!["a".to_string()]);
    assert_eq!(parsed.raw_response, multi);

    let fenced = format!("prose before\n```json\n{multi}\n```\nafter");
    assert!(parse_decomposition(&fenced).should_decompose);
    let bare = format!("```\r\n{multi}\r\n```");
    assert_eq!(parse_decomposition(&bare).subtasks.len(), 2);
    let one_line = format!("```json {multi} ```");
    assert!(parse_decomposition(&one_line).should_decompose);

    let flat = "前文 {\"should_decompose\": false, \"note\": \"keep\"} 后文";
    let flat_plan = parse_decomposition(flat);
    assert!(!flat_plan.should_decompose);
    assert!(flat_plan.subtasks.is_empty());
    assert_eq!(flat_plan.raw_response, flat);

    let nested = format!("\u{feff}😀分解 {multi} 完成");
    let nested_plan = parse_decomposition(&nested);
    assert!(nested_plan.should_decompose);
    assert_eq!(nested_plan.subtasks[0].name, "a");
    assert_eq!(nested_plan.raw_response, nested);

    let restored: Subtask = serde_json::from_str(r#"{"name":"a","task":"t"}"#).unwrap();
    assert_eq!(restored, Subtask::new("a", "t"));
    let restored_plan: DecompositionPlan =
        serde_json::from_str(r#"{"should_decompose":false,"subtasks":[]}"#).unwrap();
    assert_eq!(restored_plan.raw_response, "");
}

#[test]
fn parse_decomposition_drops_bad_input() {
    for response in [
        "",
        "   ",
        "This is not JSON at all",
        "{not json",
        "[]",
        "\"str\"",
        "\u{feff}你好",
        "😀{oops",
        r#"{"should_decompose": true, "subtasks": {"name": "a", "task": "A"}}"#,
    ] {
        let plan = parse_decomposition(response);
        assert!(!plan.should_decompose, "{response:?}");
        assert!(plan.subtasks.is_empty(), "{response:?}");
        assert_eq!(plan.raw_response, response);
    }

    let mixed = r#"{"should_decompose": true, "subtasks": [null, {"name": "", "task": "x"}, {"name": "good", "task": ""}, {"task": "missing name"}, {"name": "no_task"}, {"name": "kept", "task": "Valid", "provider": "codex"}, {"name": " ", "task": "spaced"}]}"#;
    let plan = parse_decomposition(mixed);
    assert_eq!(
        plan.subtasks
            .iter()
            .map(|subtask| subtask.name.as_str())
            .collect::<Vec<_>>(),
        vec!["kept", " "],
    );
    assert!(plan.should_decompose);
    assert_eq!(plan.raw_response, mixed);

    let only_one =
        r#"{"should_decompose": true, "subtasks": [{"name": "only_one", "task": "Simple task"}]}"#;
    assert!(!parse_decomposition(only_one).should_decompose);

    let bad_fence = "```json\n{ not valid }\n```\n{\"should_decompose\": true, \"subtasks\": [{\"name\": \"a\", \"task\": \"A\"}, {\"name\": \"b\", \"task\": \"B\"}]}";
    let plan = parse_decomposition(bad_fence);
    assert!(!plan.should_decompose);
    assert!(plan.subtasks.is_empty());
    assert_eq!(plan.raw_response, bad_fence);
}

#[test]
fn execution_order_waves() {
    let empty = DecompositionPlan {
        should_decompose: false,
        subtasks: Vec::new(),
        raw_response: String::new(),
    };
    assert!(empty.is_parallel());
    assert!(empty.execution_order().is_empty());

    let parallel = plan(vec![
        sub("a", "A", &[]),
        sub("b", "B", &[]),
        sub("c", "C", &[]),
    ]);
    assert!(parallel.is_parallel());
    assert_eq!(parallel.execution_order().len(), 1);
    assert_eq!(parallel.execution_order()[0].len(), 3);

    let sequential = plan(vec![
        sub("a", "A", &[]),
        sub("b", "B", &["a"]),
        sub("c", "C", &["b"]),
    ]);
    assert!(!sequential.is_parallel());
    assert_eq!(
        wave_names(&sequential.execution_order()),
        vec![vec!["a"], vec!["b"], vec!["c"]],
    );

    let mixed = plan(vec![
        sub("impl_be", "Backend", &[]),
        sub("impl_fe", "Frontend", &[]),
        sub("review", "Review", &["impl_be", "impl_fe"]),
    ]);
    let waves = mixed.execution_order();
    assert_eq!(waves.len(), 2);
    assert_eq!(waves[0].len(), 2);
    assert_eq!(waves[1][0].name, "review");

    let diamond = plan(vec![
        sub("a", "A", &[]),
        sub("c", "C", &["a"]),
        sub("b", "B", &["a"]),
        sub("d", "D", &["b", "c"]),
    ]);
    assert_eq!(
        wave_names(&diamond.execution_order()),
        vec![vec!["a"], vec!["c", "b"], vec!["d"]],
    );

    let mesh = plan(vec![
        sub("b", "B", &[]),
        sub("a", "A", &[]),
        sub("c", "C", &["a", "b"]),
        sub("d", "D", &["c"]),
    ]);
    assert_eq!(
        wave_names(&mesh.execution_order()),
        vec![vec!["b", "a"], vec!["c"], vec!["d"]],
    );

    let cycle = plan(vec![sub("a", "A", &["b"]), sub("b", "B", &["a"])]);
    assert_eq!(wave_names(&cycle.execution_order()), vec![vec!["a", "b"]]);

    let blocked = plan(vec![
        sub("ready", "Ready", &[]),
        sub("blocked", "Blocked", &["missing"]),
    ]);
    assert_eq!(
        wave_names(&blocked.execution_order()),
        vec![vec!["ready"], vec!["blocked"]],
    );

    let repeated = plan(vec![sub("a", "A", &[]), sub("b", "B", &["a", "a"])]);
    assert_eq!(
        wave_names(&repeated.execution_order()),
        vec![vec!["a"], vec!["b"]],
    );

    let first = sub("same", "First task", &[]);
    let second = sub("same", "Second task", &[]);
    let duplicates = plan(vec![first.clone(), second.clone()]);
    assert_eq!(duplicates.execution_order(), vec![vec![first, second]]);

    let named = plan(vec![
        sub("same", "First", &[]),
        sub("same", "Second", &["same"]),
    ]);
    assert_eq!(
        named
            .execution_order()
            .iter()
            .map(|wave| wave[0].task.clone())
            .collect::<Vec<_>>(),
        vec!["First".to_string(), "Second".to_string()],
    );

    let forced = plan(vec![
        sub("same", "First", &["other"]),
        sub("other", "Other", &["same"]),
    ]);
    assert_eq!(forced.execution_order().len(), 1);
    assert_eq!(forced.execution_order()[0].len(), 2);
}

#[test]
fn merge_prompt_matches_section_join() {
    let expected = "The following task was decomposed into subtasks and each was handled by a specialized AI model. Synthesize the results into a single, cohesive response.\n\n## Original Task\nBuild a web app\n\n## Subtask Results\n\n### backend\nREST API code here\n\n### frontend\nReact components here\n\n\n## Instructions\nCombine the above results into a unified response. Resolve any contradictions, remove redundancy, and ensure completeness.";
    assert_eq!(expected.len(), 415);

    let mut map = BTreeMap::new();
    map.insert("frontend".to_string(), "React components here".to_string());
    map.insert("backend".to_string(), "REST API code here".to_string());
    assert_eq!(build_merge_prompt("Build a web app", &map), expected);
    assert_eq!(build_merge_prompt("Build a web app", map), expected);

    let ordered = vec![
        ("zeta".to_string(), "last".to_string()),
        ("alpha".to_string(), "first".to_string()),
    ];
    let prompt = build_merge_prompt("T", ordered);
    let zeta = prompt.find("### zeta").unwrap();
    let alpha = prompt.find("### alpha").unwrap();
    assert!(zeta < alpha);

    let empty = decompose::build_merge_prompt("T", Vec::<(&str, &str)>::new());
    assert_eq!(empty.len(), 333);
    assert!(empty.contains("## Subtask Results\n\n\n## Instructions\n"));
    assert!(DECOMPOSE_SYSTEM_PROMPT.contains("\"should_decompose\": true/false"));
    assert!(DECOMPOSE_SYSTEM_PROMPT.contains("\u{2014}"));
    assert_eq!(DECOMPOSE_SYSTEM_PROMPT.len(), 1010);
    assert_eq!(DECOMPOSE_SYSTEM_PROMPT.chars().count(), 1008);
}
