//! Parse a decomposition response and order its subtasks.
//!
//! [`parse_decomposition`] reads one JSON object from a bare document, a
//! markdown fence, or prose that contains an object with `should_decompose`.
//! [`DecompositionPlan::execution_order`] turns the kept subtasks into waves.
//! [`build_merge_prompt`] asks a later model to combine those results.
//!
//! This module does not call a model. [`crate::route_task`], the CLI, and the
//! daemon do not call it. `vyane-workflow` can compile a checked
//! [`DecompositionPlan`] into a workflow plan.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::Deserialize;
use serde::Serialize;
use serde_json::{Map, Value};

use crate::dag::{CycleMode, UnknownDependencyMode, topological_layers};

/// Instructions for a planner that may split one task into subtasks.
pub const DECOMPOSE_SYSTEM_PROMPT: &str = r#"You are a task decomposition planner for a multi-model AI system.
Analyze the given task and decide whether to decompose it into subtasks.

Available providers and their strengths:
- codex: code generation, algorithms, debugging, refactoring
- gemini: research, design, documentation, multimodal
- claude: architecture, reasoning, analysis, review
- aliyun: code review, alternative perspective (Chinese models)
- ollama: local models, privacy-sensitive tasks

Rules:
1. Only decompose if the task has 2+ genuinely distinct concerns
2. If the task is simple or focused, return a single subtask
3. Maximize parallelism — minimize dependencies between subtasks
4. Each subtask should be self-contained enough for one model to handle

Return ONLY a JSON object with this schema:
{
  "should_decompose": true/false,
  "subtasks": [
    {
      "name": "short_identifier",
      "task": "full subtask description with all needed context",
      "provider": "best_provider_name",
      "depends_on": []
    }
  ]
}"#;

fn default_provider() -> String {
    "auto".to_string()
}

/// One piece of a decomposition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Subtask {
    /// Short id used by `depends_on`.
    pub name: String,
    /// Full instructions for the model that runs this piece.
    pub task: String,
    /// Provider id. Omitted JSON uses `auto`.
    #[serde(default = "default_provider")]
    pub provider: String,
    /// Names that must finish before this subtask. Omitted JSON is empty.
    #[serde(default)]
    pub depends_on: Vec<String>,
}

impl Subtask {
    /// A subtask whose provider is `auto` and whose dependency list is empty.
    pub fn new(name: impl Into<String>, task: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            task: task.into(),
            provider: default_provider(),
            depends_on: Vec::new(),
        }
    }
}

/// A planner response reduced to subtasks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecompositionPlan {
    /// Whether the caller should run the subtasks as a decomposition.
    pub should_decompose: bool,
    /// Subtasks that had a non-empty name and task. Order is the response order.
    pub subtasks: Vec<Subtask>,
    /// The response text passed to [`parse_decomposition`], unchanged.
    #[serde(default)]
    pub raw_response: String,
}

impl DecompositionPlan {
    /// True when every subtask has an empty dependency list.
    ///
    /// An empty plan is parallel: there is no dependency to wait for.
    pub fn is_parallel(&self) -> bool {
        self.subtasks
            .iter()
            .all(|subtask| subtask.depends_on.is_empty())
    }

    /// Group subtasks into waves. A later wave waits for the earlier ones.
    ///
    /// Unique names use [`topological_layers`] with a missing dependency left
    /// blocked and a cycle emitted as the final wave, without sorting inside a
    /// wave. Duplicate names keep every subtask and use the same blocked-until-fallback
    /// rule, still in input order.
    pub fn execution_order(&self) -> Vec<Vec<Subtask>> {
        if self.subtasks.is_empty() {
            return Vec::new();
        }
        if names_are_unique(&self.subtasks) {
            return execution_order_unique(self);
        }
        execution_order_with_duplicate_names(self)
    }
}

fn names_are_unique(subtasks: &[Subtask]) -> bool {
    let mut seen = HashSet::with_capacity(subtasks.len());
    subtasks
        .iter()
        .all(|subtask| seen.insert(subtask.name.as_str()))
}

fn execution_order_unique(plan: &DecompositionPlan) -> Vec<Vec<Subtask>> {
    let mut deps: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut by_name: HashMap<String, Subtask> = HashMap::with_capacity(plan.subtasks.len());
    let mut names = Vec::with_capacity(plan.subtasks.len());
    for subtask in &plan.subtasks {
        names.push(subtask.name.clone());
        deps.insert(subtask.name.clone(), subtask.depends_on.clone());
        by_name.insert(subtask.name.clone(), subtask.clone());
    }

    let Ok(layers) = topological_layers(
        names,
        &deps,
        UnknownDependencyMode::Block,
        CycleMode::Remaining,
        false,
    ) else {
        return vec![plan.subtasks.clone()];
    };

    layers
        .into_iter()
        .map(|wave| {
            wave.into_iter()
                .filter_map(|name| by_name.get(&name).cloned())
                .collect()
        })
        .collect()
}

fn execution_order_with_duplicate_names(plan: &DecompositionPlan) -> Vec<Vec<Subtask>> {
    let mut completed = HashSet::new();
    let mut remaining = plan.subtasks.clone();
    let mut waves = Vec::new();

    while !remaining.is_empty() {
        let mut wave = Vec::new();
        let mut next_remaining = Vec::new();
        for subtask in remaining {
            let ready = subtask
                .depends_on
                .iter()
                .all(|dependency| completed.contains(dependency));
            if ready {
                wave.push(subtask);
            } else {
                next_remaining.push(subtask);
            }
        }
        if wave.is_empty() {
            wave = next_remaining;
            next_remaining = Vec::new();
        }
        for subtask in &wave {
            completed.insert(subtask.name.clone());
        }
        waves.push(wave);
        remaining = next_remaining;
    }

    waves
}

/// Read a decomposition plan from a model response.
///
/// A document that starts with `{` is parsed as one JSON value. Otherwise the
/// first fenced object is used. An invalid fenced object does not fall through
/// to a later object. Prose is scanned at each `{` for one JSON object that
/// contains `should_decompose`. `{` is ASCII, so those indexes stay on a
/// character boundary.
///
/// Fewer than two kept subtasks forces `should_decompose` to false.
pub fn parse_decomposition(response: &str) -> DecompositionPlan {
    let Some(map) = extract_json(response) else {
        return empty_plan(response);
    };
    plan_from_object(map, response)
}

/// Join the original task and each subtask result into one merge prompt.
///
/// Iteration order is preserved. Map callers that sort their keys, such as
/// [`BTreeMap`](std::collections::BTreeMap), therefore show results in key order.
pub fn build_merge_prompt<I, K, V>(original_task: &str, subtask_results: I) -> String
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    // Parts already carry their own trailing newline, and the instructions
    // part starts with a newline. Joining on `\n` is what produces the blank
    // lines between sections.
    let mut parts = vec![
        "The following task was decomposed into subtasks and each was handled \
         by a specialized AI model. Synthesize the results into a single, \
         cohesive response.\n"
            .to_string(),
        format!("## Original Task\n{original_task}\n"),
        "## Subtask Results\n".to_string(),
    ];
    for (name, result) in subtask_results {
        parts.push(format!("### {}\n{}\n", as_text(&name), as_text(&result)));
    }
    parts.push(
        "\n## Instructions\n\
         Combine the above results into a unified response. \
         Resolve any contradictions, remove redundancy, and ensure completeness."
            .to_string(),
    );
    parts.join("\n")
}

fn as_text(value: &impl AsRef<str>) -> &str {
    value.as_ref()
}

fn empty_plan(response: &str) -> DecompositionPlan {
    DecompositionPlan {
        should_decompose: false,
        subtasks: Vec::new(),
        raw_response: response.to_string(),
    }
}

fn plan_from_object(map: Map<String, Value>, response: &str) -> DecompositionPlan {
    let mut should_decompose = map
        .get("should_decompose")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let subtasks = subtasks_from(&map);
    if subtasks.len() <= 1 {
        should_decompose = false;
    }
    DecompositionPlan {
        should_decompose,
        subtasks,
        raw_response: response.to_string(),
    }
}

fn subtasks_from(map: &Map<String, Value>) -> Vec<Subtask> {
    let Some(raw_subtasks) = map.get("subtasks").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut subtasks = Vec::new();
    for entry in raw_subtasks {
        let Value::Object(entry) = entry else {
            continue;
        };
        let Some(name) = entry.get("name").and_then(Value::as_str) else {
            continue;
        };
        if name.is_empty() {
            continue;
        }
        let Some(task) = entry.get("task").and_then(Value::as_str) else {
            continue;
        };
        if task.is_empty() {
            continue;
        }
        let provider = entry
            .get("provider")
            .and_then(Value::as_str)
            .unwrap_or("auto")
            .to_string();
        let depends_on = match entry.get("depends_on") {
            Some(Value::Array(items)) => items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            _ => Vec::new(),
        };
        subtasks.push(Subtask {
            name: name.to_string(),
            task: task.to_string(),
            provider,
            depends_on,
        });
    }
    subtasks
}

enum FenceParse {
    Object(Map<String, Value>),
    Invalid,
    None,
}

fn extract_json(response: &str) -> Option<Map<String, Value>> {
    let trimmed = response.trim();
    if trimmed.starts_with('{') {
        return match serde_json::from_str::<Value>(trimmed) {
            Ok(Value::Object(map)) => Some(map),
            _ => None,
        };
    }
    match fenced_object(trimmed) {
        FenceParse::Object(map) => return Some(map),
        FenceParse::Invalid => return None,
        FenceParse::None => {}
    }
    inline_object(trimmed)
}

fn fenced_object(text: &str) -> FenceParse {
    let mut from = 0;
    while let Some(relative) = text[from..].find("```") {
        let open = from + relative;
        let after_open = open + 3;
        let mut rest = &text[after_open..];
        if let Some(after_tag) = rest.strip_prefix("json") {
            let boundary_ok = after_tag.is_empty()
                || after_tag.starts_with(|character: char| character.is_whitespace())
                || after_tag.starts_with('{')
                || after_tag.starts_with("```");
            if boundary_ok {
                rest = after_tag;
            }
        }
        if let Some(close_relative) = rest.find("```") {
            let body = rest[..close_relative].trim();
            if body.starts_with('{') && body.ends_with('}') {
                return match serde_json::from_str::<Value>(body) {
                    Ok(Value::Object(map)) => FenceParse::Object(map),
                    _ => FenceParse::Invalid,
                };
            }
        }
        // The fence marker is ASCII, so moving one byte stays on a char boundary.
        from = open + 1;
    }
    FenceParse::None
}

fn inline_object(text: &str) -> Option<Map<String, Value>> {
    let mut offset = 0;
    while let Some(relative) = text[offset..].find('{') {
        // `{` is ASCII 0x7B, so `start` and `start + 1` are char boundaries.
        let start = offset + relative;
        let mut deserializer = serde_json::Deserializer::from_str(&text[start..]);
        if let Ok(Value::Object(map)) = Value::deserialize(&mut deserializer)
            && map.contains_key("should_decompose")
        {
            return Some(map);
        }
        offset = start + 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{
        DECOMPOSE_SYSTEM_PROMPT, DecompositionPlan, Subtask, build_merge_prompt,
        parse_decomposition,
    };
    use std::collections::BTreeMap;

    fn sub(name: &str, task: &str, deps: &[&str]) -> Subtask {
        Subtask {
            depends_on: deps.iter().map(|dep| (*dep).to_string()).collect(),
            ..Subtask::new(name, task)
        }
    }

    fn wave_names(waves: &[Vec<Subtask>]) -> Vec<Vec<String>> {
        waves
            .iter()
            .map(|wave| wave.iter().map(|subtask| subtask.name.clone()).collect())
            .collect()
    }

    #[test]
    fn system_prompt_matches_the_planner_text() {
        assert_eq!(DECOMPOSE_SYSTEM_PROMPT.len(), 1010);
        assert_eq!(DECOMPOSE_SYSTEM_PROMPT.chars().count(), 1008);
        assert!(
            DECOMPOSE_SYSTEM_PROMPT
                .starts_with("You are a task decomposition planner for a multi-model AI system.\n")
        );
        assert!(
            DECOMPOSE_SYSTEM_PROMPT
                .contains("Maximize parallelism \u{2014} minimize dependencies between subtasks\n")
        );
        assert!(DECOMPOSE_SYSTEM_PROMPT.ends_with("\"depends_on\": []\n    }\n  ]\n}"));
        assert!(!DECOMPOSE_SYSTEM_PROMPT.ends_with('\n'));
    }

    #[test]
    fn parses_plain_fenced_and_inline_objects() {
        let plain = r#"{"should_decompose": true, "subtasks": [
            {"name": "backend", "task": "Implement REST API endpoints", "provider": "codex", "depends_on": []},
            {"name": "frontend", "task": "Create React UI components", "provider": "gemini"},
            {"name": "review", "task": "Review the implementation", "provider": "claude", "depends_on": ["backend", "frontend"]}
        ]}"#;
        let plan = parse_decomposition(plain);
        assert!(plan.should_decompose);
        assert_eq!(plan.subtasks[0].provider, "codex");
        assert_eq!(plan.subtasks[1].provider, "gemini");
        assert!(plan.subtasks[1].depends_on.is_empty());
        assert_eq!(
            plan.subtasks[2].depends_on,
            vec!["backend".to_string(), "frontend".to_string()]
        );
        assert_eq!(plan.raw_response, plain);

        let fenced = "Here's the decomposition plan:\n```json\n{\"should_decompose\": true, \"subtasks\": [{\"name\": \"analysis\", \"task\": \"Analyze code\", \"provider\": \"claude\"}, {\"name\": \"fix\", \"task\": \"Fix bugs\", \"provider\": \"codex\"}]}\n```\n";
        let plan = parse_decomposition(fenced);
        assert!(plan.should_decompose);
        assert_eq!(plan.subtasks.len(), 2);
        assert_eq!(plan.raw_response, fenced);

        let bare = "note\n```\n{\"should_decompose\": true, \"subtasks\": [{\"name\": \"a\", \"task\": \"A\"}, {\"name\": \"b\", \"task\": \"B\"}]}\n```\n";
        assert!(parse_decomposition(bare).should_decompose);

        let flat = "结论：{\"should_decompose\": false}。";
        let plan = parse_decomposition(flat);
        assert!(!plan.should_decompose);
        assert!(plan.subtasks.is_empty());
        assert_eq!(plan.raw_response, flat);

        let nested = serde_json::json!({
            "should_decompose": true,
            "subtasks": [
                {"name": "甲", "task": "分析方案", "provider": "claude"},
                {"name": "乙", "task": "实现接口", "depends_on": ["甲"]}
            ]
        });
        let response = format!("\u{feff}前文说明 😀 {nested} 结束");
        let plan = parse_decomposition(&response);
        assert!(plan.should_decompose);
        assert_eq!(plan.subtasks[0].name, "甲");
        assert_eq!(plan.subtasks[1].depends_on, vec!["甲".to_string()]);
        assert_eq!(plan.subtasks[1].provider, "auto");
        assert_eq!(plan.raw_response, response);
    }

    #[test]
    fn drops_bad_entries_and_rejects_unusable_documents() {
        for response in [
            "{not json",
            "This is not JSON at all",
            "",
            "  \n",
            "[]",
            "\"str\"",
            "\u{feff}你好😀",
            "😀{not",
        ] {
            let plan = parse_decomposition(response);
            assert!(!plan.should_decompose);
            assert!(plan.subtasks.is_empty());
            assert_eq!(plan.raw_response, response);
        }

        let response = r#"{"should_decompose": true, "subtasks": "nope"}"#;
        assert!(parse_decomposition(response).subtasks.is_empty());

        let response = r#"{"should_decompose": true, "subtasks": [1, {"name": "a", "task": "A"}, {"name": "", "task": "skip"}, {"task": "no name"}, {"name": "no_task"}, {"name": "b", "task": "B", "provider": 7, "depends_on": ["a", 1, null]}]}"#;
        let plan = parse_decomposition(response);
        assert!(plan.should_decompose);
        assert_eq!(plan.subtasks.len(), 2);
        assert_eq!(plan.subtasks[1].provider, "auto");
        assert_eq!(plan.subtasks[1].depends_on, vec!["a".to_string()]);

        let response = r#"{"should_decompose": true, "subtasks": [{"name": "only_one", "task": "Simple task", "provider": "codex"}]}"#;
        assert!(!parse_decomposition(response).should_decompose);

        let bad_fence = "```json\n{ not valid }\n```\n{\"should_decompose\": true, \"subtasks\": [{\"name\": \"a\", \"task\": \"A\"}, {\"name\": \"b\", \"task\": \"B\"}]}";
        assert!(parse_decomposition(bad_fence).subtasks.is_empty());
    }

    #[test]
    fn execution_order_covers_parallel_cycles_and_duplicate_names() {
        let empty = DecompositionPlan {
            should_decompose: false,
            subtasks: Vec::new(),
            raw_response: String::new(),
        };
        assert!(empty.is_parallel());
        assert!(empty.execution_order().is_empty());

        let parallel = DecompositionPlan {
            should_decompose: true,
            subtasks: vec![sub("c", "C", &[]), sub("a", "A", &[]), sub("b", "B", &[])],
            raw_response: String::new(),
        };
        assert!(parallel.is_parallel());
        assert_eq!(
            wave_names(&parallel.execution_order()),
            vec![vec!["c", "a", "b"]]
        );

        let sequential = DecompositionPlan {
            should_decompose: true,
            subtasks: vec![
                sub("a", "A", &[]),
                sub("b", "B", &["a"]),
                sub("c", "C", &["b"]),
                sub("d", "D", &["c"]),
            ],
            raw_response: String::new(),
        };
        assert!(!sequential.is_parallel());
        assert_eq!(
            wave_names(&sequential.execution_order()),
            vec![vec!["a"], vec!["b"], vec!["c"], vec!["d"]],
        );

        let diamond = DecompositionPlan {
            should_decompose: true,
            subtasks: vec![
                sub("a", "A", &[]),
                sub("c", "C", &["a"]),
                sub("b", "B", &["a"]),
                sub("d", "D", &["b", "c"]),
            ],
            raw_response: String::new(),
        };
        assert_eq!(
            wave_names(&diamond.execution_order()),
            vec![vec!["a"], vec!["c", "b"], vec!["d"]],
        );

        let cycle = DecompositionPlan {
            should_decompose: true,
            subtasks: vec![sub("a", "A", &["b"]), sub("b", "B", &["a"])],
            raw_response: String::new(),
        };
        assert_eq!(wave_names(&cycle.execution_order()), vec![vec!["a", "b"]]);

        let blocked = DecompositionPlan {
            should_decompose: true,
            subtasks: vec![
                sub("ready", "Ready", &[]),
                sub("blocked", "Blocked", &["missing"]),
            ],
            raw_response: String::new(),
        };
        assert_eq!(
            wave_names(&blocked.execution_order()),
            vec![vec!["ready"], vec!["blocked"]],
        );

        let duplicates = DecompositionPlan {
            should_decompose: true,
            subtasks: vec![
                sub("same", "First", &[]),
                sub("same", "Second", &["missing"]),
                sub("same", "Third", &[]),
            ],
            raw_response: String::new(),
        };
        let waves = duplicates.execution_order();
        assert_eq!(
            waves
                .iter()
                .map(|wave| {
                    wave.iter()
                        .map(|subtask| subtask.task.as_str())
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
            vec![vec!["First", "Third"], vec!["Second"]],
        );
    }

    #[test]
    fn merge_prompt_preserves_iteration_order_and_blank_lines() {
        let expected = "The following task was decomposed into subtasks and each was handled by a specialized AI model. Synthesize the results into a single, cohesive response.\n\n## Original Task\nBuild a web app\n\n## Subtask Results\n\n### backend\nREST API code here\n\n### frontend\nReact components here\n\n\n## Instructions\nCombine the above results into a unified response. Resolve any contradictions, remove redundancy, and ensure completeness.";
        let ordered = [
            ("backend", "REST API code here"),
            ("frontend", "React components here"),
        ];
        assert_eq!(build_merge_prompt("Build a web app", ordered), expected);

        let mut sorted = BTreeMap::new();
        sorted.insert("frontend".to_string(), "React components here".to_string());
        sorted.insert("backend".to_string(), "REST API code here".to_string());
        assert_eq!(build_merge_prompt("Build a web app", &sorted), expected);

        let empty = build_merge_prompt("T", std::iter::empty::<(&str, &str)>());
        assert_eq!(empty.len(), 333);
        assert!(empty.contains("## Original Task\nT\n\n## Subtask Results\n\n\n## Instructions\n"));
    }
}
