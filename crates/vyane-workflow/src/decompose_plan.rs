//! Compile a checked decomposition into a workflow plan.
//!
//! [`workflow_plan_from_decomposition`] keeps every subtask, directed
//! dependency, and routing target. It asks [`topological_layers`] to reject a
//! duplicate id, an unknown dependency, or a cycle. The lenient
//! [`DecompositionPlan::execution_order`] helper is not used here.
//!
//! Subtask text is stored as a literal prompt. A `{{` in that text is escaped
//! so workflow rendering gives the model the original characters.
//!
//! The journal step schema stays compatible with journals that predate this
//! compiler. The routing target, direct dependencies, layer, and stable route
//! tuple are stored in one reserved journal variable,
//! [`DECOMPOSITION_JOURNAL_BINDING_KEY`]. The engine rewrites that variable
//! with the rest of the journal. A TOML workflow that never asks for the
//! binding does not gain the key.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use vyane_core::Sandbox;
use vyane_router::{
    ComplexitySignals, CycleMode, DagError, DecompositionPlan, RouteDecision, RoutePreferenceTable,
    Subtask, UnknownDependencyMode, route_task, topological_layers,
};

use crate::error::{WorkflowError, WorkflowResult};
use crate::journal::WorkflowJournal;
use crate::model::{OnError, StepTargets, Workflow, WorkflowRouteHints, WorkflowStep};
use crate::plan::{WORKFLOW_PLAN_MAX_STEP_ID_BYTES, WORKFLOW_PLAN_MAX_TARGET_BYTES, WorkflowPlan};
use crate::worktree::WorkflowIsolation;

const DECOMPOSITION_BINDING_SCHEMA_V1: u32 = 1;
const AUTOMATIC_PROVIDER: &str = "auto";

/// Journal variable that stores the decomposition binding as JSON.
///
/// Callers must not set this key. [`DecompositionWorkflow::bind_journal_vars`]
/// refuses when it is already present.
pub const DECOMPOSITION_JOURNAL_BINDING_KEY: &str = "vyane.workflow.decomposition.bindings";

/// Inputs for one checked compilation.
///
/// `max_concurrency` must be at least 1. A provider of `auto` is resolved with
/// [`route_task`]. Any other provider is the step target when it is available,
/// and preferences do not replace it.
pub struct DecompositionWorkflowRequest<'a> {
    pub name: &'a str,
    pub description: Option<&'a str>,
    pub max_concurrency: u32,
    pub on_error: OnError,
    pub decomposition: &'a DecompositionPlan,
    pub available_providers: &'a [String],
    pub preferences: Option<&'a RoutePreferenceTable>,
    pub signals: Option<&'a ComplexitySignals>,
    pub default_provider: &'a str,
}

impl<'a> DecompositionWorkflowRequest<'a> {
    /// A one-at-a-time plan with no preferences and abort-on-error steps.
    pub fn new(
        name: &'a str,
        decomposition: &'a DecompositionPlan,
        available_providers: &'a [String],
        default_provider: &'a str,
    ) -> Self {
        Self {
            name,
            description: None,
            max_concurrency: 1,
            on_error: OnError::Abort,
            decomposition,
            available_providers,
            preferences: None,
            signals: None,
            default_provider,
        }
    }
}

/// One compiled step's routing target and direct dependencies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecompositionStepBinding {
    pub id: String,
    pub target: String,
    pub needs: Vec<String>,
    pub layer: u32,
    /// Provider from the stable route tuple.
    pub provider: String,
    /// Model from the stable route tuple. Empty means the provider default.
    pub model: String,
    pub effort: String,
    pub tier: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DecompositionJournalBinding {
    schema_version: u32,
    steps: Vec<DecompositionStepBinding>,
}

/// A digest-bound plan plus the layer and route record written into a journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecompositionWorkflow {
    pub plan: WorkflowPlan,
    pub layers: Vec<Vec<String>>,
    pub bindings: Vec<DecompositionStepBinding>,
}

impl DecompositionWorkflow {
    /// Canonical JSON stored at [`DECOMPOSITION_JOURNAL_BINDING_KEY`].
    pub fn binding_json(&self) -> WorkflowResult<String> {
        let binding = DecompositionJournalBinding {
            schema_version: DECOMPOSITION_BINDING_SCHEMA_V1,
            steps: self.bindings.clone(),
        };
        serde_json::to_string(&binding).map_err(|_| {
            WorkflowError::validation(vec![
                "decomposition journal binding could not be encoded".into(),
            ])
        })
    }

    /// Insert the binding into `vars` for [`crate::WorkflowEngine::run_plan`].
    ///
    /// The key is reserved. An existing value is left unchanged and this
    /// returns an error.
    pub fn bind_journal_vars(&self, vars: &mut BTreeMap<String, String>) -> WorkflowResult<()> {
        if vars.contains_key(DECOMPOSITION_JOURNAL_BINDING_KEY) {
            return Err(WorkflowError::validation(vec![format!(
                "journal variable `{DECOMPOSITION_JOURNAL_BINDING_KEY}` is reserved"
            )]));
        }
        vars.insert(
            DECOMPOSITION_JOURNAL_BINDING_KEY.to_string(),
            self.binding_json()?,
        );
        Ok(())
    }
}

/// Read the binding written by [`DecompositionWorkflow::bind_journal_vars`].
pub fn decomposition_bindings_from_journal(
    journal: &WorkflowJournal,
) -> WorkflowResult<Vec<DecompositionStepBinding>> {
    let Some(raw) = journal.vars.get(DECOMPOSITION_JOURNAL_BINDING_KEY) else {
        return Err(WorkflowError::validation(vec![
            "decomposition journal binding is missing".into(),
        ]));
    };
    let binding: DecompositionJournalBinding = serde_json::from_str(raw).map_err(|_| {
        WorkflowError::validation(vec!["decomposition journal binding is invalid".into()])
    })?;
    if binding.schema_version != DECOMPOSITION_BINDING_SCHEMA_V1 {
        return Err(WorkflowError::validation(vec![
            "decomposition journal binding schema is unsupported".into(),
        ]));
    }
    Ok(binding.steps)
}

/// Compile `request` into a plan the workflow engine can run.
///
/// Steps keep the decomposition's order. `layers` is the fail-closed wave
/// list from [`topological_layers`] with input order preserved inside a wave.
/// A duplicate id, a repeated dependency, an unknown dependency, or a cycle
/// returns [`WorkflowError::Validation`] and does not produce a plan.
pub fn workflow_plan_from_decomposition(
    request: &DecompositionWorkflowRequest<'_>,
) -> WorkflowResult<DecompositionWorkflow> {
    let mut problems = Vec::new();
    if request.max_concurrency == 0 {
        problems.push("decomposition max_concurrency must be at least 1".into());
    }
    if request.decomposition.subtasks.is_empty() {
        problems.push("decomposition has no subtasks".into());
    }
    for (index, subtask) in request.decomposition.subtasks.iter().enumerate() {
        if bad_step_id(&subtask.name) {
            problems.push(format!(
                "decomposition step {} id is empty, too long, or contains a control character",
                step_label(index, &subtask.name)
            ));
        }
        if subtask.task.is_empty() {
            problems.push(format!(
                "decomposition step {} task is empty",
                step_label(index, &subtask.name)
            ));
        }
        if subtask.provider.is_empty()
            || subtask.provider.chars().any(char::is_control)
            || subtask.provider.len() > WORKFLOW_PLAN_MAX_TARGET_BYTES
        {
            problems.push(format!(
                "decomposition step {} provider is empty or invalid",
                step_label(index, &subtask.name)
            ));
        }
        let mut seen_needs = BTreeSet::new();
        for need in &subtask.depends_on {
            if bad_step_id(need) {
                problems.push(format!(
                    "decomposition step {} has an empty, too long, or control-character dependency",
                    step_label(index, &subtask.name)
                ));
                continue;
            }
            if !seen_needs.insert(need.as_str()) {
                problems.push(format!(
                    "decomposition step {} repeats dependency `{need}`",
                    step_label(index, &subtask.name)
                ));
            }
        }
    }
    if !problems.is_empty() {
        return Err(WorkflowError::validation(problems));
    }

    let mut names = Vec::with_capacity(request.decomposition.subtasks.len());
    let mut deps = BTreeMap::new();
    for subtask in &request.decomposition.subtasks {
        names.push(subtask.name.clone());
        deps.insert(subtask.name.clone(), subtask.depends_on.clone());
    }
    let layers = topological_layers(
        names,
        &deps,
        UnknownDependencyMode::Error,
        CycleMode::Error,
        false,
    )
    .map_err(|error| WorkflowError::validation(vec![dag_problem(&error)]))?;
    let mut layer_of = BTreeMap::new();
    for (index, wave) in layers.iter().enumerate() {
        let layer = u32::try_from(index).map_err(|_| {
            WorkflowError::validation(vec!["decomposition layer index exceeds u32".into()])
        })?;
        for name in wave {
            layer_of.insert(name.clone(), layer);
        }
    }

    let mut workflow_steps = Vec::with_capacity(request.decomposition.subtasks.len());
    let mut bindings = Vec::with_capacity(request.decomposition.subtasks.len());
    for (index, subtask) in request.decomposition.subtasks.iter().enumerate() {
        let (target, decision) = route_subtask(request, subtask)?;
        let Some(layer) = layer_of.get(&subtask.name).copied() else {
            return Err(WorkflowError::validation(vec![format!(
                "decomposition step {} is missing from its dependency layers",
                step_label(index, &subtask.name)
            )]));
        };
        let prompt = literal_prompt_template(&subtask.task);
        workflow_steps.push(WorkflowStep {
            index,
            id: subtask.name.clone(),
            needs: subtask.depends_on.clone(),
            targets: StepTargets::Single(target.clone()),
            prompt: Some(prompt.clone()),
            prompt_file: None,
            prompt_template: Some(prompt),
            system: None,
            workdir: None,
            sandbox: Sandbox::ReadOnly,
            isolation: WorkflowIsolation::None,
            isolation_base: None,
            timeout: None,
            on_error: request.on_error,
            route: WorkflowRouteHints::default(),
        });
        let (provider, model, effort, tier) = decision.as_tuple();
        bindings.push(DecompositionStepBinding {
            id: subtask.name.clone(),
            target,
            needs: subtask.depends_on.clone(),
            layer,
            provider: provider.to_string(),
            model: model.to_string(),
            effort: effort.to_string(),
            tier: tier.to_string(),
        });
    }

    let max_concurrency = usize::try_from(request.max_concurrency).map_err(|_| {
        WorkflowError::validation(vec!["decomposition max_concurrency exceeds usize".into()])
    })?;
    let workflow = Workflow {
        name: request.name.to_string(),
        description: request.description.map(str::to_string),
        max_concurrency,
        steps: workflow_steps,
        file_path: PathBuf::new(),
        legacy_file_sha256: None,
        file_sha256: String::new(),
    };
    let plan = workflow.compile_plan()?;
    Ok(DecompositionWorkflow {
        plan,
        layers,
        bindings,
    })
}

fn route_subtask(
    request: &DecompositionWorkflowRequest<'_>,
    subtask: &Subtask,
) -> WorkflowResult<(String, RouteDecision)> {
    if subtask.provider == AUTOMATIC_PROVIDER {
        let decision = route_task(
            &subtask.task,
            request.available_providers,
            request.signals,
            request.preferences,
            request.default_provider,
        );
        validate_resolved_target(&subtask.name, &decision)?;
        let target = decision.provider.clone();
        return Ok((target, decision));
    }

    let target = if request.available_providers.is_empty() {
        subtask.provider.clone()
    } else {
        match canonical_provider(&subtask.provider, request.available_providers) {
            Some(provider) => provider.to_string(),
            None => {
                return Err(WorkflowError::validation(vec![format!(
                    "decomposition step `{}` provider `{}` is not available",
                    subtask.name, subtask.provider
                )]));
            }
        }
    };
    let forced = vec![target.clone()];
    let decision = route_task(&subtask.task, &forced, request.signals, None, &target);
    validate_resolved_target(&subtask.name, &decision)?;
    if decision.provider != target {
        return Err(WorkflowError::validation(vec![format!(
            "decomposition step `{}` routing target did not match the selected provider",
            subtask.name
        )]));
    }
    Ok((target, decision))
}

fn validate_resolved_target(step_id: &str, decision: &RouteDecision) -> WorkflowResult<()> {
    if decision.provider.is_empty()
        || decision.provider.chars().any(char::is_control)
        || decision.provider.len() > WORKFLOW_PLAN_MAX_TARGET_BYTES
        || decision.model.chars().any(char::is_control)
        || decision.model.len() > WORKFLOW_PLAN_MAX_TARGET_BYTES
    {
        return Err(WorkflowError::validation(vec![format!(
            "decomposition step `{step_id}` resolved to an empty or invalid routing target"
        )]));
    }
    Ok(())
}

fn canonical_provider<'a>(provider: &str, available: &'a [String]) -> Option<&'a str> {
    available
        .iter()
        .find(|candidate| candidate.eq_ignore_ascii_case(provider))
        .map(String::as_str)
}

fn bad_step_id(value: &str) -> bool {
    value.trim().is_empty()
        || value.len() > WORKFLOW_PLAN_MAX_STEP_ID_BYTES
        || value.chars().any(char::is_control)
}

fn step_label(index: usize, name: &str) -> String {
    if bad_step_id(name) {
        format!("at index {index}")
    } else {
        format!("`{name}`")
    }
}

fn dag_problem(error: &DagError) -> String {
    match error {
        DagError::DuplicateNode(node) => format!("decomposition repeats step id `{node}`"),
        DagError::UnknownDependency { node, dependency } => {
            format!("decomposition step `{node}` depends on unknown step `{dependency}`")
        }
        DagError::Cycle { remaining } => format!(
            "decomposition dependency cycle: remaining steps {}",
            remaining.join(", ")
        ),
    }
}

/// Escape workflow placeholders so rendering returns `task` unchanged.
fn literal_prompt_template(task: &str) -> String {
    task.replace("{{", "{{{{")
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::{
        DECOMPOSITION_JOURNAL_BINDING_KEY, DecompositionWorkflowRequest,
        decomposition_bindings_from_journal, workflow_plan_from_decomposition,
    };
    use crate::error::WorkflowError;
    use crate::journal::WorkflowJournal;
    use crate::model::WorkflowRunStatus;
    use std::collections::BTreeMap;
    use vyane_router::{CycleMode, UnknownDependencyMode};
    use vyane_router::{
        RoutePreferenceTable, RouteTargetPreference, parse_decomposition, topological_layers,
    };

    fn providers(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    fn compile<'a>(
        response: &str,
        available: &'a [String],
        default_provider: &'a str,
    ) -> crate::WorkflowResult<super::DecompositionWorkflow> {
        let decomposition = parse_decomposition(response);
        let request = DecompositionWorkflowRequest::new(
            "decomp",
            &decomposition,
            available,
            default_provider,
        );
        workflow_plan_from_decomposition(&request)
    }

    fn problems(error: &WorkflowError) -> Vec<String> {
        match error {
            WorkflowError::Validation(report) => report.problems.clone(),
            other => panic!("expected validation, got {other:?}"),
        }
    }

    #[test]
    fn diamond_keeps_input_order_targets_needs_and_is_deterministic() {
        let response = r#"{"should_decompose": true, "subtasks": [
            {"name": "a", "task": "root", "provider": "codex", "depends_on": []},
            {"name": "c", "task": "right {{brace}}", "provider": "gemini", "depends_on": ["a"]},
            {"name": "b", "task": "left", "provider": "Codex", "depends_on": ["a"]},
            {"name": "d", "task": "join", "provider": "claude", "depends_on": ["b", "c"]}
        ]}"#;
        let available = providers(&["codex", "gemini", "claude"]);
        let first = compile(response, &available, "codex").unwrap();
        let second = compile(response, &available, "codex").unwrap();
        assert_eq!(first, second);
        assert_eq!(
            first.layers,
            vec![
                vec!["a".to_string()],
                vec!["c".to_string(), "b".to_string()],
                vec!["d".to_string()],
            ]
        );
        assert_eq!(
            first
                .plan
                .steps
                .iter()
                .map(|step| (
                    step.id.as_str(),
                    step.needs.clone(),
                    step.targets.target_names()
                ))
                .collect::<Vec<_>>(),
            vec![
                ("a", vec![], vec!["codex"]),
                ("c", vec!["a".to_string()], vec!["gemini"]),
                ("b", vec!["a".to_string()], vec!["codex"]),
                ("d", vec!["b".to_string(), "c".to_string()], vec!["claude"]),
            ]
        );
        assert_eq!(first.plan.steps[1].prompt_template, "right {{{{brace}}");
        assert_eq!(first.bindings[1].layer, 1);
        assert_eq!(first.bindings[2].provider, "codex");
        assert!(first.plan.steps.iter().all(|step| step.route.is_empty()));
        assert_eq!(first.plan.plan_sha256.len(), 64);

        let mut vars = BTreeMap::new();
        first.bind_journal_vars(&mut vars).unwrap();
        let mut journal =
            WorkflowJournal::new_with_plan(crate::WorkflowRunId::generate(), &first.plan, vars);
        journal.status = WorkflowRunStatus::Completed;
        assert_eq!(
            decomposition_bindings_from_journal(&journal).unwrap(),
            first.bindings
        );
        assert!(journal.vars.contains_key(DECOMPOSITION_JOURNAL_BINDING_KEY));
    }

    #[test]
    fn automatic_provider_follows_preference_and_explicit_provider_wins() {
        let mut preferences = RoutePreferenceTable::default();
        preferences.tag_preferences.insert(
            "frontend".into(),
            RouteTargetPreference {
                provider: "gemini".into(),
                model: "gem-pro".into(),
                effort: "high".into(),
                ..RouteTargetPreference::default()
            },
        );
        let response = r#"{"should_decompose": true, "subtasks": [
            {"name": "ui", "task": "Create the react page", "provider": "auto"},
            {"name": "api", "task": "Create the react page", "provider": "codex", "depends_on": ["ui"]}
        ]}"#;
        let decomposition = parse_decomposition(response);
        let available = providers(&["codex", "gemini"]);
        let mut request =
            DecompositionWorkflowRequest::new("routed", &decomposition, &available, "codex");
        request.preferences = Some(&preferences);
        let built = workflow_plan_from_decomposition(&request).unwrap();
        assert_eq!(built.bindings[0].target, "gemini");
        assert_eq!(built.bindings[0].provider, "gemini");
        assert_eq!(built.bindings[0].model, "gem-pro");
        assert_eq!(built.bindings[0].effort, "high");
        assert_eq!(built.plan.steps[0].targets.target_names(), vec!["gemini"]);
        assert_eq!(built.bindings[1].target, "codex");
        assert_eq!(built.bindings[1].provider, "codex");
        assert_eq!(built.bindings[1].needs, vec!["ui".to_string()]);
    }

    #[test]
    fn cycles_unknown_edges_and_duplicates_fail_closed() {
        let available = providers(&["codex"]);
        let cycle = r#"{"should_decompose": true, "subtasks": [
            {"name": "a", "task": "A", "provider": "codex", "depends_on": ["b"]},
            {"name": "b", "task": "B", "provider": "codex", "depends_on": ["a"]}
        ]}"#;
        let parsed = parse_decomposition(cycle);
        assert_eq!(parsed.execution_order().len(), 1);
        let error = compile(cycle, &available, "codex").unwrap_err();
        assert_eq!(
            problems(&error),
            vec!["decomposition dependency cycle: remaining steps a, b".to_string()]
        );

        let self_loop = r#"{"should_decompose": true, "subtasks": [
            {"name": "a", "task": "A", "provider": "codex", "depends_on": ["a"]},
            {"name": "b", "task": "B", "provider": "codex"}
        ]}"#;
        let error = compile(self_loop, &available, "codex").unwrap_err();
        assert_eq!(
            problems(&error),
            vec!["decomposition dependency cycle: remaining steps a".to_string()]
        );

        let missing = r#"{"should_decompose": true, "subtasks": [
            {"name": "ready", "task": "Ready", "provider": "codex"},
            {"name": "blocked", "task": "Blocked", "provider": "codex", "depends_on": ["missing"]}
        ]}"#;
        let error = compile(missing, &available, "codex").unwrap_err();
        assert_eq!(
            problems(&error),
            vec!["decomposition step `blocked` depends on unknown step `missing`".to_string()]
        );

        let duplicate = r#"{"should_decompose": true, "subtasks": [
            {"name": "same", "task": "First", "provider": "codex"},
            {"name": "same", "task": "Second", "provider": "codex"}
        ]}"#;
        let error = compile(duplicate, &available, "codex").unwrap_err();
        assert_eq!(
            problems(&error),
            vec!["decomposition repeats step id `same`".to_string()]
        );

        let repeated_edge = r#"{"should_decompose": true, "subtasks": [
            {"name": "a", "task": "A", "provider": "codex"},
            {"name": "b", "task": "B", "provider": "codex", "depends_on": ["a", "a"]}
        ]}"#;
        let error = compile(repeated_edge, &available, "codex").unwrap_err();
        assert_eq!(
            problems(&error),
            vec!["decomposition step `b` repeats dependency `a`".to_string()]
        );
    }

    #[test]
    fn empty_plan_unavailable_provider_and_reserved_var_fail_closed() {
        let available = providers(&["codex"]);
        let error = compile(r#"{"should_decompose": false}"#, &available, "codex").unwrap_err();
        assert_eq!(
            problems(&error),
            vec!["decomposition has no subtasks".to_string()]
        );

        let single = r#"{"should_decompose": true, "subtasks": [
            {"name": "only", "task": "One step", "provider": "codex"}
        ]}"#;
        let built = compile(single, &available, "codex").unwrap();
        assert!(!parse_decomposition(single).should_decompose);
        assert_eq!(built.plan.steps.len(), 1);
        assert_eq!(built.layers, vec![vec!["only".to_string()]]);

        let unavailable = r#"{"should_decompose": true, "subtasks": [
            {"name": "a", "task": "A", "provider": "gemini"},
            {"name": "b", "task": "B", "provider": "codex"}
        ]}"#;
        let error = compile(unavailable, &available, "codex").unwrap_err();
        assert_eq!(
            problems(&error),
            vec!["decomposition step `a` provider `gemini` is not available".to_string()]
        );

        let response = r#"{"should_decompose": true, "subtasks": [
            {"name": "a", "task": "A", "provider": "codex"},
            {"name": "b", "task": "B", "provider": "codex"}
        ]}"#;
        let built = compile(response, &available, "codex").unwrap();
        let mut vars = BTreeMap::from([(
            DECOMPOSITION_JOURNAL_BINDING_KEY.to_string(),
            "taken".to_string(),
        )]);
        let error = built.bind_journal_vars(&mut vars).unwrap_err();
        assert_eq!(
            problems(&error),
            vec![format!(
                "journal variable `{DECOMPOSITION_JOURNAL_BINDING_KEY}` is reserved"
            )]
        );
        assert_eq!(vars[DECOMPOSITION_JOURNAL_BINDING_KEY], "taken");

        let mut journal = WorkflowJournal::new_with_plan(
            crate::WorkflowRunId::generate(),
            &built.plan,
            BTreeMap::new(),
        );
        journal.status = WorkflowRunStatus::Completed;
        let error = decomposition_bindings_from_journal(&journal).unwrap_err();
        assert_eq!(
            problems(&error),
            vec!["decomposition journal binding is missing".to_string()]
        );
    }

    #[test]
    fn dag_layers_match_the_checked_compiler_for_a_sorted_wave() {
        let response = r#"{"should_decompose": true, "subtasks": [
            {"name": "center", "task": "hub", "provider": "codex"},
            {"name": "L3", "task": "three", "provider": "codex", "depends_on": ["center"]},
            {"name": "L1", "task": "one", "provider": "codex", "depends_on": ["center"]},
            {"name": "L2", "task": "two", "provider": "codex", "depends_on": ["center"]}
        ]}"#;
        let available = providers(&["codex"]);
        let built = compile(response, &available, "codex").unwrap();
        let mut deps = BTreeMap::new();
        for step in &built.plan.steps {
            deps.insert(step.id.clone(), step.needs.clone());
        }
        let layers = topological_layers(
            built.plan.steps.iter().map(|step| step.id.as_str()),
            &deps,
            UnknownDependencyMode::Error,
            CycleMode::Error,
            false,
        )
        .unwrap();
        assert_eq!(built.layers, layers);
        assert_eq!(
            built.layers,
            vec![
                vec!["center".to_string()],
                vec!["L3".to_string(), "L1".to_string(), "L2".to_string()],
            ]
        );
    }
}
