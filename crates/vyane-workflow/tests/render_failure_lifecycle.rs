#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tempfile::TempDir;
use vyane_core::{
    AdapterTransport, BoundTarget, CancellationToken, ChatClient, ChatOutcome, ChatRequest,
    Endpoint, ErrorKind, GenParams, Ledger, ModelId, Protocol, ProviderId, Result, RunQuery,
    RunRecord, SessionRecord, SessionStore, SessionUpdate, Target,
};
use vyane_kernel::{Dispatcher, Executor, ExecutorFactory};
use vyane_workflow::{
    JournalStepStatus, TargetResolver, WORKFLOW_PLAN_MAX_PROMPT_BYTES, Workflow, WorkflowEngine,
    WorkflowJournal, WorkflowOutcome, WorkflowRunId, WorkflowRunStatus, read_journal,
};

const SECRET: &str = "SECRET_RENDER_BODY_7f3a";
const RENDER_FAILURE: &str = "workflow step `seed` has no recorded output";

#[derive(Clone)]
enum Behaviour {
    Succeed(String),
}

struct MockChat {
    behaviour: Behaviour,
    probe: Arc<Probe>,
}

#[async_trait]
impl ChatClient for MockChat {
    fn protocol(&self) -> Protocol {
        Protocol::OpenaiChat
    }

    async fn complete(&self, req: ChatRequest) -> Result<ChatOutcome> {
        self.probe.prompts.lock().unwrap().push(
            req.messages
                .last()
                .map(|message| message.content.clone())
                .unwrap_or_default(),
        );
        let Behaviour::Succeed(text) = &self.behaviour;
        Ok(ChatOutcome {
            text: text.clone(),
            usage: None,
            model_echo: None,
            finish_reason: None,
        })
    }
}

#[derive(Default)]
struct Probe {
    prompts: Mutex<Vec<String>>,
    calls: Mutex<HashMap<String, usize>>,
}

impl Probe {
    fn prompts(&self) -> Vec<String> {
        self.prompts.lock().unwrap().clone()
    }

    fn call_count(&self, model: &str) -> usize {
        self.calls.lock().unwrap().get(model).copied().unwrap_or(0)
    }
}

struct MockFactory {
    behaviours: HashMap<String, Behaviour>,
    probe: Arc<Probe>,
}

impl MockFactory {
    fn new() -> Self {
        Self {
            behaviours: HashMap::new(),
            probe: Arc::new(Probe::default()),
        }
    }

    fn on(mut self, model: &str, behaviour: Behaviour) -> Self {
        self.behaviours.insert(model.to_string(), behaviour);
        self
    }

    fn probe(&self) -> Arc<Probe> {
        Arc::clone(&self.probe)
    }

    fn into_arc(self) -> Arc<dyn ExecutorFactory> {
        Arc::new(self)
    }
}

impl ExecutorFactory for MockFactory {
    fn make(&self, target: &BoundTarget) -> Result<Executor> {
        let model = target.target.model.as_str().to_string();
        *self
            .probe
            .calls
            .lock()
            .unwrap()
            .entry(model.clone())
            .or_default() += 1;
        let behaviour = self
            .behaviours
            .get(&model)
            .cloned()
            .unwrap_or_else(|| Behaviour::Succeed(format!("{model}-out")));
        Ok(Executor::Chat(Arc::new(MockChat {
            behaviour,
            probe: Arc::clone(&self.probe),
        })))
    }
}

#[derive(Clone, Default)]
struct MockLedger {
    records: Arc<Mutex<Vec<RunRecord>>>,
}

#[async_trait]
impl Ledger for MockLedger {
    async fn append(&self, record: &RunRecord) -> Result<()> {
        self.records.lock().unwrap().push(record.clone());
        Ok(())
    }

    async fn query(&self, _query: RunQuery) -> Result<Vec<RunRecord>> {
        Ok(self.records.lock().unwrap().clone())
    }
}

#[derive(Clone, Default)]
struct MockSessions;

#[async_trait]
impl SessionStore for MockSessions {
    async fn load(&self, _owner: &str, _session_id: &str) -> Result<Option<SessionRecord>> {
        Ok(None)
    }

    async fn save(&self, _owner: &str, _record: &SessionRecord) -> Result<()> {
        Ok(())
    }

    async fn apply_update(&self, _owner: &str, update: &SessionUpdate) -> Result<SessionRecord> {
        Ok(update.apply_to(None))
    }

    async fn list(&self, _owner: &str) -> Result<Vec<SessionRecord>> {
        Ok(Vec::new())
    }
}

#[derive(Default)]
struct MockResolver {
    targets: HashMap<String, Vec<BoundTarget>>,
}

impl MockResolver {
    fn with_targets(names: &[&str]) -> Self {
        let mut resolver = Self::default();
        for name in names {
            resolver
                .targets
                .insert((*name).to_string(), vec![http_target(name)]);
        }
        resolver
    }
}

impl TargetResolver for MockResolver {
    fn resolve(&self, target: &str) -> Result<Vec<BoundTarget>> {
        self.targets.get(target).cloned().ok_or_else(|| {
            vyane_core::VyaneError::new(ErrorKind::NotFound, format!("unknown target `{target}`"))
        })
    }
}

fn http_target(model: &str) -> BoundTarget {
    BoundTarget {
        target: Target {
            provider: ProviderId::new("p"),
            protocol: Protocol::OpenaiChat,
            harness: None,
            model: ModelId::new(model),
        },
        transport: AdapterTransport::DirectHttp,
        endpoint: Some(Endpoint {
            base_url: "https://example.test/v1".to_string(),
            auth: None,
        }),
        params: GenParams::default(),
    }
}

fn dispatcher(factory: Arc<dyn ExecutorFactory>) -> Arc<Dispatcher> {
    Arc::new(Dispatcher::new(
        factory,
        Arc::new(MockLedger::default()),
        Arc::new(MockSessions),
    ))
}

fn engine_for(
    factory: MockFactory,
    targets: &[&str],
    journal_dir: &Path,
) -> (WorkflowEngine, Arc<Probe>) {
    let probe = factory.probe();
    (
        WorkflowEngine::new(
            dispatcher(factory.into_arc()),
            Arc::new(MockResolver::with_targets(targets)),
            journal_dir.into(),
        ),
        probe,
    )
}

fn workflow_from(dir: &TempDir, text: &str) -> Workflow {
    let path = dir.path().join("workflow.toml");
    std::fs::write(&path, text).unwrap();
    Workflow::from_path(path).unwrap()
}

/// Plan validation accepts `{{steps.seed.output}}` whenever `seed` is a
/// single-target dependency. Render still fails at runtime when that success
/// recorded no output. Resume is the public path that reaches the scheduler
/// with the run still `running`.
fn running_journal_with_missing_output(
    journal_dir: &Path,
    workflow: &Workflow,
    targets: &[&str],
) -> WorkflowRunId {
    let engine = WorkflowEngine::new(
        dispatcher(MockFactory::new().into_arc()),
        Arc::new(MockResolver::with_targets(targets)),
        journal_dir.into(),
    );
    let run_id = WorkflowRunId::generate();
    engine
        .prepare_run_with_id(run_id.clone(), workflow, BTreeMap::new())
        .unwrap();
    let path = journal_dir.join(format!("{run_id}.json"));
    let mut journal: WorkflowJournal =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let seed = journal.steps.get_mut("seed").unwrap();
    seed.status = JournalStepStatus::Success;
    seed.output = None;
    seed.outputs = None;
    seed.error = None;
    seed.run_ids.clear();
    std::fs::write(&path, serde_json::to_vec_pretty(&journal).unwrap()).unwrap();

    let stuck = read_journal(journal_dir, run_id.as_str()).unwrap();
    assert_eq!(stuck.status, WorkflowRunStatus::Running);
    assert_eq!(stuck.steps["seed"].status, JournalStepStatus::Success);
    assert!(stuck.steps["seed"].output.is_none());
    run_id
}

fn assert_secret_stays_out(outcome: &WorkflowOutcome) {
    let raw = std::fs::read_to_string(&outcome.journal_path).unwrap();
    assert!(!raw.contains(SECRET), "{raw}");
    for (id, step) in &outcome.journal.steps {
        if let Some(error) = &step.error {
            assert!(!error.contains(SECRET), "{id}: {error}");
        }
        if let Some(output) = &step.output {
            assert!(!output.contains(SECRET), "{id}: {output}");
        }
    }
}

fn assert_terminal(outcome: &WorkflowOutcome, status: WorkflowRunStatus) {
    assert_eq!(outcome.status, status);
    assert_ne!(outcome.status, WorkflowRunStatus::Running);
    let persisted = read_journal(
        outcome.journal_path.parent().unwrap(),
        outcome.wf_run_id.as_str(),
    )
    .unwrap();
    assert_eq!(persisted.status, status);
    for (id, step) in &persisted.steps {
        assert_ne!(step.status, JournalStepStatus::Running, "{id}");
        assert_ne!(step.status, JournalStepStatus::Pending, "{id}");
    }
    assert_secret_stays_out(outcome);
}

fn assert_render_failure(outcome: &WorkflowOutcome) {
    let broken = &outcome.journal.steps["broken"];
    assert_eq!(broken.status, JournalStepStatus::Failed);
    assert_eq!(broken.error.as_deref(), Some(RENDER_FAILURE));
    assert!(broken.output.is_none());
    assert!(broken.run_ids.is_empty());
}

#[tokio::test]
async fn default_on_error_render_failure_fails_the_run_and_stays_terminal_on_resume() {
    let dir = TempDir::new().unwrap();
    let journal_dir = dir.path().join("journals");
    let workflow = workflow_from(
        &dir,
        &format!(
            r#"
            [workflow]
            name = "render-fail-abort"
            max_concurrency = 2

            [[step]]
            id = "seed"
            target = "seed"
            prompt = "seed"

            [[step]]
            id = "broken"
            needs = ["seed"]
            target = "broken"
            prompt = "{SECRET} {{{{steps.seed.output}}}}"

            [[step]]
            id = "later"
            needs = ["broken"]
            target = "later"
            prompt = "later"
            "#
        ),
    );
    let targets = ["seed", "broken", "later"];
    let run_id = running_journal_with_missing_output(&journal_dir, &workflow, &targets);
    let factory = MockFactory::new()
        .on("seed", Behaviour::Succeed("seed-out".to_string()))
        .on("broken", Behaviour::Succeed("broken-out".to_string()))
        .on("later", Behaviour::Succeed("later-out".to_string()));
    let (engine, probe) = engine_for(factory, &targets, &journal_dir);

    let outcome = engine
        .resume(run_id.as_str(), &workflow, CancellationToken::new())
        .await
        .unwrap();

    assert_terminal(&outcome, WorkflowRunStatus::Failed);
    assert_render_failure(&outcome);
    assert_eq!(
        outcome.journal.steps["seed"].status,
        JournalStepStatus::Success
    );
    assert!(outcome.journal.steps["seed"].output.is_none());
    assert_eq!(
        outcome.journal.steps["later"].status,
        JournalStepStatus::Skipped
    );
    assert_eq!(
        outcome.journal.steps["later"].error.as_deref(),
        Some("workflow aborted after failed step")
    );
    assert_eq!(probe.call_count("seed"), 0);
    assert_eq!(probe.call_count("broken"), 0);
    assert_eq!(probe.call_count("later"), 0);
    assert!(
        probe
            .prompts()
            .iter()
            .all(|prompt| !prompt.contains(SECRET))
    );

    let factory = MockFactory::new()
        .on("broken", Behaviour::Succeed("broken-out".to_string()))
        .on("later", Behaviour::Succeed("later-out".to_string()));
    let (engine, probe) = engine_for(factory, &targets, &journal_dir);
    let again = engine
        .resume(run_id.as_str(), &workflow, CancellationToken::new())
        .await
        .unwrap();
    assert_terminal(&again, WorkflowRunStatus::Failed);
    assert_render_failure(&again);
    assert_eq!(probe.call_count("broken"), 0);
    assert_eq!(probe.call_count("later"), 0);
}

#[tokio::test]
async fn on_error_continue_render_failure_runs_the_independent_step() {
    let dir = TempDir::new().unwrap();
    let journal_dir = dir.path().join("journals");
    let workflow = workflow_from(
        &dir,
        &format!(
            r#"
            [workflow]
            name = "render-fail-continue"
            max_concurrency = 2

            [[step]]
            id = "other"
            target = "other"
            prompt = "other"

            [[step]]
            id = "seed"
            target = "seed"
            prompt = "seed"

            [[step]]
            id = "broken"
            needs = ["seed"]
            target = "broken"
            on_error = "continue"
            prompt = "{SECRET} {{{{steps.seed.output}}}}"

            [[step]]
            id = "later"
            needs = ["broken"]
            target = "later"
            prompt = "later"
            "#
        ),
    );
    let targets = ["other", "seed", "broken", "later"];
    let run_id = running_journal_with_missing_output(&journal_dir, &workflow, &targets);
    let factory = MockFactory::new()
        .on("other", Behaviour::Succeed("other-done".to_string()))
        .on("seed", Behaviour::Succeed("seed-out".to_string()))
        .on("broken", Behaviour::Succeed("broken-out".to_string()))
        .on("later", Behaviour::Succeed("later-out".to_string()));
    let (engine, probe) = engine_for(factory, &targets, &journal_dir);

    let outcome = engine
        .resume(run_id.as_str(), &workflow, CancellationToken::new())
        .await
        .unwrap();

    assert_terminal(&outcome, WorkflowRunStatus::CompletedWithFailures);
    assert_render_failure(&outcome);
    assert_eq!(
        outcome.journal.steps["other"].status,
        JournalStepStatus::Success
    );
    assert_eq!(
        outcome.journal.steps["other"].output.as_deref(),
        Some("other-done")
    );
    assert_eq!(
        outcome.journal.steps["later"].status,
        JournalStepStatus::Skipped
    );
    assert_eq!(
        outcome.journal.steps["later"].error.as_deref(),
        Some("dependency `broken` failed")
    );
    assert_eq!(probe.call_count("other"), 1);
    assert_eq!(probe.call_count("seed"), 0);
    assert_eq!(probe.call_count("broken"), 0);
    assert_eq!(probe.call_count("later"), 0);
    assert!(
        probe
            .prompts()
            .iter()
            .all(|prompt| !prompt.contains(SECRET))
    );
}

#[tokio::test]
async fn parallel_peer_survives_render_failure_and_the_run_terminates() {
    let dir = TempDir::new().unwrap();
    let journal_dir = dir.path().join("journals");
    let workflow = workflow_from(
        &dir,
        &format!(
            r#"
            [workflow]
            name = "render-fail-parallel"
            max_concurrency = 2

            [[step]]
            id = "peer"
            target = "peer"
            prompt = "peer-prompt"

            [[step]]
            id = "seed"
            target = "seed"
            prompt = "seed"

            [[step]]
            id = "broken"
            needs = ["seed"]
            target = "broken"
            prompt = "{SECRET} {{{{steps.seed.output}}}}"

            [[step]]
            id = "later"
            needs = ["broken"]
            target = "later"
            prompt = "later"
            "#
        ),
    );
    let targets = ["peer", "seed", "broken", "later"];
    let run_id = running_journal_with_missing_output(&journal_dir, &workflow, &targets);
    let factory = MockFactory::new()
        .on("peer", Behaviour::Succeed("peer-done".to_string()))
        .on("seed", Behaviour::Succeed("seed-out".to_string()))
        .on("broken", Behaviour::Succeed("broken-out".to_string()))
        .on("later", Behaviour::Succeed("later-out".to_string()));
    let (engine, probe) = engine_for(factory, &targets, &journal_dir);

    let outcome = engine
        .resume(run_id.as_str(), &workflow, CancellationToken::new())
        .await
        .unwrap();

    assert_terminal(&outcome, WorkflowRunStatus::Failed);
    assert_render_failure(&outcome);
    assert_eq!(
        outcome.journal.steps["peer"].status,
        JournalStepStatus::Success
    );
    assert_eq!(
        outcome.journal.steps["peer"].output.as_deref(),
        Some("peer-done")
    );
    assert!(outcome.journal.steps["peer"].error.is_none());
    assert_eq!(
        outcome.journal.steps["later"].status,
        JournalStepStatus::Skipped
    );
    assert_eq!(probe.call_count("peer"), 1);
    assert_eq!(probe.call_count("broken"), 0);
    assert_eq!(probe.call_count("later"), 0);
    assert_eq!(probe.call_count("seed"), 0);
    assert!(
        probe
            .prompts()
            .iter()
            .all(|prompt| !prompt.contains(SECRET))
    );
    assert_eq!(probe.prompts(), vec!["peer-prompt".to_string()]);
}

/// `max_concurrency = 1` fills the permit window with the render failure.
/// The next independent ready step must still run.
#[tokio::test]
async fn continue_render_failure_at_concurrency_one_runs_the_next_ready_step() {
    let dir = TempDir::new().unwrap();
    let journal_dir = dir.path().join("journals");
    let workflow = workflow_from(
        &dir,
        &format!(
            r#"
            [workflow]
            name = "render-fail-continue-serial"
            max_concurrency = 1

            [[step]]
            id = "seed"
            target = "seed"
            prompt = "seed"

            [[step]]
            id = "broken"
            needs = ["seed"]
            target = "broken"
            on_error = "continue"
            prompt = "{SECRET} {{{{steps.seed.output}}}}"

            [[step]]
            id = "other"
            needs = ["seed"]
            target = "other"
            prompt = "other-prompt"
            "#
        ),
    );
    let targets = ["seed", "broken", "other"];
    let run_id = running_journal_with_missing_output(&journal_dir, &workflow, &targets);
    let factory = MockFactory::new()
        .on("seed", Behaviour::Succeed("seed-out".to_string()))
        .on("broken", Behaviour::Succeed("broken-out".to_string()))
        .on("other", Behaviour::Succeed("other-done".to_string()));
    let (engine, probe) = engine_for(factory, &targets, &journal_dir);

    let outcome = engine
        .resume(run_id.as_str(), &workflow, CancellationToken::new())
        .await
        .unwrap();

    assert_terminal(&outcome, WorkflowRunStatus::CompletedWithFailures);
    assert_render_failure(&outcome);
    assert_eq!(
        outcome.journal.steps["other"].status,
        JournalStepStatus::Success
    );
    assert_eq!(
        outcome.journal.steps["other"].output.as_deref(),
        Some("other-done")
    );
    assert!(outcome.journal.steps["other"].error.is_none());
    assert_eq!(probe.call_count("other"), 1);
    assert_eq!(probe.call_count("broken"), 0);
    assert_eq!(probe.call_count("seed"), 0);
    assert_eq!(probe.prompts(), vec!["other-prompt".to_string()]);

    let persisted = read_journal(
        outcome.journal_path.parent().unwrap(),
        outcome.wf_run_id.as_str(),
    )
    .unwrap();
    assert_eq!(persisted.status, outcome.status);
    assert_eq!(
        persisted.steps["seed"].status,
        outcome.journal.steps["seed"].status
    );
    assert_eq!(
        persisted.steps["broken"].status,
        outcome.journal.steps["broken"].status
    );
    assert_eq!(
        persisted.steps["broken"].error,
        outcome.journal.steps["broken"].error
    );
    assert_eq!(persisted.steps["other"].status, JournalStepStatus::Success);
    assert_eq!(
        persisted.steps["other"].output.as_deref(),
        Some("other-done")
    );
}

/// A rendered prompt one byte over the 4 MiB plan budget settles the step.
/// The journal keeps the fixed budget sentence and does not copy the body
/// into the error. `on_error = continue` still runs the next ready step.
#[tokio::test]
async fn rendered_prompt_over_plan_budget_is_journaled_and_the_run_continues() {
    let dir = TempDir::new().unwrap();
    let journal_dir = dir.path().join("journals");
    let workflow = workflow_from(
        &dir,
        r#"
        [workflow]
        name = "render-budget"
        max_concurrency = 1

        [[step]]
        id = "seed"
        target = "seed"
        prompt = "seed"

        [[step]]
        id = "broken"
        needs = ["seed"]
        target = "broken"
        on_error = "continue"
        prompt = "={{steps.seed.output}}"

        [[step]]
        id = "other"
        needs = ["seed"]
        target = "other"
        prompt = "other-prompt"
        "#,
    );
    let marker = "token=secret-value";
    let mut seed_output = String::with_capacity(WORKFLOW_PLAN_MAX_PROMPT_BYTES);
    seed_output.push_str(marker);
    seed_output.push_str(&"x".repeat(WORKFLOW_PLAN_MAX_PROMPT_BYTES - marker.len()));
    assert_eq!(seed_output.len(), WORKFLOW_PLAN_MAX_PROMPT_BYTES);

    let targets = ["seed", "broken", "other"];
    let factory = MockFactory::new()
        .on("seed", Behaviour::Succeed(seed_output))
        .on("broken", Behaviour::Succeed("broken-out".to_string()))
        .on("other", Behaviour::Succeed("other-done".to_string()));
    let (engine, probe) = engine_for(factory, &targets, &journal_dir);
    let outcome = engine
        .run(&workflow, BTreeMap::new(), CancellationToken::new())
        .await
        .unwrap();

    let expected =
        format!("rendered workflow prompt exceeds {WORKFLOW_PLAN_MAX_PROMPT_BYTES} bytes");
    assert_eq!(outcome.status, WorkflowRunStatus::CompletedWithFailures);
    let broken = &outcome.journal.steps["broken"];
    assert_eq!(broken.status, JournalStepStatus::Failed);
    assert_eq!(broken.error.as_deref(), Some(expected.as_str()));
    assert!(broken.output.is_none());
    assert!(broken.run_ids.is_empty());
    assert!(!broken.error.as_deref().unwrap_or("").contains(marker));
    let seed = outcome.journal.steps["seed"].output.as_deref().unwrap();
    assert_eq!(seed.len(), WORKFLOW_PLAN_MAX_PROMPT_BYTES);
    assert!(
        seed.starts_with(marker),
        "seed output did not keep the marker prefix"
    );
    assert_eq!(
        outcome.journal.steps["other"].status,
        JournalStepStatus::Success
    );
    assert_eq!(
        outcome.journal.steps["other"].output.as_deref(),
        Some("other-done")
    );
    assert_eq!(probe.call_count("seed"), 1);
    assert_eq!(probe.call_count("broken"), 0);
    assert_eq!(probe.call_count("other"), 1);
    assert!(
        probe
            .prompts()
            .iter()
            .all(|prompt| !prompt.contains(marker))
    );
    assert_eq!(
        probe.prompts(),
        vec!["seed".to_string(), "other-prompt".to_string()]
    );

    let persisted = read_journal(
        outcome.journal_path.parent().unwrap(),
        outcome.wf_run_id.as_str(),
    )
    .unwrap();
    assert_eq!(persisted.status, WorkflowRunStatus::CompletedWithFailures);
    assert_eq!(persisted.steps["broken"].status, JournalStepStatus::Failed);
    assert_eq!(
        persisted.steps["broken"].error.as_deref(),
        Some(expected.as_str())
    );
    assert!(
        !persisted.steps["broken"]
            .error
            .as_deref()
            .unwrap_or("")
            .contains(marker)
    );
    assert_eq!(persisted.steps["other"].status, JournalStepStatus::Success);
}
