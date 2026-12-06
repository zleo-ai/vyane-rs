#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tempfile::TempDir;
use vyane_core::{
    AdapterTransport, BoundTarget, CancellationToken, ChatClient, ChatOutcome, ChatRequest,
    Endpoint, ErrorKind, GenParams, Ledger, ModelId, Protocol, ProviderId, Result, RunQuery,
    RunRecord, SessionRecord, SessionStore, SessionUpdate, Target,
};
use vyane_kernel::{Dispatcher, Executor, ExecutorFactory};
use vyane_router::{RoutePreferenceTable, RouteTargetPreference, parse_decomposition};
use vyane_workflow::{
    DECOMPOSITION_JOURNAL_BINDING_KEY, DecompositionWorkflowRequest, JournalStepStatus,
    TargetResolver, Workflow, WorkflowEngine, WorkflowRunStatus,
    decomposition_bindings_from_journal, read_journal, workflow_plan_from_decomposition,
};

struct MockChat {
    model: String,
    probe: Arc<Probe>,
}

#[async_trait]
impl ChatClient for MockChat {
    fn protocol(&self) -> Protocol {
        Protocol::OpenaiChat
    }

    async fn complete(&self, req: ChatRequest) -> Result<ChatOutcome> {
        let prompt = req
            .messages
            .last()
            .map(|message| message.content.clone())
            .unwrap_or_default();
        self.probe
            .prompts
            .lock()
            .unwrap()
            .push((self.model.clone(), prompt));
        Ok(ChatOutcome {
            text: format!("{}-out", self.model),
            usage: None,
            model_echo: None,
            finish_reason: None,
        })
    }
}

#[derive(Default)]
struct Probe {
    order: Mutex<Vec<String>>,
    prompts: Mutex<Vec<(String, String)>>,
}

struct MockFactory {
    probe: Arc<Probe>,
}

impl MockFactory {
    fn executor(probe: Arc<Probe>) -> Arc<dyn ExecutorFactory> {
        Arc::new(Self { probe })
    }
}

impl ExecutorFactory for MockFactory {
    fn make(&self, target: &BoundTarget) -> Result<Executor> {
        let model = target.target.model.as_str().to_string();
        self.probe.order.lock().unwrap().push(model.clone());
        Ok(Executor::Chat(Arc::new(MockChat {
            model,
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
            resolver.targets.insert(
                (*name).to_string(),
                vec![BoundTarget {
                    target: Target {
                        provider: ProviderId::new("p"),
                        protocol: Protocol::OpenaiChat,
                        harness: None,
                        model: ModelId::new(*name),
                    },
                    transport: AdapterTransport::DirectHttp,
                    endpoint: Some(Endpoint {
                        base_url: "https://example.test/v1".to_string(),
                        auth: None,
                    }),
                    params: GenParams::default(),
                }],
            );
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

fn dispatcher(factory: Arc<dyn ExecutorFactory>) -> Arc<Dispatcher> {
    Arc::new(Dispatcher::new(
        factory,
        Arc::new(MockLedger::default()),
        Arc::new(MockSessions),
    ))
}

fn position(order: &[String], name: &str) -> usize {
    order
        .iter()
        .position(|item| item == name)
        .unwrap_or_else(|| panic!("missing dispatch {name} in {order:?}"))
}

#[tokio::test]
async fn decomposition_runs_as_a_plan_and_the_journal_keeps_the_binding() {
    let response = r#"{"should_decompose": true, "subtasks": [
        {"name": "a", "task": "root {{keep}}", "provider": "root", "depends_on": []},
        {"name": "c", "task": "right", "provider": "right", "depends_on": ["a"]},
        {"name": "b", "task": "Create the react page", "provider": "auto", "depends_on": ["a"]},
        {"name": "d", "task": "join", "provider": "join", "depends_on": ["b", "c"]}
    ]}"#;
    let decomposition = parse_decomposition(response);
    assert!(decomposition.should_decompose);
    let available = ["root", "right", "gemini", "join", "codex"]
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>();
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
    let mut request =
        DecompositionWorkflowRequest::new("decomp-run", &decomposition, &available, "codex");
    request.max_concurrency = 2;
    request.preferences = Some(&preferences);
    let built = workflow_plan_from_decomposition(&request).unwrap();
    assert_eq!(
        built.layers,
        vec![
            vec!["a".to_string()],
            vec!["c".to_string(), "b".to_string()],
            vec!["d".to_string()],
        ]
    );
    assert_eq!(built.bindings[1].target, "right");
    assert_eq!(built.bindings[2].target, "gemini");
    assert_eq!(built.bindings[2].model, "gem-pro");
    assert_eq!(
        built.plan.steps[3].needs,
        vec!["b".to_string(), "c".to_string()]
    );

    let mut vars = BTreeMap::new();
    built.bind_journal_vars(&mut vars).unwrap();
    let probe = Arc::new(Probe::default());
    let dir = TempDir::new().unwrap();
    let engine = WorkflowEngine::new(
        dispatcher(MockFactory::executor(Arc::clone(&probe))),
        Arc::new(MockResolver::with_targets(&[
            "root", "right", "gemini", "join",
        ])),
        dir.path().join("journals"),
    );
    let outcome = engine
        .run_plan(&built.plan, vars, CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(outcome.status, WorkflowRunStatus::Completed);
    for id in ["a", "b", "c", "d"] {
        assert_eq!(
            outcome.journal.steps[id].status,
            JournalStepStatus::Success,
            "{id}"
        );
    }
    let order = probe.order.lock().unwrap().clone();
    let root_at = position(&order, "root");
    let right_at = position(&order, "right");
    let gemini_at = position(&order, "gemini");
    let join_at = position(&order, "join");
    assert!(root_at < right_at && root_at < gemini_at);
    assert!(right_at < join_at && gemini_at < join_at);
    let prompts = probe.prompts.lock().unwrap().clone();
    assert_eq!(
        prompts
            .iter()
            .find(|(model, _)| model == "root")
            .map(|(_, prompt)| prompt.as_str()),
        Some("root {{keep}}")
    );
    assert!(prompts.iter().all(|(_, prompt)| prompt.len() < 64));

    let persisted = read_journal(
        outcome.journal_path.parent().unwrap(),
        outcome.wf_run_id.as_str(),
    )
    .unwrap();
    assert_eq!(
        persisted.plan_sha256.as_deref(),
        Some(built.plan.plan_sha256.as_str())
    );
    assert_eq!(
        decomposition_bindings_from_journal(&persisted).unwrap(),
        built.bindings
    );
    assert!(
        persisted
            .vars
            .contains_key(DECOMPOSITION_JOURNAL_BINDING_KEY)
    );
    assert_eq!(persisted.steps["d"].output.as_deref(), Some("join-out"));
}

#[tokio::test]
async fn toml_workflow_journal_does_not_grow_a_decomposition_binding() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("workflow.toml");
    std::fs::write(
        &path,
        r#"
        [workflow]
        name = "plain"
        max_concurrency = 1

        [[step]]
        id = "only"
        target = "only"
        prompt = "hello"
        "#,
    )
    .unwrap();
    let workflow = Workflow::from_path(&path).unwrap();
    let probe = Arc::new(Probe::default());
    let engine = WorkflowEngine::new(
        dispatcher(MockFactory::executor(probe)),
        Arc::new(MockResolver::with_targets(&["only"])),
        dir.path().join("journals"),
    );
    let outcome = engine
        .run(&workflow, BTreeMap::new(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcome.status, WorkflowRunStatus::Completed);
    assert_eq!(
        outcome.journal.steps["only"].output.as_deref(),
        Some("only-out")
    );
    assert!(
        !outcome
            .journal
            .vars
            .contains_key(DECOMPOSITION_JOURNAL_BINDING_KEY)
    );
    let raw = std::fs::read_to_string(&outcome.journal_path).unwrap();
    assert!(!raw.contains(DECOMPOSITION_JOURNAL_BINDING_KEY));
}
