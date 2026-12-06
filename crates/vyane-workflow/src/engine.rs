use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use futures::stream::{FuturesUnordered, StreamExt};
use sha2::{Digest as _, Sha256};
use tokio::sync::Semaphore;
use vyane_core::{
    CancellationToken, ErrorKind, HarnessLifecycleReporter, RunStatus, TaskSpec, VyaneError,
};
use vyane_kernel::{DEFAULT_BROADCAST_CONCURRENCY, DispatchOutcome, Dispatcher};

use crate::error::{WorkflowError, WorkflowResult};
use crate::journal::{
    JournalStep, JournalStepStatus, JournalTargetOutput, WorkflowJournal, WorkflowReplayProvenance,
    WorkflowRunId, journal_path, read_journal, write_journal_atomic, write_journal_create_atomic,
};
use crate::model::{OnError, Workflow, WorkflowOutcome, WorkflowRouteHints, WorkflowRunStatus};
use crate::plan::{WorkflowPlan, WorkflowPlanStep};
use crate::template::{render_template_inner, rendered_prompt_budget_exceeded_message};
use crate::validate::{ResolvedStepTargets, TargetResolver, ValidatedWorkflow, validate_plan};
use crate::worktree::{
    JournalWorktree, ProvisionedWorktree, WORKTREE_DEFAULT_BASE, WorkflowIsolation, WorktreeError,
    WorktreeKeptReason, WorktreeProvisioner, WorktreeRequest, WorktreeSettlement,
};

/// Lifecycle events for one workflow step.
///
/// [`StepEvent::Failed`] can be emitted with no preceding [`StepEvent::Started`].
/// A prompt that fails to render is settled before dispatch, so an observer
/// that pairs start and failure must accept a failure that was never started.
#[derive(Debug, Clone)]
pub enum StepEvent {
    Started {
        step_id: String,
    },
    Succeeded {
        step_id: String,
        duration: Duration,
    },
    Failed {
        step_id: String,
        duration: Duration,
        error: String,
    },
    Skipped {
        step_id: String,
        reason: String,
    },
    Cancelled {
        step_id: String,
        duration: Duration,
    },
}

pub trait WorkflowObserver: Send + Sync {
    fn on_event(&self, event: StepEvent);
}

#[derive(Clone)]
pub struct WorkflowEngine {
    dispatcher: Arc<Dispatcher>,
    resolver: Arc<dyn TargetResolver>,
    journal_dir: PathBuf,
    observer: Option<Arc<dyn WorkflowObserver>>,
    harness_lifecycle_reporter: Option<HarnessLifecycleReporter>,
    worktree_provisioner: Option<Arc<dyn WorktreeProvisioner>>,
}

impl WorkflowEngine {
    pub fn new(
        dispatcher: Arc<Dispatcher>,
        resolver: Arc<dyn TargetResolver>,
        journal_dir: PathBuf,
    ) -> Self {
        Self {
            dispatcher,
            resolver,
            journal_dir,
            observer: None,
            harness_lifecycle_reporter: None,
            worktree_provisioner: None,
        }
    }

    /// Enable `isolation = "worktree"` steps. Without a provisioner, a plan
    /// that asks for isolation is rejected before any journal is created.
    pub fn with_worktree_provisioner(mut self, provisioner: Arc<dyn WorktreeProvisioner>) -> Self {
        self.worktree_provisioner = Some(provisioner);
        self
    }

    fn require_isolation_support(&self, plan: &WorkflowPlan) -> WorkflowResult<()> {
        if plan.requests_isolation() && self.worktree_provisioner.is_none() {
            return Err(WorkflowError::IsolationUnsupported {
                reason: "worktree isolation is not available in this execution surface",
            });
        }
        Ok(())
    }

    pub fn with_observer(mut self, observer: Arc<dyn WorkflowObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Publish every CLI-harness sentinel owned by this workflow before its
    /// start gate is released. Direct-HTTP steps carry the reporter harmlessly
    /// but never invoke it.
    pub fn with_harness_lifecycle_reporter(mut self, reporter: HarnessLifecycleReporter) -> Self {
        self.harness_lifecycle_reporter = Some(reporter);
        self
    }

    pub async fn run(
        &self,
        wf: &Workflow,
        vars: BTreeMap<String, String>,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        let plan = wf.compile_plan()?;
        self.run_plan(&plan, vars, cancel).await
    }

    pub async fn run_plan(
        &self,
        plan: &WorkflowPlan,
        vars: BTreeMap<String, String>,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        self.run_plan_with_id(WorkflowRunId::generate(), plan, vars, cancel)
            .await
    }

    /// Starts a workflow with an identity allocated by the caller.
    ///
    /// The supplied identity is also the journal identity, allowing a durable
    /// task owner to allocate one UUIDv7 and use it end-to-end.
    pub async fn run_with_id(
        &self,
        wf_run_id: WorkflowRunId,
        wf: &Workflow,
        vars: BTreeMap<String, String>,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        let plan = wf.compile_plan()?;
        self.run_plan_with_id(wf_run_id, &plan, vars, cancel).await
    }

    pub async fn run_plan_with_id(
        &self,
        wf_run_id: WorkflowRunId,
        plan: &WorkflowPlan,
        vars: BTreeMap<String, String>,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        self.prepare_plan_with_id(wf_run_id.clone(), plan, vars)?;
        self.run_prepared_plan(wf_run_id, plan, cancel).await
    }

    /// Validate a caller-owned workflow and durably create its initial journal.
    ///
    /// Resident supervisors use this split phase to make the journal durable
    /// before publishing and releasing a tracked execution future. Calling it
    /// twice for the same id remains an error: prepared runs are never replayed
    /// implicitly.
    pub fn prepare_run_with_id(
        &self,
        wf_run_id: WorkflowRunId,
        wf: &Workflow,
        vars: BTreeMap<String, String>,
    ) -> WorkflowResult<()> {
        let plan = wf.compile_plan()?;
        self.prepare_plan_with_id(wf_run_id, &plan, vars)
    }

    /// Validate workflow structure, target resolution, and configured
    /// CLI-harness admission without creating a journal or dispatching work.
    pub fn validate_run(
        &self,
        wf: &Workflow,
        vars: &BTreeMap<String, String>,
    ) -> WorkflowResult<()> {
        let plan = wf.compile_plan()?;
        self.validate_plan_admission(&plan, vars).map(|_| ())
    }

    pub fn prepare_plan_with_id(
        &self,
        wf_run_id: WorkflowRunId,
        plan: &WorkflowPlan,
        vars: BTreeMap<String, String>,
    ) -> WorkflowResult<()> {
        self.validate_plan_admission(plan, &vars)?;
        let mut journal = WorkflowJournal::new_with_plan(wf_run_id, plan, vars);
        write_journal_create_atomic(&self.journal_dir, &mut journal)
    }

    fn validate_plan_admission(
        &self,
        plan: &WorkflowPlan,
        vars: &BTreeMap<String, String>,
    ) -> WorkflowResult<ValidatedWorkflow> {
        let validated = validate_plan(plan, vars, self.resolver.as_ref())?;
        self.require_isolation_support(plan)?;
        self.validate_resolved_admission(plan, &validated, |_| true)?;
        Ok(validated)
    }

    fn validate_resolved_admission(
        &self,
        plan: &WorkflowPlan,
        validated: &ValidatedWorkflow,
        mut should_check: impl FnMut(&str) -> bool,
    ) -> WorkflowResult<()> {
        let mut problems = Vec::new();
        for step in &plan.steps {
            if !should_check(&step.id) {
                continue;
            }
            let Some(resolved) = validated.resolved_targets.get(&step.id) else {
                continue;
            };
            let task = TaskSpec::new("workflow permission validation").with_sandbox(step.sandbox);
            let chains = match resolved {
                ResolvedStepTargets::Single {
                    chain: Some(chain), ..
                } => std::slice::from_ref(chain),
                ResolvedStepTargets::Single {
                    target,
                    chain: None,
                } => {
                    let route = WorkflowRouteHints::from(&step.route);
                    if let Err(error) =
                        self.resolver
                            .validate_deferred_admission(target, &route, step.sandbox)
                    {
                        problems.push(format!(
                            "step `{}` failed deferred execution admission: {}",
                            step.id, error.message
                        ));
                    }
                    continue;
                }
                ResolvedStepTargets::FanOut { chains, .. } => chains.as_slice(),
            };
            for chain in chains {
                if let Err(error) = self.dispatcher.validate_harness_sandbox(&task, chain) {
                    problems.push(format!(
                        "step `{}` failed CLI-harness permission admission: {}",
                        step.id, error.message
                    ));
                }
            }
        }
        if problems.is_empty() {
            Ok(())
        } else {
            Err(WorkflowError::validation(problems))
        }
    }

    /// Execute a pristine journal created by [`Self::prepare_run_with_id`].
    ///
    /// This is deliberately not a resume API. Exact identity, v1 source hash,
    /// and pristine step state are revalidated before any target dispatch.
    pub async fn run_prepared(
        &self,
        wf_run_id: WorkflowRunId,
        wf: &Workflow,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        let plan = wf.compile_plan()?;
        let mut journal = read_journal(&self.journal_dir, wf_run_id.as_str())?;
        validate_and_migrate_resume_hash(&mut journal, &plan.source_sha256, wf)?;
        migrate_or_validate_plan_binding(&mut journal, &plan)?;
        self.run_prepared_plan_from_journal(journal, &plan, cancel)
            .await
    }

    pub async fn run_prepared_plan(
        &self,
        wf_run_id: WorkflowRunId,
        plan: &WorkflowPlan,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        let journal = read_journal(&self.journal_dir, wf_run_id.as_str())?;
        validate_journal_plan_binding(&journal, plan)?;
        self.run_prepared_plan_from_journal(journal, plan, cancel)
            .await
    }

    async fn run_prepared_plan_from_journal(
        &self,
        journal: WorkflowJournal,
        plan: &WorkflowPlan,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        let wf_run_id = &journal.wf_run_id;
        let expected_steps = plan
            .steps
            .iter()
            .map(|step| step.id.as_str())
            .collect::<BTreeSet<_>>();
        let pristine = journal.status == WorkflowRunStatus::Running
            && journal.steps.len() == expected_steps.len()
            && journal.steps.iter().all(|(id, step)| {
                expected_steps.contains(id.as_str())
                    && step.status == JournalStepStatus::Pending
                    && step.run_ids.is_empty()
                    && step.output.is_none()
                    && step.outputs.is_none()
                    && step.error.is_none()
                    && step.worktrees.is_empty()
            });
        if !pristine {
            return Err(WorkflowError::validation(vec![format!(
                "prepared workflow journal `{wf_run_id}` is not pristine"
            )]));
        }
        let validated = self.validate_plan_admission(plan, &journal.vars)?;
        self.execute(plan, &validated, journal, cancel).await
    }

    pub async fn resume(
        &self,
        wf_run_id: &str,
        wf: &Workflow,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        let mut journal = read_journal(&self.journal_dir, wf_run_id)?;
        let plan = wf.compile_plan()?;
        validate_and_migrate_resume_hash(&mut journal, &plan.source_sha256, wf)?;
        // Legacy journals may predate plan digests. Once a source-identical
        // plan is compiled, bind it atomically with the resume rewrite.
        migrate_or_validate_plan_binding(&mut journal, &plan)?;
        self.resume_plan_from_journal(journal, &plan, cancel).await
    }

    pub async fn resume_plan(
        &self,
        wf_run_id: &str,
        plan: &WorkflowPlan,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        let journal = read_journal(&self.journal_dir, wf_run_id)?;
        validate_journal_plan_binding(&journal, plan)?;
        self.resume_plan_from_journal(journal, plan, cancel).await
    }

    /// Fork a completed or interrupted workflow into a new run identity.
    ///
    /// Replay is deliberately stricter than compatibility resume: the source
    /// journal must already carry the exact source and plan digests. A
    /// dependency-closed successful prefix is copied into a create-only new
    /// journal, then remaining work executes live. Reused prefix steps retain
    /// the source journal's recorded target resolution; the live suffix uses
    /// the current resolver.
    pub async fn replay(
        &self,
        source_wf_run_id: &str,
        wf: &Workflow,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        self.replay_with_id(WorkflowRunId::generate(), source_wf_run_id, wf, cancel)
            .await
    }

    pub async fn replay_with_id(
        &self,
        new_wf_run_id: WorkflowRunId,
        source_wf_run_id: &str,
        wf: &Workflow,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        let plan = wf.compile_plan()?;
        self.replay_plan_with_id(new_wf_run_id, source_wf_run_id, &plan, cancel)
            .await
    }

    pub async fn replay_plan(
        &self,
        source_wf_run_id: &str,
        plan: &WorkflowPlan,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        self.replay_plan_with_id(WorkflowRunId::generate(), source_wf_run_id, plan, cancel)
            .await
    }

    pub async fn replay_plan_with_id(
        &self,
        new_wf_run_id: WorkflowRunId,
        source_wf_run_id: &str,
        plan: &WorkflowPlan,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        let source = read_journal(&self.journal_dir, source_wf_run_id)?;
        if source.wf_run_id == new_wf_run_id {
            return Err(WorkflowError::validation(vec![
                "workflow replay requires a new run identity".into(),
            ]));
        }
        validate_journal_plan_binding(&source, plan)?;
        if source.status == WorkflowRunStatus::Running {
            return Err(WorkflowError::validation(vec![
                "workflow replay source is still running".into(),
            ]));
        }
        validate_replay_source_shape(&source, plan)?;

        // Resolve the complete plan before publishing the new identity. Digest
        // and source failures above therefore remain free of resolver effects.
        let validated = validate_plan(plan, &source.vars, self.resolver.as_ref())?;
        self.require_isolation_support(plan)?;
        let mut journal = WorkflowJournal::new_with_plan(new_wf_run_id, plan, source.vars.clone());
        let reused_step_ids = copy_replay_prefix(&source, plan, &validated, &mut journal)?;
        let reused = reused_step_ids
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        self.validate_resolved_admission(plan, &validated, |step_id| !reused.contains(step_id))?;
        let reused_steps_sha256 = replay_steps_digest(&journal, &reused_step_ids)?;
        journal.replay = Some(WorkflowReplayProvenance {
            source_wf_run_id: source.wf_run_id,
            source_plan_sha256: plan.plan_sha256.clone(),
            reused_steps_sha256,
            reused_step_ids,
        });
        write_journal_create_atomic(&self.journal_dir, &mut journal)?;
        self.execute(plan, &validated, journal, cancel).await
    }

    async fn resume_plan_from_journal(
        &self,
        mut journal: WorkflowJournal,
        plan: &WorkflowPlan,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        let validated = validate_plan(plan, &journal.vars, self.resolver.as_ref())?;
        self.require_isolation_support(plan)?;
        self.validate_resolved_admission(plan, &validated, |step_id| {
            journal
                .steps
                .get(step_id)
                .is_none_or(|step| step.status != JournalStepStatus::Success)
        })?;
        journal.status = WorkflowRunStatus::Running;
        for step in journal.steps.values_mut() {
            step.reset_for_rerun();
        }
        for step in &plan.steps {
            journal
                .steps
                .entry(step.id.clone())
                .or_insert_with(JournalStep::pending);
        }
        journal.plan_sha256 = Some(plan.plan_sha256.clone());
        write_journal_atomic(&self.journal_dir, &mut journal)?;
        self.execute(plan, &validated, journal, cancel).await
    }

    async fn execute(
        &self,
        wf: &WorkflowPlan,
        validated: &ValidatedWorkflow,
        mut journal: WorkflowJournal,
        cancel: CancellationToken,
    ) -> WorkflowResult<WorkflowOutcome> {
        let step_by_id = wf
            .steps
            .iter()
            .map(|step| (step.id.clone(), step))
            .collect::<BTreeMap<_, _>>();
        let order_index = validated
            .topo_order
            .iter()
            .enumerate()
            .map(|(index, id)| (id.clone(), index))
            .collect::<BTreeMap<_, _>>();
        let mut completed = journal
            .steps
            .iter()
            .filter_map(|(id, step)| {
                (step.status == JournalStepStatus::Success).then_some(id.clone())
            })
            .collect::<BTreeSet<_>>();
        let mut terminal = journal
            .steps
            .iter()
            .filter_map(|(id, step)| step.status.is_terminal().then_some(id.clone()))
            .collect::<BTreeSet<_>>();
        let mut running = BTreeSet::<String>::new();
        let mut aborting = false;
        let mut had_failures = journal.steps.values().any(|step| {
            matches!(
                step.status,
                JournalStepStatus::Failed
                    | JournalStepStatus::Skipped
                    | JournalStepStatus::Cancelled
            )
        });
        let semaphore = Arc::new(Semaphore::new(wf.max_concurrency.max(1) as usize));
        let mut futures = FuturesUnordered::new();

        loop {
            // A continue-policy render failure settles the step and returns
            // its permit, but that step still consumed one `take` slot. When
            // the whole slot window fails that way, nothing is running and the
            // steps left outside the window are still ready. Schedule them.
            // The flag is cleared every pass, so a pass that settles nothing
            // still leaves the loop.
            let mut render_continue_advanced = false;

            if cancel.is_cancelled() && !aborting {
                aborting = true;
                had_failures = true;
                self.cancel_pending(&mut journal, &terminal, &running, "cancelled by caller")?;
            }

            if !aborting {
                let ready = ready_steps(validated, &completed, &terminal, &running, &order_index);
                let available_permits = semaphore.available_permits();
                for step_id in ready.into_iter().take(available_permits) {
                    if cancel.is_cancelled() {
                        aborting = true;
                        had_failures = true;
                        self.cancel_pending(
                            &mut journal,
                            &terminal,
                            &running,
                            "cancelled by caller",
                        )?;
                        break;
                    }
                    // `ready_steps` already omits terminal ids. An earlier
                    // continue-policy failure in this same window can still
                    // skip a later id through `skip_dependents`. Check that
                    // before taking a permit.
                    if terminal.contains(&step_id) {
                        continue;
                    }
                    let permit = match Arc::clone(&semaphore).try_acquire_owned() {
                        Ok(permit) => permit,
                        Err(_) => break,
                    };
                    let step = step_by_id
                        .get(&step_id)
                        .expect("validated step id should exist");
                    let resolved = validated
                        .resolved_targets
                        .get(&step_id)
                        .expect("validated step target should exist")
                        .clone();
                    // A render error belongs to this step. Returning it would
                    // leave the run `running`, drop peers already queued in
                    // this wave, and skip the step's `on_error` policy.
                    let prompt = match render_template_inner(
                        &step.prompt_template,
                        &wf.name,
                        &journal.vars,
                        &journal.steps,
                    ) {
                        Ok(prompt) => prompt,
                        Err(error) => {
                            drop(permit);
                            self.settle_step_failure(
                                StepFailureSettlement {
                                    step_id: &step_id,
                                    run_ids: Vec::new(),
                                    output: None,
                                    outputs: None,
                                    error: prompt_render_failure_error(&error),
                                    cancelled: false,
                                    duration: Duration::ZERO,
                                    on_error: step.on_error,
                                },
                                &mut StepFailureScope {
                                    journal: &mut journal,
                                    validated,
                                    completed: &completed,
                                    terminal: &mut terminal,
                                    running: &running,
                                    had_failures: &mut had_failures,
                                    aborting: &mut aborting,
                                },
                            )?;
                            if aborting {
                                break;
                            }
                            render_continue_advanced = true;
                            continue;
                        }
                    };
                    if let Some(state) = journal.steps.get_mut(&step_id) {
                        state.status = JournalStepStatus::Running;
                        state.error = None;
                    }
                    // Worktrees are created before this journal write and
                    // recorded as `active`, so a crash after creation never
                    // loses track of them. Dispatch starts only afterwards.
                    let isolated = if step.isolation == WorkflowIsolation::Worktree {
                        Some(self.provision_step(step, &resolved, &mut journal).await)
                    } else {
                        None
                    };
                    if let Err(error) = write_journal_atomic(&self.journal_dir, &mut journal) {
                        // The new worktrees are not in any persisted journal.
                        // Nothing was dispatched into them, so settle them
                        // now: an untouched tree is removed instead of leaked.
                        if let Some(targets) = isolated {
                            settle_isolated(self.worktree_provisioner.clone(), targets).await;
                        }
                        return Err(error);
                    }
                    self.emit(StepEvent::Started {
                        step_id: step_id.clone(),
                    });
                    running.insert(step_id.clone());

                    let dispatcher = Arc::clone(&self.dispatcher);
                    let resolver = Arc::clone(&self.resolver);
                    let provisioner = self.worktree_provisioner.clone();
                    let cancel = cancel.clone();
                    let task = task_for_step(step, prompt, self.harness_lifecycle_reporter.clone());
                    futures.push(async move {
                        let _permit = permit;
                        let started = std::time::Instant::now();
                        let (result, settlements) = match isolated {
                            None => (
                                run_step_dispatch(dispatcher, resolver, task, resolved, cancel)
                                    .await,
                                Vec::new(),
                            ),
                            Some(targets) => {
                                let result = run_isolated_dispatch(
                                    dispatcher, resolver, task, resolved, &targets, cancel,
                                )
                                .await;
                                // Settlement runs after every dispatch outcome,
                                // including cancellation and errors.
                                (result, settle_isolated(provisioner, targets).await)
                            }
                        };
                        FinishedStep {
                            step_id,
                            duration: started.elapsed(),
                            result,
                            settlements,
                        }
                    });
                }
            }

            if running.is_empty() {
                // The state machine moved (the failed step is terminal) and
                // abort was not requested. Take another pass at the ready
                // set. A later pass with this flag still false exits below.
                if render_continue_advanced && !aborting {
                    continue;
                }
                break;
            }

            let Some(finished) = futures.next().await else {
                break;
            };
            running.remove(&finished.step_id);
            if let Some(state) = journal.steps.get_mut(&finished.step_id) {
                for (entry, settlement) in &finished.settlements {
                    if let Some(worktree) = state.worktrees.get_mut(*entry) {
                        worktree.apply(settlement);
                    }
                }
            }

            match finished.result {
                StepDispatchResult::Succeeded {
                    run_ids,
                    output,
                    outputs,
                } => {
                    completed.insert(finished.step_id.clone());
                    terminal.insert(finished.step_id.clone());
                    if let Some(state) = journal.steps.get_mut(&finished.step_id) {
                        state.status = JournalStepStatus::Success;
                        state.run_ids = run_ids;
                        state.output = output;
                        state.outputs = outputs;
                        state.error = None;
                    }
                    write_journal_atomic(&self.journal_dir, &mut journal)?;
                    self.emit(StepEvent::Succeeded {
                        step_id: finished.step_id,
                        duration: finished.duration,
                    });
                }
                StepDispatchResult::Failed {
                    run_ids,
                    output,
                    outputs,
                    error,
                    cancelled,
                } => {
                    let on_error = step_by_id
                        .get(&finished.step_id)
                        .map(|step| step.on_error)
                        .unwrap_or(OnError::Abort);
                    self.settle_step_failure(
                        StepFailureSettlement {
                            step_id: &finished.step_id,
                            run_ids,
                            output,
                            outputs,
                            error,
                            cancelled,
                            duration: finished.duration,
                            on_error,
                        },
                        &mut StepFailureScope {
                            journal: &mut journal,
                            validated,
                            completed: &completed,
                            terminal: &mut terminal,
                            running: &running,
                            had_failures: &mut had_failures,
                            aborting: &mut aborting,
                        },
                    )?;
                }
            }
        }

        if cancel.is_cancelled() {
            self.mark_unscheduled_terminal(
                &mut journal,
                &terminal,
                &running,
                JournalStepStatus::Cancelled,
                "cancelled by caller",
            )?;
            journal.status = WorkflowRunStatus::Cancelled;
        } else if journal
            .steps
            .values()
            .any(|step| step.status == JournalStepStatus::Cancelled)
        {
            journal.status = WorkflowRunStatus::Cancelled;
        } else if aborting
            && journal
                .steps
                .values()
                .any(|step| step.status == JournalStepStatus::Failed)
        {
            journal.status = WorkflowRunStatus::Failed;
        } else if had_failures
            || journal.steps.values().any(|step| {
                matches!(
                    step.status,
                    JournalStepStatus::Failed | JournalStepStatus::Skipped
                )
            })
        {
            journal.status = WorkflowRunStatus::CompletedWithFailures;
        } else {
            journal.status = WorkflowRunStatus::Completed;
        }

        write_journal_atomic(&self.journal_dir, &mut journal)?;
        Ok(WorkflowOutcome {
            wf_run_id: journal.wf_run_id.clone(),
            status: journal.status,
            journal_path: journal_path(&self.journal_dir, &journal.wf_run_id),
            journal,
        })
    }

    fn settle_step_failure(
        &self,
        failure: StepFailureSettlement<'_>,
        scope: &mut StepFailureScope<'_>,
    ) -> WorkflowResult<()> {
        let StepFailureSettlement {
            step_id,
            run_ids,
            output,
            outputs,
            error,
            cancelled,
            duration,
            on_error,
        } = failure;
        *scope.had_failures = true;
        scope.terminal.insert(step_id.to_string());
        if cancelled {
            *scope.aborting = true;
        }
        if let Some(state) = scope.journal.steps.get_mut(step_id) {
            state.status = if cancelled {
                JournalStepStatus::Cancelled
            } else {
                JournalStepStatus::Failed
            };
            state.run_ids = run_ids;
            state.output = output;
            state.outputs = outputs;
            state.error = Some(error.clone());
        }
        if cancelled || on_error == OnError::Abort {
            *scope.aborting = true;
            self.mark_unscheduled_terminal(
                scope.journal,
                scope.terminal,
                scope.running,
                if cancelled {
                    JournalStepStatus::Cancelled
                } else {
                    JournalStepStatus::Skipped
                },
                if cancelled {
                    "cancelled by caller"
                } else {
                    "workflow aborted after failed step"
                },
            )?;
        } else {
            let skipped = skip_dependents(
                step_id,
                scope.validated,
                scope.completed,
                scope.terminal,
                scope.running,
            );
            for skipped_id in skipped {
                if let Some(state) = scope.journal.steps.get_mut(&skipped_id) {
                    state.status = JournalStepStatus::Skipped;
                    state.error = Some(format!("dependency `{step_id}` failed"));
                }
                scope.terminal.insert(skipped_id.clone());
                self.emit(StepEvent::Skipped {
                    step_id: skipped_id,
                    reason: format!("dependency `{step_id}` failed"),
                });
            }
        }
        write_journal_atomic(&self.journal_dir, scope.journal)?;
        if cancelled {
            self.emit(StepEvent::Cancelled {
                step_id: step_id.to_string(),
                duration,
            });
        } else {
            self.emit(StepEvent::Failed {
                step_id: step_id.to_string(),
                duration,
                error,
            });
        }
        Ok(())
    }

    fn emit(&self, event: StepEvent) {
        if let Some(observer) = self.observer.as_ref() {
            observer.on_event(event);
        }
    }

    fn cancel_pending(
        &self,
        journal: &mut WorkflowJournal,
        terminal: &BTreeSet<String>,
        running: &BTreeSet<String>,
        reason: &str,
    ) -> WorkflowResult<()> {
        self.mark_unscheduled_terminal(
            journal,
            terminal,
            running,
            JournalStepStatus::Cancelled,
            reason,
        )
    }

    fn mark_unscheduled_terminal(
        &self,
        journal: &mut WorkflowJournal,
        terminal: &BTreeSet<String>,
        running: &BTreeSet<String>,
        status: JournalStepStatus,
        reason: &str,
    ) -> WorkflowResult<()> {
        for (id, state) in &mut journal.steps {
            if terminal.contains(id)
                || running.contains(id)
                || state.status == JournalStepStatus::Success
            {
                continue;
            }
            state.status = status;
            state.error = Some(reason.to_string());
            match status {
                JournalStepStatus::Skipped => self.emit(StepEvent::Skipped {
                    step_id: id.clone(),
                    reason: reason.to_string(),
                }),
                JournalStepStatus::Cancelled => self.emit(StepEvent::Cancelled {
                    step_id: id.clone(),
                    duration: Duration::ZERO,
                }),
                JournalStepStatus::Pending
                | JournalStepStatus::Running
                | JournalStepStatus::Success
                | JournalStepStatus::Failed => {}
            }
        }
        Ok(())
    }
}

fn validate_and_migrate_resume_hash(
    journal: &mut WorkflowJournal,
    expected_source_sha256: &str,
    workflow: &Workflow,
) -> WorkflowResult<()> {
    let matches_v1 = journal.file_sha256 == expected_source_sha256;
    let matches_legacy = workflow
        .legacy_file_sha256
        .as_deref()
        .is_some_and(|legacy| journal.file_sha256 == legacy);
    if !matches_v1 && !matches_legacy {
        return Err(WorkflowError::WorkflowHashChanged {
            expected: journal.file_sha256.clone(),
            actual: expected_source_sha256.to_string(),
        });
    }
    // A legacy hash is accepted only after exact comparison. The caller writes
    // this mutation with the first atomic resume rewrite; new journals always
    // start on v1.
    journal.file_sha256 = expected_source_sha256.to_string();
    Ok(())
}

fn validate_journal_plan_binding(
    journal: &WorkflowJournal,
    plan: &WorkflowPlan,
) -> WorkflowResult<()> {
    plan.verify()?;
    if journal.file_sha256 != plan.source_sha256 {
        return Err(WorkflowError::WorkflowHashChanged {
            expected: journal.file_sha256.clone(),
            actual: plan.source_sha256.clone(),
        });
    }
    let Some(expected) = journal.plan_sha256.as_deref() else {
        return Err(WorkflowError::validation(vec![
            "workflow journal is not bound to a plan digest".into(),
        ]));
    };
    if expected != plan.plan_sha256 {
        return Err(WorkflowError::validation(vec![
            "workflow plan digest changed for continuation".into(),
        ]));
    }
    Ok(())
}

fn validate_replay_source_shape(
    source: &WorkflowJournal,
    plan: &WorkflowPlan,
) -> WorkflowResult<()> {
    let expected = plan
        .steps
        .iter()
        .map(|step| step.id.as_str())
        .collect::<BTreeSet<_>>();
    let actual = source
        .steps
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    if expected != actual {
        return Err(WorkflowError::validation(vec![
            "workflow replay source step set does not match the bound plan".into(),
        ]));
    }
    Ok(())
}

fn copy_replay_prefix(
    source: &WorkflowJournal,
    plan: &WorkflowPlan,
    validated: &ValidatedWorkflow,
    target: &mut WorkflowJournal,
) -> WorkflowResult<Vec<String>> {
    let steps = plan
        .steps
        .iter()
        .map(|step| (step.id.as_str(), step))
        .collect::<BTreeMap<_, _>>();
    let mut reused = BTreeSet::new();
    let mut reused_ids = Vec::new();

    for id in &validated.topo_order {
        let Some(plan_step) = steps.get(id.as_str()) else {
            return Err(WorkflowError::validation(vec![
                "workflow replay validation returned an unknown step".into(),
            ]));
        };
        let Some(source_step) = source.steps.get(id) else {
            return Err(WorkflowError::validation(vec![
                "workflow replay source is missing a planned step".into(),
            ]));
        };
        let dependency_closed = plan_step.needs.iter().all(|need| reused.contains(need));
        let fan_out_all_succeeded = source_step
            .outputs
            .as_ref()
            .is_none_or(|outputs| !outputs.is_empty() && outputs.iter().all(|output| output.ok));
        if source_step.status != JournalStepStatus::Success
            || source_step.error.is_some()
            || !dependency_closed
            || !fan_out_all_succeeded
        {
            break;
        }
        target.steps.insert(id.clone(), source_step.clone());
        reused.insert(id.clone());
        reused_ids.push(id.clone());
    }
    Ok(reused_ids)
}

fn replay_steps_digest(
    journal: &WorkflowJournal,
    reused_step_ids: &[String],
) -> WorkflowResult<String> {
    let steps = reused_step_ids
        .iter()
        .map(|id| (id, journal.steps.get(id)))
        .collect::<Vec<_>>();
    let wire = serde_json::to_vec(&steps).map_err(|_| {
        WorkflowError::validation(vec![
            "workflow replay evidence could not be serialized".into(),
        ])
    })?;
    let digest = Sha256::digest(wire);
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    Ok(out)
}

fn migrate_or_validate_plan_binding(
    journal: &mut WorkflowJournal,
    plan: &WorkflowPlan,
) -> WorkflowResult<()> {
    plan.verify()?;
    match journal.plan_sha256.as_deref() {
        Some(expected) if expected != plan.plan_sha256 => Err(WorkflowError::validation(vec![
            "workflow plan digest changed for continuation".into(),
        ])),
        Some(_) => Ok(()),
        None => {
            journal.plan_sha256 = Some(plan.plan_sha256.clone());
            Ok(())
        }
    }
}

const PROMPT_RENDER_FAILURE: &str = "workflow step prompt could not be rendered";

/// Journal text for a prompt that failed to render.
///
/// Unknown placeholders quote the raw template span, so that text can carry
/// the prompt body. Only a locator sentence whose quoted token is a short
/// step id or variable name is kept, plus the fixed over-budget sentence from
/// [`rendered_prompt_budget_exceeded_message`]. Every other problem, including
/// a mixed report, falls back to `PROMPT_RENDER_FAILURE`.
fn prompt_render_failure_error(error: &WorkflowError) -> String {
    let WorkflowError::Validation(report) = error else {
        return PROMPT_RENDER_FAILURE.to_string();
    };
    if report.problems.is_empty()
        || report
            .problems
            .iter()
            .any(|problem| !render_locator_is_safe(problem))
    {
        return PROMPT_RENDER_FAILURE.to_string();
    }
    report.problems.join("; ")
}

fn render_locator_is_safe(problem: &str) -> bool {
    if problem.contains('\n') || problem.contains('\r') || problem.len() > 256 {
        return false;
    }
    problem == rendered_prompt_budget_exceeded_message()
        || locator_token(problem, "workflow step `", "` has no recorded output").is_some()
        || locator_token(problem, "unknown workflow step `", "`").is_some()
        || locator_token(problem, "unknown workflow variable `", "`").is_some()
        || problem == "template has an unclosed placeholder"
}

fn locator_token<'a>(problem: &'a str, prefix: &str, suffix: &str) -> Option<&'a str> {
    let name = problem.strip_prefix(prefix)?.strip_suffix(suffix)?;
    if name.is_empty() || name.len() > 128 {
        return None;
    }
    if name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        Some(name)
    } else {
        None
    }
}

struct StepFailureScope<'a> {
    journal: &'a mut WorkflowJournal,
    validated: &'a ValidatedWorkflow,
    completed: &'a BTreeSet<String>,
    terminal: &'a mut BTreeSet<String>,
    running: &'a BTreeSet<String>,
    had_failures: &'a mut bool,
    aborting: &'a mut bool,
}

struct StepFailureSettlement<'a> {
    step_id: &'a str,
    run_ids: Vec<String>,
    output: Option<String>,
    outputs: Option<Vec<JournalTargetOutput>>,
    error: String,
    cancelled: bool,
    duration: Duration,
    on_error: OnError,
}

struct FinishedStep {
    step_id: String,
    duration: Duration,
    result: StepDispatchResult,
    /// Journal worktree entry index and its settlement.
    settlements: Vec<(usize, WorktreeSettlement)>,
}

/// One fan-out position of an isolated step.
enum IsolatedTarget {
    Ready {
        worktree: ProvisionedWorktree,
        /// Index into the step's journal `worktrees`.
        entry: usize,
    },
    Failed(String),
}

/// How many existing paths a provisioning attempt may skip. A path can exist
/// without a journal entry only after a crash between creation and the
/// journal write; that tree is left alone and a later attempt number is used.
const MAX_WORKTREE_ATTEMPT_SKIPS: u32 = 8;

impl WorkflowEngine {
    async fn provision_step(
        &self,
        step: &WorkflowPlanStep,
        resolved: &ResolvedStepTargets,
        journal: &mut WorkflowJournal,
    ) -> Vec<IsolatedTarget> {
        let names = match resolved {
            ResolvedStepTargets::Single { target, .. } => vec![target.clone()],
            ResolvedStepTargets::FanOut { targets, .. } => targets.clone(),
        };
        let failed = |message: &str| {
            names
                .iter()
                .map(|_| IsolatedTarget::Failed(message.to_string()))
                .collect::<Vec<_>>()
        };
        let Some(provisioner) = self.worktree_provisioner.clone() else {
            return failed("worktree isolation failed: no worktree provisioner is configured");
        };
        let Ok(current_dir) = std::env::current_dir() else {
            return failed(
                "worktree isolation failed [not_a_repository]: current directory is unavailable",
            );
        };
        let source = match step.workdir.as_deref() {
            Some(workdir) => current_dir.join(workdir),
            None => current_dir,
        };
        let wf_run_id = journal.wf_run_id.clone();
        let Some(state) = journal.steps.get_mut(&step.id) else {
            return failed("worktree isolation failed: step is missing from the journal");
        };
        let first_attempt = state.next_worktree_attempt();
        let mut base = step
            .isolation_base
            .clone()
            .unwrap_or_else(|| WORKTREE_DEFAULT_BASE.to_string());
        let mut targets = Vec::with_capacity(names.len());
        for (index, name) in names.iter().enumerate() {
            let outcome = provision_one(
                Arc::clone(&provisioner),
                wf_run_id.clone(),
                step.order,
                u32::try_from(index).unwrap_or(u32::MAX),
                first_attempt,
                source.clone(),
                base.clone(),
            )
            .await;
            match outcome {
                Ok((attempt, worktree)) => {
                    // Resolve the base once per step: later targets branch
                    // from the exact commit the first one used.
                    base.clone_from(&worktree.base_sha);
                    state
                        .worktrees
                        .push(JournalWorktree::active(name.clone(), attempt, &worktree));
                    targets.push(IsolatedTarget::Ready {
                        worktree,
                        entry: state.worktrees.len() - 1,
                    });
                }
                Err(ProvisionFailure { message, left }) => {
                    // A worktree that could be neither finished nor removed
                    // is recorded, so it is reported and never reused.
                    if let Some((attempt, error)) = left
                        && let Some(entry) =
                            JournalWorktree::left_in_place(name.clone(), attempt, &error)
                    {
                        state.worktrees.push(entry);
                    }
                    targets.push(IsolatedTarget::Failed(message));
                }
            }
        }
        targets
    }
}

/// Why a target got no worktree. `left` carries the attempt and error of a
/// worktree that provisioning created but could not remove again.
struct ProvisionFailure {
    message: String,
    left: Option<(u32, WorktreeError)>,
}

/// Provision on a spawned task so it progresses even while the engine loop
/// is not polling other step futures that may hold the provisioner's lock.
async fn provision_one(
    provisioner: Arc<dyn WorktreeProvisioner>,
    wf_run_id: WorkflowRunId,
    step_order: u32,
    target_index: u32,
    first_attempt: u32,
    source: PathBuf,
    base: String,
) -> Result<(u32, ProvisionedWorktree), ProvisionFailure> {
    let handle = tokio::spawn(async move {
        let mut attempt = first_attempt;
        loop {
            let request = WorktreeRequest {
                wf_run_id: &wf_run_id,
                step_order,
                target_index,
                attempt,
                source_workdir: &source,
                base: &base,
            };
            match provisioner.provision(request).await {
                Ok(worktree) => return Ok((attempt, worktree)),
                Err(WorktreeError::PathExists)
                    if attempt < first_attempt.saturating_add(MAX_WORKTREE_ATTEMPT_SKIPS) =>
                {
                    attempt = attempt.saturating_add(1);
                }
                Err(error) => {
                    let message =
                        format!("worktree isolation failed [{}]: {error}", error.as_str());
                    let left = matches!(error, WorktreeError::LeftInPlace { .. })
                        .then_some((attempt, error));
                    return Err(ProvisionFailure { message, left });
                }
            }
        }
    });
    handle.await.unwrap_or_else(|_| {
        Err(ProvisionFailure {
            message: "worktree isolation failed [add_failed]: provisioner task ended unexpectedly"
                .into(),
            left: None,
        })
    })
}

/// Settle every created worktree. A missing provisioner or a failed settle
/// task keeps the tree.
async fn settle_isolated(
    provisioner: Option<Arc<dyn WorktreeProvisioner>>,
    targets: Vec<IsolatedTarget>,
) -> Vec<(usize, WorktreeSettlement)> {
    let mut settlements = Vec::new();
    for target in targets {
        let IsolatedTarget::Ready { worktree, entry } = target else {
            continue;
        };
        let unknown = WorktreeSettlement::kept(WorktreeKeptReason::UnknownState, None);
        let settlement = match provisioner.clone() {
            // Spawned for the same reason as provisioning: it must finish and
            // release the provisioner lock even when this future is idle.
            Some(provisioner) => tokio::spawn(async move { provisioner.settle(&worktree).await })
                .await
                .unwrap_or(unknown),
            None => unknown,
        };
        settlements.push((entry, settlement));
    }
    settlements
}

async fn run_isolated_dispatch(
    dispatcher: Arc<Dispatcher>,
    resolver: Arc<dyn TargetResolver>,
    task: TaskSpec,
    resolved: ResolvedStepTargets,
    targets: &[IsolatedTarget],
    cancel: CancellationToken,
) -> StepDispatchResult {
    let mismatch = || StepDispatchResult::Failed {
        run_ids: Vec::new(),
        output: None,
        outputs: None,
        error: "worktree isolation produced an unexpected target count".into(),
        cancelled: false,
    };
    match resolved {
        ResolvedStepTargets::Single { .. } => match targets {
            [IsolatedTarget::Ready { worktree, .. }] => {
                let mut task = task;
                task.workdir = Some(worktree.path.clone());
                run_step_dispatch(dispatcher, resolver, task, resolved, cancel).await
            }
            [IsolatedTarget::Failed(message)] => StepDispatchResult::Failed {
                run_ids: Vec::new(),
                output: None,
                outputs: None,
                error: message.clone(),
                cancelled: false,
            },
            _ => mismatch(),
        },
        ResolvedStepTargets::FanOut {
            targets: names,
            chains,
        } => {
            if chains.len() != targets.len() || names.len() != targets.len() {
                return mismatch();
            }
            // One task per target: each carries its own workdir, so the
            // shared-task broadcast cannot be used here. Results stay aligned
            // with the input order.
            let permits = Arc::new(Semaphore::new(DEFAULT_BROADCAST_CONCURRENCY));
            let dispatches = chains.into_iter().zip(targets).map(|(chain, target)| {
                let dispatcher = Arc::clone(&dispatcher);
                let permits = Arc::clone(&permits);
                let cancel = cancel.clone();
                let mut task = task.clone();
                let workdir = match target {
                    IsolatedTarget::Ready { worktree, .. } => Ok(worktree.path.clone()),
                    IsolatedTarget::Failed(message) => Err(message.clone()),
                };
                async move {
                    let workdir =
                        workdir.map_err(|message| VyaneError::new(ErrorKind::Io, message))?;
                    task.workdir = Some(workdir);
                    let _permit = permits.acquire().await.ok();
                    dispatcher.dispatch(&task, chain, cancel).await
                }
            });
            let results = join_all(dispatches).await;
            fan_out_result(names, results)
        }
    }
}

enum StepDispatchResult {
    Succeeded {
        run_ids: Vec<String>,
        output: Option<String>,
        outputs: Option<Vec<JournalTargetOutput>>,
    },
    Failed {
        run_ids: Vec<String>,
        output: Option<String>,
        outputs: Option<Vec<JournalTargetOutput>>,
        error: String,
        cancelled: bool,
    },
}

async fn run_step_dispatch(
    dispatcher: Arc<Dispatcher>,
    resolver: Arc<dyn TargetResolver>,
    mut task: TaskSpec,
    resolved: ResolvedStepTargets,
    cancel: CancellationToken,
) -> StepDispatchResult {
    match resolved {
        ResolvedStepTargets::Single { target, chain } => {
            let chain = match chain {
                Some(chain) => chain,
                None => match resolver.resolve_for_task(&target, &mut task) {
                    Ok(chain) if !chain.is_empty() => chain,
                    Ok(_) => {
                        return StepDispatchResult::Failed {
                            run_ids: Vec::new(),
                            output: None,
                            outputs: None,
                            error: format!("deferred target `{target}` resolved to an empty chain"),
                            cancelled: false,
                        };
                    }
                    Err(error) => {
                        return StepDispatchResult::Failed {
                            run_ids: Vec::new(),
                            output: None,
                            outputs: None,
                            error: error.to_string(),
                            cancelled: error.kind == vyane_core::ErrorKind::Cancelled,
                        };
                    }
                },
            };
            match dispatcher.dispatch(&task, chain, cancel).await {
                Ok(outcome) if outcome.record.status == RunStatus::Success => {
                    StepDispatchResult::Succeeded {
                        run_ids: vec![outcome.record.run_id],
                        output: outcome.output,
                        outputs: None,
                    }
                }
                Ok(outcome) => StepDispatchResult::Failed {
                    run_ids: vec![outcome.record.run_id],
                    output: outcome.output,
                    outputs: None,
                    cancelled: outcome.record.status == RunStatus::Cancelled,
                    error: outcome.record.error.unwrap_or_else(|| {
                        format!("dispatch ended with {:?}", outcome.record.status)
                    }),
                },
                Err(error) => StepDispatchResult::Failed {
                    run_ids: Vec::new(),
                    output: None,
                    outputs: None,
                    error: error.to_string(),
                    cancelled: error.kind == vyane_core::ErrorKind::Cancelled,
                },
            }
        }
        ResolvedStepTargets::FanOut { targets, chains } => {
            let results = dispatcher.broadcast(&task, chains, cancel).await;
            fan_out_result(targets, results)
        }
    }
}

fn fan_out_result(
    targets: Vec<String>,
    results: Vec<vyane_core::Result<DispatchOutcome>>,
) -> StepDispatchResult {
    let mut run_ids = Vec::new();
    let mut outputs = Vec::with_capacity(results.len());
    let mut success_count = 0usize;
    let mut errors = Vec::new();
    let mut cancelled = false;
    for (target, result) in targets.into_iter().zip(results) {
        match result {
            Ok(outcome) => {
                run_ids.push(outcome.record.run_id.clone());
                let ok = outcome.record.status == RunStatus::Success;
                if ok {
                    success_count += 1;
                }
                if outcome.record.status == RunStatus::Cancelled {
                    cancelled = true;
                }
                if !ok {
                    errors.push(format!(
                        "{target}: {}",
                        outcome.record.error.as_deref().unwrap_or("dispatch failed")
                    ));
                }
                outputs.push(JournalTargetOutput {
                    target,
                    ok,
                    output: ok.then_some(outcome.output).flatten(),
                });
            }
            Err(error) => {
                if error.kind == vyane_core::ErrorKind::Cancelled {
                    cancelled = true;
                }
                errors.push(format!("{target}: {error}"));
                outputs.push(JournalTargetOutput {
                    target,
                    ok: false,
                    output: None,
                });
            }
        }
    }
    if success_count > 0 {
        StepDispatchResult::Succeeded {
            run_ids,
            output: None,
            outputs: Some(outputs),
        }
    } else {
        StepDispatchResult::Failed {
            run_ids,
            output: None,
            outputs: Some(outputs),
            error: if errors.is_empty() {
                "fan_out produced no successful targets".to_string()
            } else {
                errors.join("; ")
            },
            cancelled,
        }
    }
}

fn task_for_step(
    step: &WorkflowPlanStep,
    prompt: String,
    harness_lifecycle_reporter: Option<HarnessLifecycleReporter>,
) -> TaskSpec {
    let mut task = TaskSpec::new(prompt).with_sandbox(step.sandbox);
    task.system = step.system.clone();
    task.workdir = step.workdir.as_ref().map(PathBuf::from);
    task.timeout = step.timeout.and_then(|timeout| timeout.to_duration().ok());
    task.harness_lifecycle_reporter = harness_lifecycle_reporter;
    task.labels
        .insert("workflow.step".to_string(), step.id.clone());
    step.route.apply_to_labels(&mut task.labels);
    task
}

fn ready_steps(
    validated: &ValidatedWorkflow,
    completed: &BTreeSet<String>,
    terminal: &BTreeSet<String>,
    running: &BTreeSet<String>,
    order_index: &BTreeMap<String, usize>,
) -> Vec<String> {
    let mut ready = Vec::new();
    for id in &validated.topo_order {
        if terminal.contains(id) || running.contains(id) {
            continue;
        }
        let needs_done = validated
            .dependencies
            .get(id)
            .map(|needs| needs.iter().all(|need| completed.contains(need)))
            .unwrap_or(true);
        if needs_done {
            ready.push(id.clone());
        }
    }
    ready.sort_by_key(|id| order_index.get(id).copied().unwrap_or(usize::MAX));
    ready
}

fn skip_dependents(
    failed_id: &str,
    validated: &ValidatedWorkflow,
    completed: &BTreeSet<String>,
    terminal: &mut BTreeSet<String>,
    running: &BTreeSet<String>,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut queue = VecDeque::new();
    if let Some(children) = validated.dependents.get(failed_id) {
        for child in children {
            queue.push_back(child.clone());
        }
    }
    while let Some(id) = queue.pop_front() {
        if completed.contains(&id) || running.contains(&id) || !terminal.insert(id.clone()) {
            continue;
        }
        out.push(id.clone());
        if let Some(children) = validated.dependents.get(&id) {
            for child in children {
                queue.push_back(child.clone());
            }
        }
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::template::rendered_prompt_budget_exceeded_message;

    fn workflow(v1: &str, legacy: Option<&str>) -> Workflow {
        Workflow {
            name: "hash-migration".into(),
            description: None,
            max_concurrency: 1,
            steps: Vec::new(),
            file_path: PathBuf::from("workflow.toml"),
            legacy_file_sha256: legacy.map(str::to_string),
            file_sha256: v1.into(),
        }
    }

    #[test]
    fn exact_legacy_resume_hash_is_migrated_to_v1() {
        let workflow = workflow("v1-hash", Some("legacy-hash"));
        let directory = tempfile::tempdir().unwrap();
        let run_id = WorkflowRunId::generate();
        let mut journal = WorkflowJournal::new_with_id(run_id.clone(), &workflow, BTreeMap::new());
        journal.file_sha256 = "legacy-hash".into();
        write_journal_create_atomic(directory.path(), &mut journal).unwrap();

        let mut journal = read_journal(directory.path(), run_id.as_str()).unwrap();

        validate_and_migrate_resume_hash(&mut journal, "v1-hash", &workflow).unwrap();
        write_journal_atomic(directory.path(), &mut journal).unwrap();
        let persisted = read_journal(directory.path(), run_id.as_str()).unwrap();

        assert_eq!(journal.file_sha256, "v1-hash");
        assert_eq!(persisted.file_sha256, "v1-hash");
    }

    #[test]
    fn resume_hash_never_accepts_an_unrelated_or_missing_legacy_hash() {
        for legacy in [Some("different-legacy"), None] {
            let workflow = workflow("v1-hash", legacy);
            let mut journal =
                WorkflowJournal::new_with_id(WorkflowRunId::generate(), &workflow, BTreeMap::new());
            journal.file_sha256 = "old-journal-hash".into();

            let error =
                validate_and_migrate_resume_hash(&mut journal, "v1-hash", &workflow).unwrap_err();

            assert!(matches!(error, WorkflowError::WorkflowHashChanged { .. }));
            assert_eq!(journal.file_sha256, "old-journal-hash");
        }
    }

    #[test]
    fn prompt_budget_failure_keeps_the_structured_reason() {
        let reason = rendered_prompt_budget_exceeded_message();
        let error = WorkflowError::validation(vec![reason.clone()]);
        assert_eq!(prompt_render_failure_error(&error), reason);
    }

    #[test]
    fn prompt_budget_failure_drops_a_sentence_that_is_not_exact() {
        let error = WorkflowError::validation(vec![format!(
            "{}\nsecret-body",
            rendered_prompt_budget_exceeded_message()
        )]);
        assert_eq!(prompt_render_failure_error(&error), PROMPT_RENDER_FAILURE);

        let mixed = WorkflowError::validation(vec![
            rendered_prompt_budget_exceeded_message(),
            "template has an unclosed placeholder and also secret-body".into(),
        ]);
        assert_eq!(prompt_render_failure_error(&mixed), PROMPT_RENDER_FAILURE);
    }
}
