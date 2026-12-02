//! The scheduling state machine.
//!
//! Each [`Engine::tick`] does four things, in an order that matters:
//!
//! 1. **Queue manual fires** from the control endpoint.
//! 2. **Detect due occurrences** for every valid task, firing a missed one if
//!    it is still inside its catch-up window and recording it as missed if
//!    not. All of this happens before any dispatch decision, so a dependent
//!    job can see that its upstream has just come due in the same tick.
//! 3. **Advance everything in flight**: find runs that were dispatched without
//!    an id, follow tracked runs to completion, classify how they ended, and
//!    retry the ones GitHub broke.
//! 4. **Dispatch waiting occurrences**, oldest first, as far as dependencies
//!    and the per-owner cap allow.
//!
//! The engine owns no clock and no transport: `now` is passed in and GitHub is
//! a [`SchedulerApi`], so every decision is testable against a scripted fake.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    time::Duration,
};

use jiff::{SignedDuration, Timestamp};
use serde::Serialize;
use tracing::{debug, info, warn};

use super::{
    api::{ApiError, DispatchOutcome, PullInfo, RunInfo, RunStatus, SchedulerApi},
    config::{JobConfig, Mode, RepoPattern, SchedulerConfig},
    cron::Schedule,
    state::{Current, Outcome, Phase, Store, TaskKey, TaskState},
};

/// How often a task's repository and workflow are re-validated.
const VALIDATION_INTERVAL: SignedDuration = SignedDuration::from_hours(1);

/// How long to look for a run after a dispatch that did not return one.
/// GitHub creates the run within seconds; three minutes is generous.
const LOCATE_WINDOW: SignedDuration = SignedDuration::from_mins(3);

/// Slack when matching a run's `created_at` against the dispatch time, for
/// clock skew between this host and GitHub.
const CLOCK_SKEW: SignedDuration = SignedDuration::from_secs(30);

/// The longest a dry run waits for GitHub's own scheduled run. Capped per job
/// at its interval, so an hourly job does not attribute the next hour's run to
/// this one.
const MAX_OBSERVE_WINDOW: Duration = Duration::from_secs(24 * 3600);

/// Whether a task can be scheduled, and if not, why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Validation {
    /// Not checked yet, or the last check failed transiently.
    Pending,
    Valid {
        git_ref: String,
        /// The file's own `schedule:` crons, still present until they are
        /// removed in favour of this scheduler.
        github_crons: Vec<String>,
    },
    Invalid {
        reason: InvalidReason,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InvalidReason {
    RepoArchived,
    RepoUnreadable,
    WorkflowMissing,
    WorkflowDisabled,
    NoWorkflowDispatch,
}

impl InvalidReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RepoArchived => "repo_archived",
            Self::RepoUnreadable => "repo_unreadable",
            Self::WorkflowMissing => "workflow_missing",
            Self::WorkflowDisabled => "workflow_disabled",
            Self::NoWorkflowDispatch => "no_workflow_dispatch",
        }
    }
}

impl Validation {
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Valid { .. } => "valid",
            Self::Invalid { reason } => reason.as_str(),
        }
    }
}

/// A known task: a job applied to one repository.
#[derive(Debug, Clone)]
struct Task {
    job: usize,
    /// `owner/name` as configured or discovered, for API paths.
    repo: String,
    /// Came from an `owner/*` expansion. A missing workflow file then means
    /// "this repository is not part of the job" rather than a misconfiguration.
    from_wildcard: bool,
    validation: Validation,
    validated_at: Option<Timestamp>,
}

/// How a failed attempt is retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Retry {
    /// Dispatch a fresh run.
    Redispatch,
    /// Re-run only the failed jobs of this run, keeping the matrix entries
    /// that passed.
    Rerun { run_id: u64, next_attempt: u32 },
}

/// A repository the owner index reports, for `owner/*` expansion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedRepo {
    pub owner: String,
    pub name: String,
    pub archived: bool,
}

/// The scheduler.
#[derive(Debug)]
pub struct Engine<A> {
    config: SchedulerConfig,
    schedules: Vec<Schedule>,
    api: A,
    store: Store,
    tasks: BTreeMap<TaskKey, Task>,
    /// `owner/*` candidates whose workflow file was absent, and when that was
    /// last checked, so a repository without the workflow is not re-queried
    /// every tick.
    wildcard_misses: HashMap<TaskKey, Timestamp>,
    /// Pending manual fires.
    fires: Vec<TaskKey>,
    /// Retries scheduled for the next dispatch of a task.
    retries: HashMap<TaskKey, Retry>,
    /// Tasks whose dependencies held them back on the last tick.
    blocked: HashSet<TaskKey>,
    last_tick: Option<Timestamp>,
}

impl<A: SchedulerApi> Engine<A> {
    /// Builds the engine. `config` must already be validated; a job whose
    /// cron somehow fails to parse is dropped with a warning rather than
    /// panicking.
    #[must_use]
    pub fn new(mut config: SchedulerConfig, api: A, store: Store) -> Self {
        let mut schedules = Vec::with_capacity(config.jobs.len());
        config.jobs.retain(|job| {
            Schedule::parse(&job.cron).is_some_and(|schedule| {
                schedules.push(schedule);
                true
            }) || {
                warn!(
                    job = job.name,
                    cron = job.cron,
                    "dropping job with an unparsable cron"
                );
                false
            }
        });
        Self {
            config,
            schedules,
            api,
            store,
            tasks: BTreeMap::new(),
            wildcard_misses: HashMap::new(),
            fires: Vec::new(),
            retries: HashMap::new(),
            blocked: HashSet::new(),
            last_tick: None,
        }
    }

    #[must_use]
    pub const fn mode(&self) -> Mode {
        self.config.mode
    }

    /// Requests an immediate occurrence of `key`, dispatched for real even in
    /// dry run. Returns why it cannot be queued, if it cannot.
    ///
    /// # Errors
    /// [`FireError`] if the task is unknown, invalid, or already running.
    pub fn request_fire(&mut self, key: &TaskKey) -> Result<(), FireError> {
        let task = self.tasks.get(key).ok_or(FireError::UnknownTask)?;
        if !matches!(task.validation, Validation::Valid { .. }) {
            return Err(FireError::NotValid(task.validation.as_str()));
        }
        if self
            .store
            .tasks
            .get(key)
            .is_some_and(|state| state.current.is_some())
        {
            return Err(FireError::Busy);
        }
        if !self.fires.contains(key) {
            self.fires.push(key.clone());
        }
        Ok(())
    }

    /// Brings the task set in line with the configuration and the owner
    /// index, and re-validates tasks whose last check is older than an hour.
    ///
    /// `index` is `None` until the collector has completed a discovery sweep.
    /// Until then, `owner/*` tasks already known -- from a previous refresh --
    /// are kept as they are, and nothing remembered is pruned: right after a
    /// restart, an empty index must not read as "every fleet-wide task is
    /// gone" and discard the state of a run that is still in flight.
    pub async fn refresh_tasks(&mut self, now: Timestamp, index: Option<&[IndexedRepo]>) {
        self.wildcard_misses
            .retain(|_, at| now.duration_since(*at) < VALIDATION_INTERVAL);

        let mut wanted: BTreeMap<TaskKey, (usize, String, bool)> = BTreeMap::new();
        for (job_index, job) in self.config.jobs.iter().enumerate() {
            for pattern in job.patterns() {
                match pattern {
                    RepoPattern::Exact(repo) => {
                        wanted.insert(TaskKey::new(&job.name, &repo), (job_index, repo, false));
                    }
                    RepoPattern::Owner(owner) => {
                        let Some(index) = index else {
                            for (key, task) in &self.tasks {
                                if task.job == job_index && task.from_wildcard {
                                    wanted
                                        .insert(key.clone(), (job_index, task.repo.clone(), true));
                                }
                            }
                            continue;
                        };
                        for entry in index
                            .iter()
                            .filter(|e| e.owner.eq_ignore_ascii_case(&owner) && !e.archived)
                        {
                            let repo = format!("{}/{}", entry.owner, entry.name);
                            let key = TaskKey::new(&job.name, &repo);
                            if self.config.job_covers(job, &repo)
                                && !self.wildcard_misses.contains_key(&key)
                            {
                                wanted.entry(key).or_insert((job_index, repo, true));
                            }
                        }
                    }
                }
            }
        }

        self.tasks.retain(|key, _| wanted.contains_key(key));
        for (key, (job, repo, from_wildcard)) in &wanted {
            self.tasks.entry(key.clone()).or_insert_with(|| Task {
                job: *job,
                repo: repo.clone(),
                from_wildcard: *from_wildcard,
                validation: Validation::Pending,
                validated_at: None,
            });
        }
        if index.is_some() {
            let live: HashSet<&TaskKey> = self.tasks.keys().collect();
            self.store.tasks.retain(|key, _| live.contains(key));
        }

        let stale: Vec<TaskKey> = self
            .tasks
            .iter()
            .filter(|(_, task)| {
                task.validated_at
                    .is_none_or(|at| now.duration_since(at) >= VALIDATION_INTERVAL)
            })
            .map(|(key, _)| key.clone())
            .collect();

        for key in stale {
            self.validate(&key, now).await;
        }
    }

    async fn validate(&mut self, key: &TaskKey, now: Timestamp) {
        let Some(task) = self.tasks.get(key) else {
            return;
        };
        let Some(job) = self.config.jobs.get(task.job) else {
            return;
        };
        let repo = task.repo.clone();
        let from_wildcard = task.from_wildcard;
        let workflow = job.workflow.clone();
        let configured_ref = job.git_ref.clone();

        let validation = match self.api.repo_info(&repo).await {
            Err(ApiError::Transient(error)) => {
                debug!(repo, %error, "repository lookup failed; will retry");
                return;
            }
            Err(ApiError::Rejected(_)) => Validation::Invalid {
                reason: InvalidReason::RepoUnreadable,
            },
            Ok(info) if info.archived => Validation::Invalid {
                reason: InvalidReason::RepoArchived,
            },
            Ok(info) => match self
                .api
                .workflow_info(&repo, &info.default_branch, &workflow)
                .await
            {
                Err(ApiError::Transient(error)) => {
                    debug!(repo, workflow, %error, "workflow lookup failed; will retry");
                    return;
                }
                Err(ApiError::Rejected(_)) => Validation::Invalid {
                    reason: InvalidReason::RepoUnreadable,
                },
                Ok(None) => Validation::Invalid {
                    reason: InvalidReason::WorkflowMissing,
                },
                Ok(Some(info_wf)) if !info_wf.is_active() => Validation::Invalid {
                    reason: InvalidReason::WorkflowDisabled,
                },
                Ok(Some(info_wf)) if !info_wf.accepts_dispatch() => Validation::Invalid {
                    reason: InvalidReason::NoWorkflowDispatch,
                },
                Ok(Some(info_wf)) => Validation::Valid {
                    git_ref: configured_ref.unwrap_or(info.default_branch),
                    github_crons: info_wf.github_crons,
                },
            },
        };

        if from_wildcard
            && validation
                == (Validation::Invalid {
                    reason: InvalidReason::WorkflowMissing,
                })
        {
            // Not part of this job: the fleet-wide entry only covers the
            // repositories that actually have the workflow.
            self.tasks.remove(key);
            self.store.tasks.remove(key);
            self.wildcard_misses.insert(key.clone(), now);
            return;
        }

        if let Validation::Invalid { reason } = &validation {
            warn!(
                job = key.job,
                repo,
                reason = reason.as_str(),
                "scheduler task is invalid"
            );
        }
        if let Some(task) = self.tasks.get_mut(key) {
            task.validation = validation;
            task.validated_at = Some(now);
        }
    }

    /// Runs one scheduling pass. See the module documentation for the order.
    pub async fn tick(&mut self, now: Timestamp) {
        self.last_tick = Some(now);
        self.queue_fires(now);
        self.detect_due(now);
        self.advance(now).await;
        self.dispatch_waiting(now).await;
        if let Err(error) = self.store.save() {
            warn!(%error, "failed to persist scheduler state");
        }
    }

    fn queue_fires(&mut self, now: Timestamp) {
        for key in std::mem::take(&mut self.fires) {
            let state = self.store.tasks.entry(key.clone()).or_default();
            if state.current.is_none() {
                info!(job = key.job, repo = key.repo, "manual fire queued");
                state.current = Some(Current::new(now, true));
            }
        }
    }

    fn detect_due(&mut self, now: Timestamp) {
        for (key, task) in &self.tasks {
            if !matches!(task.validation, Validation::Valid { .. }) {
                continue;
            }
            let Some(schedule) = self.schedules.get(task.job) else {
                continue;
            };
            let Some(latest) = schedule.latest_at_or_before(now) else {
                continue;
            };
            let state = self.store.tasks.entry(key.clone()).or_default();

            let Some(handled) = state.handled_through else {
                // First sight of this task. Baselining to the latest
                // occurrence means deploying the scheduler, or adding a job,
                // never fires everything at once.
                debug!(job = key.job, repo = key.repo, %latest, "baselined new task");
                state.handled_through = Some(latest);
                continue;
            };
            if latest <= handled || state.current.is_some() {
                continue;
            }

            state.handled_through = Some(latest);
            let catch_up = self.config.catch_up_for(schedule);
            let late = now.duration_since(latest);
            if late.unsigned_abs() <= catch_up {
                state.current = Some(Current::new(latest, false));
            } else {
                warn!(
                    job = key.job,
                    repo = key.repo,
                    due = %latest,
                    "occurrence missed beyond its catch-up window; skipping"
                );
                state.last_outcome = Some(Outcome::Missed);
                state.last_finished_at = Some(now);
            }
        }
    }

    async fn advance(&mut self, now: Timestamp) {
        let keys: Vec<TaskKey> = self
            .store
            .tasks
            .iter()
            .filter(|(_, state)| state.current.is_some())
            .map(|(key, _)| key.clone())
            .collect();

        for key in keys {
            let Some(repo) = self.tasks.get(&key).map(|t| t.repo.clone()) else {
                continue;
            };
            let Some(workflow) = self.workflow_for(&key) else {
                continue;
            };
            let Some(phase) = self.current(&key).map(|c| c.phase.clone()) else {
                continue;
            };
            match phase {
                Phase::Waiting => {}
                Phase::Backoff { until } => {
                    if now >= until {
                        self.set_phase(&key, Phase::Waiting);
                    }
                }
                Phase::Locating { since } => self.locate(&key, &repo, &workflow, since, now).await,
                Phase::Tracking {
                    run_id,
                    attempt,
                    since,
                } => {
                    self.track(&key, &repo, (run_id, attempt, since), now).await;
                }
                Phase::Observing { deadline } => {
                    self.observe(&key, &repo, &workflow, deadline, now).await;
                }
            }
        }
    }

    async fn locate(
        &mut self,
        key: &TaskKey,
        repo: &str,
        workflow: &str,
        since: Timestamp,
        now: Timestamp,
    ) {
        match self.api.recent_runs(repo, workflow).await {
            Ok(runs) => {
                if let Some(run) = earliest_dispatch_since(&runs, since) {
                    info!(
                        job = key.job,
                        repo,
                        run_id = run.id,
                        "located dispatched run"
                    );
                    let (id, attempt) = (run.id, run.run_attempt);
                    self.start_tracking(key, id, attempt, now);
                    return;
                }
            }
            Err(error) => debug!(repo, %error, "could not list runs while locating"),
        }
        if now.duration_since(since) > LOCATE_WINDOW {
            warn!(job = key.job, repo, "dispatched run never appeared");
            self.retry_or_give_up(key, Retry::Redispatch, now);
        }
    }

    async fn track(
        &mut self,
        key: &TaskKey,
        repo: &str,
        (run_id, attempt, since): (u64, u32, Timestamp),
        now: Timestamp,
    ) {
        let run = match self.api.run(repo, run_id).await {
            Ok(run) => run,
            Err(error) => {
                debug!(repo, run_id, %error, "could not poll run");
                return;
            }
        };
        // A re-run keeps the run id; until GitHub reports the new attempt, the
        // conclusion on display is the one being retried.
        if run.run_attempt < attempt {
            return;
        }
        // In a dry run the only runs followed for a scheduled occurrence are
        // GitHub's own, so they are watched and never acted on.
        let observed =
            self.config.mode == Mode::DryRun && !self.current(key).is_some_and(|c| c.manual);

        match run.status {
            RunStatus::Queued => {
                if !observed
                    && now.duration_since(since).unsigned_abs() > self.config.queued_timeout
                {
                    warn!(
                        job = key.job,
                        repo, run_id, "run stuck in queue; cancelling and redispatching"
                    );
                    if let Err(error) = self.api.cancel(repo, run_id).await {
                        warn!(repo, run_id, %error, "could not cancel stuck run");
                    }
                    self.retry_or_give_up(key, Retry::Redispatch, now);
                }
            }
            RunStatus::InProgress => {}
            RunStatus::Completed => {
                let conclusion = run.conclusion.clone().unwrap_or_default();
                if observed {
                    info!(
                        job = key.job,
                        repo, run_id, conclusion, "observed GitHub's scheduled run complete"
                    );
                    self.finish(key, Outcome::ObservedGithubRun, now);
                    return;
                }
                match conclusion.as_str() {
                    "success" | "neutral" | "skipped" => self.finish(key, Outcome::Success, now),
                    "cancelled" => self.finish(key, Outcome::Cancelled, now),
                    "startup_failure" => {
                        warn!(
                            job = key.job,
                            repo, run_id, "run failed to start; redispatching"
                        );
                        self.retry_or_give_up(key, Retry::Redispatch, now);
                    }
                    "failure" => match self.api.failure_is_infrastructure(repo, run_id).await {
                        Ok(true) => {
                            warn!(
                                job = key.job,
                                repo, run_id, "run failed on GitHub's side; re-running failed jobs"
                            );
                            self.retry_or_give_up(
                                key,
                                Retry::Rerun {
                                    run_id,
                                    next_attempt: run.run_attempt.saturating_add(1),
                                },
                                now,
                            );
                        }
                        Ok(false) => self.finish(key, Outcome::Failure, now),
                        Err(error) => {
                            debug!(repo, run_id, %error, "could not classify failure; will retry");
                        }
                    },
                    _ => self.finish(key, Outcome::Failure, now),
                }
            }
        }
    }

    async fn observe(
        &mut self,
        key: &TaskKey,
        repo: &str,
        workflow: &str,
        deadline: Timestamp,
        now: Timestamp,
    ) {
        let Some(due) = self.current(key).map(|c| c.due) else {
            return;
        };
        match self.api.recent_runs(repo, workflow).await {
            Ok(runs) => {
                let github = runs
                    .iter()
                    .filter(|run| {
                        run.event == "schedule" && run.created_at >= earlier(due, CLOCK_SKEW)
                    })
                    .min_by_key(|run| run.created_at);
                if let Some(run) = github {
                    let lag = run.created_at.duration_since(due).as_secs();
                    info!(
                        job = key.job,
                        repo,
                        run_id = run.id,
                        lag_seconds = lag,
                        "observed GitHub's scheduled run"
                    );
                    let (id, attempt) = (run.id, run.run_attempt);
                    if let Some(state) = self.store.tasks.get_mut(key) {
                        state.last_github_lag_seconds = Some(lag);
                    }
                    self.start_tracking(key, id, attempt, now);
                    return;
                }
            }
            Err(error) => debug!(repo, %error, "could not list runs while observing"),
        }
        if now >= deadline {
            warn!(job = key.job, repo, %due, "GitHub never ran this scheduled occurrence");
            self.finish(key, Outcome::ObservedNothing, now);
        }
    }

    async fn dispatch_waiting(&mut self, now: Timestamp) {
        let mut waiting: Vec<(bool, Timestamp, usize, TaskKey)> = self
            .store
            .tasks
            .iter()
            .filter_map(|(key, state)| {
                let current = state.current.as_ref()?;
                if current.phase != Phase::Waiting {
                    return None;
                }
                let task = self.tasks.get(key)?;
                matches!(task.validation, Validation::Valid { .. })
                    .then(|| (!current.manual, current.due, task.job, key.clone()))
            })
            .collect();
        waiting.sort();

        let mut in_flight = self.in_flight_by_owner();
        let mut pulls: HashMap<String, Result<Vec<PullInfo>, ApiError>> = HashMap::new();
        self.blocked.clear();

        for (_, due, job_index, key) in waiting {
            let Some(job) = self.config.jobs.get(job_index).cloned() else {
                continue;
            };
            let manual = self.current(&key).is_some_and(|c| c.manual);
            // A retry already waited for its dependencies before its first
            // attempt; holding it back again would only delay recovery.
            let retry = self.current(&key).is_some_and(|c| c.attempts > 0);

            if !manual && !retry {
                let blocked = self.blocked_by(&job, due, &mut pulls).await;
                if !blocked.is_empty() {
                    let max_wait = job.max_wait_or(self.config.max_wait);
                    if now.duration_since(due).unsigned_abs() < max_wait {
                        debug!(
                            job = key.job,
                            repo = key.repo,
                            ?blocked,
                            "waiting on dependencies"
                        );
                        self.blocked.insert(key.clone());
                        continue;
                    }
                    warn!(
                        job = key.job,
                        repo = key.repo,
                        ?blocked,
                        "dependencies still unsettled after max_wait; starting anyway"
                    );
                    if let Some(current) = self.current_mut(&key) {
                        current.dependency_timed_out = true;
                    }
                }
            }

            let live = manual || self.config.mode == Mode::Live;
            if live && !manual {
                let used = in_flight.get(key.owner()).copied().unwrap_or(0);
                if used >= self.config.max_in_flight_per_owner {
                    continue;
                }
            }

            if live {
                if self.dispatch(&key, &job, now).await {
                    *in_flight.entry(key.owner().to_owned()).or_insert(0) += 1;
                }
            } else {
                self.would_dispatch(&key, now);
            }
        }
    }

    /// The upstream tasks still holding `job` back for an occurrence due at
    /// `due`.
    ///
    /// An upstream task blocks while it has an occurrence in progress, and
    /// for as long as its update pull requests -- opened or refreshed since
    /// it last started -- remain open. The second condition is what "run
    /// after" means for a flake update: the downstream update must see the
    /// upstream's *merged* lock, not merely its finished run.
    ///
    /// An upstream occurrence that started more than `max_wait` before `due`
    /// is not waited on for its pull requests: it belongs to an earlier
    /// cycle, and a pull request stuck open since then would otherwise delay
    /// every dependent occurrence by the full wait, forever.
    async fn blocked_by(
        &self,
        job: &JobConfig,
        due: Timestamp,
        pulls: &mut HashMap<String, Result<Vec<PullInfo>, ApiError>>,
    ) -> Vec<TaskKey> {
        let horizon = SignedDuration::try_from(job.max_wait_or(self.config.max_wait))
            .unwrap_or(SignedDuration::MAX);
        let oldest_relevant = earlier(due, horizon);
        let mut blocked = Vec::new();
        for upstream_name in &job.after {
            let Some(upstream_job) = self.config.jobs.iter().find(|j| j.name == *upstream_name)
            else {
                continue;
            };
            for (key, task) in self.tasks.iter().filter(|(k, _)| k.job == *upstream_name) {
                if !matches!(task.validation, Validation::Valid { .. }) {
                    continue;
                }
                let Some(state) = self.store.tasks.get(key) else {
                    continue;
                };
                if state.current.is_some() {
                    blocked.push(key.clone());
                    continue;
                }
                if upstream_job.settle_pr_prefix.is_empty() {
                    continue;
                }
                let Some(started) = state.last_started_at else {
                    continue;
                };
                if started < oldest_relevant {
                    continue;
                }
                if !pulls.contains_key(&task.repo) {
                    let fetched = self.api.open_pulls(&task.repo).await;
                    pulls.insert(task.repo.clone(), fetched);
                }
                let unsettled = match pulls.get(&task.repo) {
                    Some(Ok(open)) => open.iter().any(|pull| {
                        pull.head_ref.starts_with(&upstream_job.settle_pr_prefix)
                            && pull.updated_at >= earlier(started, CLOCK_SKEW)
                    }),
                    // Unknown is treated as unsettled; `max_wait` bounds it.
                    _ => true,
                };
                if unsettled {
                    blocked.push(key.clone());
                }
            }
        }
        blocked
    }

    /// Dispatches `key` for real. Returns whether a slot is now held.
    async fn dispatch(&mut self, key: &TaskKey, job: &JobConfig, now: Timestamp) -> bool {
        let Some(task) = self.tasks.get(key) else {
            return false;
        };
        let Validation::Valid { git_ref, .. } = &task.validation else {
            return false;
        };
        let repo = task.repo.clone();
        let git_ref = git_ref.clone();
        let first = self.current(key).is_some_and(|c| c.attempts == 0);

        if let Some(Retry::Rerun {
            run_id,
            next_attempt,
        }) = self.retries.remove(key)
        {
            match self.api.rerun_failed_jobs(&repo, run_id).await {
                Ok(()) => {
                    info!(job = key.job, repo, run_id, "re-ran failed jobs");
                    self.mark_started(key, now);
                    self.start_tracking(key, run_id, next_attempt, now);
                    return true;
                }
                Err(error) => {
                    warn!(repo, run_id, %error, "re-run refused; dispatching a fresh run instead");
                }
            }
        }

        if first {
            // Adopt rather than duplicate: a run already queued or running --
            // GitHub's own schedule, or a human's dispatch -- does the job.
            match self.api.recent_runs(&repo, &job.workflow).await {
                Ok(runs) => {
                    if let Some(run) = runs.iter().find(|r| r.status != RunStatus::Completed) {
                        info!(
                            job = key.job,
                            repo,
                            run_id = run.id,
                            "adopting a run already in progress"
                        );
                        let (id, attempt) = (run.id, run.run_attempt);
                        self.mark_started(key, now);
                        self.start_tracking(key, id, attempt, now);
                        return true;
                    }
                }
                Err(error) => {
                    debug!(repo, %error, "could not check for an active run; will retry");
                    return false;
                }
            }
        }

        let outcome = self
            .api
            .dispatch(&repo, &job.workflow, &git_ref, &job.inputs)
            .await;
        self.mark_started(key, now);
        match outcome {
            DispatchOutcome::Created(run_id) => {
                info!(job = key.job, repo, run_id, "dispatched");
                self.start_tracking(key, run_id, 1, now);
                true
            }
            DispatchOutcome::AcceptedWithoutId => {
                info!(job = key.job, repo, "dispatched; locating run");
                self.set_phase(key, Phase::Locating { since: now });
                true
            }
            DispatchOutcome::Ambiguous(reason) => {
                warn!(
                    job = key.job,
                    repo, reason, "dispatch outcome unknown; checking for a run before retrying"
                );
                self.set_phase(key, Phase::Locating { since: now });
                true
            }
            DispatchOutcome::Rejected(reason) => {
                warn!(job = key.job, repo, reason, "dispatch rejected");
                self.finish(key, Outcome::Rejected, now);
                false
            }
        }
    }

    fn would_dispatch(&mut self, key: &TaskKey, now: Timestamp) {
        let Some(task) = self.tasks.get(key) else {
            return;
        };
        let Some(due) = self.current(key).map(|c| c.due) else {
            return;
        };
        let window = self
            .schedules
            .get(task.job)
            .and_then(Schedule::interval)
            .map_or(MAX_OBSERVE_WINDOW, |interval| {
                interval.min(MAX_OBSERVE_WINDOW)
            });
        let deadline = later(due, window);
        info!(job = key.job, repo = task.repo, %due, "dry run: would dispatch now");
        self.mark_started(key, now);
        self.set_phase(key, Phase::Observing { deadline });
    }

    fn mark_started(&mut self, key: &TaskKey, now: Timestamp) {
        if let Some(state) = self.store.tasks.get_mut(key)
            && let Some(current) = state.current.as_mut()
        {
            current.attempts = current.attempts.saturating_add(1);
            if current.started_at.is_none() {
                current.started_at = Some(now);
                state.last_started_at = Some(now);
                state.last_lateness_seconds = Some(now.duration_since(current.due).as_secs());
            }
        }
    }

    fn start_tracking(&mut self, key: &TaskKey, run_id: u64, attempt: u32, now: Timestamp) {
        if let Some(current) = self.current_mut(key) {
            current.run_id = Some(run_id);
            current.phase = Phase::Tracking {
                run_id,
                attempt,
                since: now,
            };
        }
    }

    fn retry_or_give_up(&mut self, key: &TaskKey, retry: Retry, now: Timestamp) {
        let Some(attempts) = self.current(key).map(|c| c.attempts) else {
            return;
        };
        if attempts >= self.config.max_attempts {
            warn!(
                job = key.job,
                repo = key.repo,
                attempts,
                "giving up after every attempt failed on GitHub's side"
            );
            self.finish(key, Outcome::GaveUp, now);
            return;
        }
        let backoff = self.config.retry_backoff.saturating_mul(attempts.max(1));
        let until = later(now, backoff);
        self.retries.insert(key.clone(), retry);
        self.set_phase(key, Phase::Backoff { until });
    }

    fn finish(&mut self, key: &TaskKey, outcome: Outcome, now: Timestamp) {
        self.retries.remove(key);
        if let Some(state) = self.store.tasks.get_mut(key)
            && let Some(current) = state.current.take()
        {
            info!(
                job = key.job,
                repo = key.repo,
                outcome = outcome.as_str(),
                attempts = current.attempts,
                "occurrence finished"
            );
            state.last_outcome = Some(outcome);
            state.last_finished_at = Some(now);
            state.last_attempts = Some(current.attempts);
            state.last_run_id = current.run_id;
        }
    }

    fn set_phase(&mut self, key: &TaskKey, phase: Phase) {
        if let Some(current) = self.current_mut(key) {
            current.phase = phase;
        }
    }

    fn current(&self, key: &TaskKey) -> Option<&Current> {
        self.store.tasks.get(key)?.current.as_ref()
    }

    fn current_mut(&mut self, key: &TaskKey) -> Option<&mut Current> {
        self.store.tasks.get_mut(key)?.current.as_mut()
    }

    fn workflow_for(&self, key: &TaskKey) -> Option<String> {
        let task = self.tasks.get(key)?;
        Some(self.config.jobs.get(task.job)?.workflow.clone())
    }

    fn in_flight_by_owner(&self) -> HashMap<String, u32> {
        let mut counts = HashMap::new();
        for (key, state) in &self.store.tasks {
            if state.current.as_ref().is_some_and(Current::in_flight) {
                *counts.entry(key.owner().to_owned()).or_insert(0) += 1;
            }
        }
        counts
    }

    /// A point-in-time view of every task, for metrics and the status
    /// endpoint.
    #[must_use]
    pub fn snapshot(&self, now: Timestamp) -> Snapshot {
        let tasks = self
            .tasks
            .iter()
            .filter_map(|(key, task)| {
                let job = self.config.jobs.get(task.job)?;
                let schedule = self.schedules.get(task.job)?;
                let state = self.store.tasks.get(key).cloned().unwrap_or_default();
                let (owner, name) = task.repo.split_once('/').unwrap_or((&task.repo, ""));
                Some(TaskSnapshot {
                    job: key.job.clone(),
                    owner: owner.to_owned(),
                    repo: name.to_owned(),
                    workflow: job.workflow.clone(),
                    cron: schedule.expression().to_owned(),
                    validation: task.validation.clone(),
                    next_due: schedule.next_after(now),
                    waiting_on_dependency: self.blocked.contains(key),
                    state,
                })
            })
            .collect();
        Snapshot {
            mode: self.config.mode.as_str(),
            generated_at: now,
            last_tick: self.last_tick,
            max_in_flight_per_owner: self.config.max_in_flight_per_owner,
            in_flight: self.in_flight_by_owner().into_iter().collect(),
            tasks,
        }
    }
}

/// `at` minus `by`, saturating at the earliest representable instant rather
/// than panicking -- unreachable for real timestamps, but the policy is no
/// panics in production.
fn earlier(at: Timestamp, by: SignedDuration) -> Timestamp {
    at.checked_sub(by).unwrap_or(Timestamp::MIN)
}

/// `at` plus `by`, saturating likewise.
fn later(at: Timestamp, by: Duration) -> Timestamp {
    SignedDuration::try_from(by)
        .ok()
        .and_then(|by| at.checked_add(by).ok())
        .unwrap_or(Timestamp::MAX)
}

/// The run a just-sent dispatch created: the earliest `workflow_dispatch` run
/// created at or after the dispatch, allowing for clock skew.
fn earliest_dispatch_since(runs: &[RunInfo], since: Timestamp) -> Option<&RunInfo> {
    runs.iter()
        .filter(|run| {
            run.event == "workflow_dispatch" && run.created_at >= earlier(since, CLOCK_SKEW)
        })
        .min_by_key(|run| run.created_at)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FireError {
    #[error("no such task")]
    UnknownTask,
    #[error("task is not schedulable: {0}")]
    NotValid(&'static str),
    #[error("task already has an occurrence in progress")]
    Busy,
}

/// Everything about the scheduler at one instant.
#[derive(Debug, Clone, Serialize)]
pub struct Snapshot {
    pub mode: &'static str,
    pub generated_at: Timestamp,
    pub last_tick: Option<Timestamp>,
    pub max_in_flight_per_owner: u32,
    pub in_flight: BTreeMap<String, u32>,
    pub tasks: Vec<TaskSnapshot>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TaskSnapshot {
    pub job: String,
    pub owner: String,
    pub repo: String,
    pub workflow: String,
    pub cron: String,
    pub validation: Validation,
    pub next_due: Option<Timestamp>,
    pub waiting_on_dependency: bool,
    #[serde(flatten)]
    pub state: TaskState,
}

impl TaskSnapshot {
    #[must_use]
    pub fn key(&self) -> TaskKey {
        TaskKey::new(&self.job, &format!("{}/{}", self.owner, self.repo))
    }
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    reason = "panicking is how a test reports failure"
)]
#[path = "engine_tests.rs"]
mod tests;
