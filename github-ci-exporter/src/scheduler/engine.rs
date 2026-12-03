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
    sync::Arc,
    time::Duration,
};

use jiff::{SignedDuration, Timestamp};
use serde::Serialize;
use tracing::{debug, error, info, warn};

use super::{
    api::{ApiError, DispatchOutcome, OpenPulls, RunInfo, RunStatus, SchedulerApi},
    config::{JobConfig, Mode, RepoPattern, SchedulerConfig},
    cron::Schedule,
    state::{Current, Outcome, Phase, Retry, Store, TaskKey, TaskState},
};

/// How often a task's repository and workflow are re-validated.
const VALIDATION_INTERVAL: SignedDuration = SignedDuration::from_hours(1);

/// How long to look for a run after a dispatch that did not return one.
/// GitHub creates the run within seconds; three minutes is generous.
const LOCATE_WINDOW: SignedDuration = SignedDuration::from_mins(3);

/// How long GitHub may stay unable to answer "does this run exist?" before an
/// occurrence waiting on the answer is abandoned as `unresolved`.
///
/// Waiting rather than redispatching is right while the answer may yet come
/// -- a run may exist -- but not forever: an occurrence stuck waiting holds an
/// owner slot, and for a dispatch also blocks other jobs on the same
/// workflow. Two hours is far past any outage this fleet has seen.
const LOOKUP_GIVE_UP: SignedDuration = SignedDuration::from_hours(2);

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
    /// Tasks whose dependencies held them back on the last tick.
    blocked: HashSet<TaskKey>,
    /// When the last tick *completed*.
    last_tick: Option<Timestamp>,
    clock: Clock,
}

/// The current time, read where the moment matters rather than once per
/// tick.
///
/// A tick's `now` is sampled before any of its API calls, and a tick that
/// polls many runs can take a while. The start of a locate window and the
/// tick-completion gauge are two places where that staleness is wrong: the
/// first would make a dispatch look older than it is and invite a premature
/// redispatch. Injectable so tests stay on their own timeline.
#[derive(Clone)]
pub struct Clock(Arc<dyn Fn() -> Timestamp + Send + Sync>);

impl Clock {
    #[must_use]
    pub fn system() -> Self {
        Self(Arc::new(Timestamp::now))
    }

    #[must_use]
    pub fn from_fn(read: impl Fn() -> Timestamp + Send + Sync + 'static) -> Self {
        Self(Arc::new(read))
    }

    fn now(&self) -> Timestamp {
        (self.0)()
    }
}

impl std::fmt::Debug for Clock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Clock")
    }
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
            blocked: HashSet::new(),
            last_tick: None,
            clock: Clock::system(),
        }
    }

    /// Replaces the system clock, for tests.
    #[must_use]
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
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

    /// Withdraws a fire queued by [`Self::request_fire`] that has not been
    /// acted on yet.
    pub fn withdraw_fire(&mut self, key: &TaskKey) {
        self.fires.retain(|queued| queued != key);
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
            Err(ApiError::Transient(error) | ApiError::NotSent(error)) => {
                debug!(repo, %error, "repository lookup failed; will retry");
                return;
            }
            Err(ApiError::Rejected(_) | ApiError::NotFound(_)) => Validation::Invalid {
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
                Err(ApiError::Transient(error) | ApiError::NotSent(error)) => {
                    debug!(repo, workflow, %error, "workflow lookup failed; will retry");
                    return;
                }
                Err(ApiError::Rejected(_)) => Validation::Invalid {
                    reason: InvalidReason::RepoUnreadable,
                },
                Ok(None) | Err(ApiError::NotFound(_)) => Validation::Invalid {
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
        self.queue_fires(now);
        self.detect_due(now);
        self.advance(now).await;
        self.dispatch_waiting(now).await;
        self.persist();
        self.last_tick = Some(self.clock.now());
    }

    /// Saves the task table, and reports whether that worked.
    ///
    /// Called around every write, not just once per tick: a dispatch whose
    /// intent is not on disk before the request goes out can be sent again
    /// after a crash, and a dispatch whose result is not on disk afterwards
    /// leaves a later write in the same tick unrecorded.
    fn persist(&self) -> bool {
        match self.store.save() {
            Ok(()) => true,
            Err(error) => {
                error!(%error, "failed to persist scheduler state");
                false
            }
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

    /// Starts each valid task's latest occurrence if it is new and not too
    /// late to be worth running.
    ///
    /// Only the *latest* occurrence is ever considered, so an occurrence is
    /// never fired after a newer one has come due; `catch_up` bounds how late
    /// the latest may be.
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
            if latest <= handled {
                continue;
            }
            if let Some(current) = &state.current {
                // An occurrence never dispatched -- still waiting on its
                // dependencies or for a slot -- is superseded by a newer one:
                // it would only run the same work late, and then the newer
                // one would run it again. One already dispatched is left to
                // finish, and the newer one is considered after it.
                let superseded =
                    !current.manual && current.attempts == 0 && current.phase == Phase::Waiting;
                if !superseded {
                    continue;
                }
                warn!(
                    job = key.job,
                    repo = key.repo,
                    due = %current.due,
                    newer = %latest,
                    "occurrence never started before a newer one came due; superseding it"
                );
                state.current = None;
                state.last_outcome = Some(Outcome::Missed);
                state.last_finished_at = Some(now);
            }

            state.handled_through = Some(latest);
            if now.duration_since(latest).unsigned_abs() <= self.config.catch_up {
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
            let Some(target) = self.target(&key) else {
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
                Phase::Locating {
                    since,
                    exclude,
                    git_ref,
                } => {
                    // The ref recorded with the request, not whatever
                    // validation says now.
                    let requested = Target {
                        git_ref: git_ref.or(target.git_ref),
                        ..target
                    };
                    self.locate(&key, &requested, since, &exclude, now).await;
                }
                Phase::Tracking {
                    run_id,
                    attempt,
                    since,
                    observed,
                    poll_failing_since,
                } => {
                    let run = TrackedRun {
                        run_id,
                        attempt,
                        since,
                        observed,
                        poll_failing_since,
                    };
                    self.track(&key, &target.repo, run, now).await;
                }
                Phase::Cancelling {
                    run_id,
                    refused,
                    since,
                    sent,
                } => {
                    let cancel = PendingCancel {
                        run_id,
                        refused,
                        since,
                        sent,
                    };
                    self.cancelling(&key, &target.repo, cancel, now).await;
                }
                Phase::ConfirmingRerun {
                    run_id,
                    next_attempt,
                    since,
                } => {
                    self.confirm_rerun(&key, &target.repo, (run_id, next_attempt, since), now)
                        .await;
                }
                Phase::Observing { deadline } => {
                    self.observe(&key, &target, deadline, now).await;
                }
            }
        }
    }

    /// Looks for the run a dispatch created.
    ///
    /// Absence is only ever concluded from a listing that succeeded: if every
    /// lookup fails, the occurrence stays here rather than dispatching again
    /// on no evidence, since GitHub may well have created the run.
    async fn locate(
        &mut self,
        key: &TaskKey,
        target: &Target,
        since: Timestamp,
        exclude: &[u64],
        now: Timestamp,
    ) {
        let runs = match self.api.recent_runs(&target.repo, &target.workflow).await {
            Ok(runs) => runs,
            Err(error) => {
                debug!(repo = target.repo, %error, "could not list runs while locating; absence not established");
                self.abandon_if_unanswerable(key, since, now);
                return;
            }
        };
        // A run another task already follows is that task's, whatever its
        // timing says.
        let followed = self.followed_runs();
        let candidates: Vec<RunInfo> = runs
            .into_iter()
            .filter(|run| !followed.contains(&run.id))
            .collect();
        if let Some(run) =
            earliest_dispatch_since(&candidates, since, exclude, target.git_ref.as_deref())
        {
            info!(
                job = key.job,
                repo = target.repo,
                run_id = run.id,
                "located dispatched run"
            );
            let (id, attempt) = (run.id, run.run_attempt);
            self.start_tracking(key, id, attempt, false);
            return;
        }
        if now.duration_since(since) > LOCATE_WINDOW {
            warn!(
                job = key.job,
                repo = target.repo,
                "dispatched run never appeared"
            );
            self.retry_or_give_up(key, Retry::Redispatch, now);
        }
    }

    async fn track(&mut self, key: &TaskKey, repo: &str, run: TrackedRun, now: Timestamp) {
        let info = match self.api.run(repo, run.run_id).await {
            Ok(info) => info,
            Err(ApiError::NotFound(_)) => {
                warn!(
                    job = key.job,
                    repo,
                    run_id = run.run_id,
                    "tracked run no longer exists"
                );
                self.finish(key, Outcome::RunMissing, now);
                return;
            }
            Err(error) => {
                debug!(repo, run_id = run.run_id, %error, "could not poll run");
                match run.poll_failing_since {
                    Some(failing_since) => self.abandon_if_unanswerable(key, failing_since, now),
                    None => self.set_poll_failing_since(key, Some(now)),
                }
                return;
            }
        };
        if run.poll_failing_since.is_some() {
            self.set_poll_failing_since(key, None);
        }
        // A re-run keeps the run id; until GitHub reports the new attempt, the
        // conclusion on display is the one being retried.
        if info.run_attempt < run.attempt {
            return;
        }
        match info.status {
            RunStatus::Queued => {
                if !run.observed
                    && self.may_write(key)
                    && now.duration_since(run.since).unsigned_abs() > self.config.queued_timeout
                {
                    warn!(
                        job = key.job,
                        repo,
                        run_id = run.run_id,
                        "run stuck in queue; cancelling"
                    );
                    self.request_cancel(key, repo, run.run_id).await;
                }
            }
            RunStatus::Waiting | RunStatus::InProgress => {}
            RunStatus::Completed => self.completed(key, repo, &info, run.observed, now).await,
        }
    }

    async fn request_cancel(&mut self, key: &TaskKey, repo: &str, run_id: u64) {
        // Intent first, as for every other write: a crash after GitHub
        // accepts the cancel restarts in Cancelling, not Tracking, so the
        // cancel is not sent a second time and its deadline still applies.
        let saved = self.store.tasks.get(key).cloned();
        // The deadline runs from the cancel itself, not the tick's start.
        let started = self.clock.now();
        self.set_phase(
            key,
            Phase::Cancelling {
                run_id,
                refused: false,
                since: Some(started),
                sent: false,
            },
        );
        if !self.persist() {
            self.restore(key, saved);
            return;
        }
        match self.send_cancel(repo, run_id).await {
            outcome @ (CancelSent::Sent | CancelSent::Refused) => self.set_phase(
                key,
                Phase::Cancelling {
                    run_id,
                    refused: outcome == CancelSent::Refused,
                    since: Some(started),
                    sent: true,
                },
            ),
            // Never left the process: still just a queued run, eligible for
            // its first real cancel once the budget recovers, and with no
            // post-cancel deadline running.
            CancelSent::NotSent => self.restore(key, saved),
        }
        self.persist();
    }

    /// Asks GitHub to cancel.
    async fn send_cancel(&self, repo: &str, run_id: u64) -> CancelSent {
        match self.api.cancel(repo, run_id).await {
            Ok(()) => CancelSent::Sent,
            Err(ApiError::Rejected(reason)) => {
                warn!(
                    repo,
                    run_id, reason, "GitHub refused the cancel; waiting for the run instead"
                );
                CancelSent::Refused
            }
            Err(ApiError::NotSent(reason)) => {
                debug!(
                    repo,
                    run_id, reason, "cancel held back by the rate-limit reserve"
                );
                CancelSent::NotSent
            }
            Err(error) => {
                // It may have landed; treat it as sent, and ask again later.
                warn!(repo, run_id, %error, "cancel request failed; will ask again while waiting");
                CancelSent::Sent
            }
        }
    }

    /// Whether the scheduler may write for this occurrence: in live mode, or
    /// for a manual fire. A run restored into a dry run -- dispatched while
    /// live, before a restart -- is still followed, but nothing is cancelled
    /// or re-sent on its behalf.
    fn may_write(&self, key: &TaskKey) -> bool {
        self.config.mode == Mode::Live || self.current(key).is_some_and(|c| c.manual)
    }

    /// Holds the slot of a run asked to cancel until GitHub reports it
    /// stopped. Only a confirmed cancellation leads to a replacement; a run
    /// that started meanwhile is followed, and one that finished is judged.
    /// A definitively refused cancel is not sent again, only polled; one whose
    /// intent was saved but which may never have gone out is sent before its
    /// deadline can end the occurrence.
    async fn cancelling(
        &mut self,
        key: &TaskKey,
        repo: &str,
        cancel: PendingCancel,
        now: Timestamp,
    ) {
        let PendingCancel {
            run_id,
            refused,
            since,
            sent,
        } = cancel;
        // A phase restored without a start (an older state file) starts its
        // clock now.
        let Some(since) = since else {
            self.set_phase(
                key,
                Phase::Cancelling {
                    run_id,
                    refused,
                    since: Some(now),
                    sent,
                },
            );
            return;
        };
        match self.api.run(repo, run_id).await {
            Ok(info) => match info.status {
                RunStatus::Completed if info.conclusion.as_deref() == Some("cancelled") => {
                    self.retry_or_give_up(key, Retry::Redispatch, now);
                }
                RunStatus::Completed => self.completed(key, repo, &info, false, now).await,
                RunStatus::InProgress | RunStatus::Waiting => {
                    info!(
                        job = key.job,
                        repo, run_id, "run started before the cancel took; following it"
                    );
                    self.start_tracking(key, run_id, info.run_attempt, false);
                }
                RunStatus::Queued if !sent && !refused && self.may_write(key) => {
                    // Saved, possibly never sent: send it now, and start its
                    // deadline from this send.
                    let outcome = self.send_cancel(repo, run_id).await;
                    if outcome != CancelSent::NotSent {
                        self.set_phase(
                            key,
                            Phase::Cancelling {
                                run_id,
                                refused: outcome == CancelSent::Refused,
                                since: Some(self.clock.now()),
                                sent: true,
                            },
                        );
                        self.persist();
                    }
                }
                RunStatus::Queued
                    if now.duration_since(since).unsigned_abs() > self.config.queued_timeout =>
                {
                    // Neither cancelled nor started: GitHub will not move it.
                    // Release the slot visibly rather than hold it forever. Not
                    // redispatched -- the queued run may yet run.
                    warn!(
                        job = key.job,
                        repo, run_id, "run still queued long after the cancel; giving up on it"
                    );
                    self.finish(key, Outcome::GaveUp, now);
                }
                RunStatus::Queued => {
                    if !refused
                        && self.may_write(key)
                        && self.send_cancel(repo, run_id).await == CancelSent::Refused
                    {
                        self.set_phase(
                            key,
                            Phase::Cancelling {
                                run_id,
                                refused: true,
                                since: Some(since),
                                sent: true,
                            },
                        );
                        self.persist();
                    }
                }
            },
            Err(ApiError::NotFound(_)) => self.retry_or_give_up(key, Retry::Redispatch, now),
            Err(error) => {
                debug!(repo, run_id, %error, "could not poll a cancelling run");
                self.abandon_if_unanswerable(key, since, now);
            }
        }
    }

    /// Ends an occurrence as `unresolved` once GitHub has been unable to
    /// answer about it for [`LOOKUP_GIVE_UP`] past `since`. Not redispatched:
    /// a run may exist.
    fn abandon_if_unanswerable(&mut self, key: &TaskKey, since: Timestamp, now: Timestamp) {
        if now.duration_since(since) > LOOKUP_GIVE_UP {
            warn!(
                job = key.job,
                repo = key.repo,
                "GitHub has not been able to answer for this occurrence; abandoning it as unresolved"
            );
            self.finish(key, Outcome::Unresolved, now);
        }
    }

    /// Waits for a re-run whose request got no clear answer to show up as
    /// the next attempt, before anything else is written for the occurrence.
    async fn confirm_rerun(
        &mut self,
        key: &TaskKey,
        repo: &str,
        (run_id, next_attempt, since): (u64, u32, Timestamp),
        now: Timestamp,
    ) {
        match self.api.run(repo, run_id).await {
            Ok(info) if info.run_attempt >= next_attempt => {
                self.start_tracking(key, run_id, next_attempt, false);
            }
            Ok(_) if now.duration_since(since) > LOCATE_WINDOW => {
                warn!(
                    job = key.job,
                    repo, run_id, "re-run never started; retrying it"
                );
                self.retry_or_give_up(
                    key,
                    Retry::Rerun {
                        run_id,
                        next_attempt,
                    },
                    now,
                );
            }
            Ok(_) => {}
            Err(ApiError::NotFound(_)) => self.retry_or_give_up(key, Retry::Redispatch, now),
            Err(error) => {
                debug!(repo, run_id, %error, "could not poll run while confirming a re-run");
                self.abandon_if_unanswerable(key, since, now);
            }
        }
    }

    /// Judges a completed run: finish, or retry if GitHub broke it.
    async fn completed(
        &mut self,
        key: &TaskKey,
        repo: &str,
        info: &RunInfo,
        observed: bool,
        now: Timestamp,
    ) {
        let conclusion = info.conclusion.clone().unwrap_or_default();
        if observed {
            info!(
                job = key.job,
                repo,
                run_id = info.id,
                conclusion,
                "observed GitHub's scheduled run complete"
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
                    repo,
                    run_id = info.id,
                    "run failed to start; redispatching"
                );
                self.retry_or_give_up(key, Retry::Redispatch, now);
            }
            "failure" => match self.api.failure_is_infrastructure(repo, info.id).await {
                Ok(true) => {
                    warn!(
                        job = key.job,
                        repo,
                        run_id = info.id,
                        "run failed on GitHub's side; re-running failed jobs"
                    );
                    self.retry_or_give_up(
                        key,
                        Retry::Rerun {
                            run_id: info.id,
                            next_attempt: info.run_attempt.saturating_add(1),
                        },
                        now,
                    );
                }
                Ok(false) => self.finish(key, Outcome::Failure, now),
                Err(error) => {
                    debug!(repo, run_id = info.id, %error, "could not classify failure; will retry");
                }
            },
            _ => self.finish(key, Outcome::Failure, now),
        }
    }

    async fn observe(
        &mut self,
        key: &TaskKey,
        target: &Target,
        deadline: Timestamp,
        now: Timestamp,
    ) {
        let Some(due) = self.current(key).map(|c| c.due) else {
            return;
        };
        match self.api.recent_runs(&target.repo, &target.workflow).await {
            Ok(runs) => {
                // Bounded on both sides: a run from before this occurrence is
                // the previous one's, and one from after the deadline is the
                // next one's -- attributing either here would misreport lag.
                let github = runs
                    .iter()
                    .filter(|run| {
                        run.event == "schedule"
                            && run.created_at >= earlier(due, CLOCK_SKEW)
                            && run.created_at < deadline
                    })
                    .min_by_key(|run| run.created_at);
                if let Some(run) = github {
                    let lag = run.created_at.duration_since(due).as_secs();
                    info!(
                        job = key.job,
                        repo = target.repo,
                        run_id = run.id,
                        lag_seconds = lag,
                        "observed GitHub's scheduled run"
                    );
                    let (id, attempt) = (run.id, run.run_attempt);
                    if let Some(state) = self.store.tasks.get_mut(key) {
                        state.last_github_lag_seconds = Some(lag);
                    }
                    self.start_tracking(key, id, attempt, true);
                    return;
                }
            }
            Err(error) => {
                // Not evidence that GitHub skipped it. The window is fixed by
                // `deadline`, so a later successful lookup still answers
                // exactly the same question; keep asking.
                debug!(repo = target.repo, %error, "could not list runs while observing");
                self.abandon_if_unanswerable(key, deadline, now);
                return;
            }
        }
        if now >= deadline {
            warn!(job = key.job, repo = target.repo, %due, "GitHub never ran this scheduled occurrence");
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
        let mut pulls: HashMap<String, Result<OpenPulls, ApiError>> = HashMap::new();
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
    /// upstream's *merged* lock, not merely its finished run. A pull request
    /// closed without merging releases the dependent too: the upstream lock is
    /// not going to move, so waiting longer cannot change what it sees.
    ///
    /// An upstream occurrence that started more than `max_wait` before `due`
    /// is not waited on for its pull requests: it belongs to an earlier
    /// cycle, and a pull request stuck open since then would otherwise delay
    /// every dependent occurrence by the full wait, forever.
    async fn blocked_by(
        &self,
        job: &JobConfig,
        due: Timestamp,
        pulls: &mut HashMap<String, Result<OpenPulls, ApiError>>,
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
                let watermark = earlier(started, CLOCK_SKEW);
                let unsettled = match pulls.get(&task.repo) {
                    Some(Ok(open)) => {
                        let relevant = open.pulls.iter().any(|pull| {
                            pull.head_ref.starts_with(&upstream_job.settle_pr_prefix)
                                && pull.updated_at >= watermark
                        });
                        // Newest first: a full page whose oldest entry is
                        // still newer than the watermark may hide more.
                        let unseen = open.truncated
                            && open.pulls.last().is_some_and(|p| p.updated_at >= watermark);
                        relevant || unseen
                    }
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

    /// Dispatches `key` for real -- a re-run if a failed attempt asked for
    /// one, otherwise a fresh dispatch. Returns whether a slot is now held.
    async fn dispatch(&mut self, key: &TaskKey, job: &JobConfig, now: Timestamp) -> bool {
        let Some(target) = self.target(key) else {
            return false;
        };
        let Some(git_ref) = target.git_ref.clone() else {
            return false;
        };
        let Some((attempts, retry)) = self.current(key).map(|c| (c.attempts, c.retry)) else {
            return false;
        };
        // Checked here as well as when a failure is recorded: a retry saved
        // under a higher limit must not outlive the limit being lowered.
        if attempts >= self.config.max_attempts {
            warn!(
                job = key.job,
                repo = key.repo,
                attempts,
                "attempt limit already reached; giving up"
            );
            self.finish(key, Outcome::GaveUp, now);
            self.persist();
            return false;
        }
        let first = attempts == 0;
        if let Some(Retry::Rerun {
            run_id,
            next_attempt,
        }) = retry
        {
            return self
                .rerun(key, &target, &git_ref, job, (run_id, next_attempt), now)
                .await;
        }
        self.fresh_dispatch(key, &target.repo, &git_ref, job, first, now)
            .await
    }

    async fn rerun(
        &mut self,
        key: &TaskKey,
        target: &Target,
        git_ref: &str,
        job: &JobConfig,
        (run_id, next_attempt): (u64, u32),
        now: Timestamp,
    ) -> bool {
        let saved = self.store.tasks.get(key).cloned();
        // The attempt is reserved in the same save as the intent: a restart
        // after GitHub accepted the re-run must neither poll for it as though
        // it were free nor grant one attempt more than max_attempts.
        self.mark_attempt(key, now, now);
        self.set_phase(
            key,
            Phase::ConfirmingRerun {
                run_id,
                next_attempt,
                since: self.clock.now(),
            },
        );
        if !self.persist() {
            self.restore(key, saved);
            return false;
        }
        match self.api.rerun_failed_jobs(&target.repo, run_id).await {
            Ok(()) => {
                info!(
                    job = key.job,
                    repo = target.repo,
                    run_id,
                    "re-ran failed jobs"
                );
                self.start_tracking(key, run_id, next_attempt, false);
            }
            Err(ApiError::NotSent(reason)) => {
                debug!(
                    job = key.job,
                    repo = target.repo,
                    run_id,
                    reason,
                    "re-run held back by the rate-limit reserve"
                );
                self.restore(key, saved);
                self.persist();
                return false;
            }
            Err(ApiError::Transient(reason)) => {
                // The re-run may have been accepted. Confirm it by polling
                // before anything else is written.
                warn!(
                    job = key.job,
                    repo = target.repo,
                    run_id,
                    reason,
                    "re-run outcome unknown; confirming"
                );
            }
            Err(error) => {
                warn!(job = key.job, repo = target.repo, run_id, %error, "re-run refused; dispatching a fresh run instead");
                // Refused, so nothing was spent: give the attempt back, and
                // record the fallback before trying it, so a failed listing
                // or a restart resumes the fresh dispatch rather than the
                // refused re-run.
                self.restore(key, saved);
                if let Some(current) = self.current_mut(key) {
                    current.retry = Some(Retry::Redispatch);
                    current.phase = Phase::Waiting;
                }
                self.persist();
                return self
                    .fresh_dispatch(key, &target.repo, git_ref, job, false, now)
                    .await;
            }
        }
        self.persist();
        true
    }

    async fn fresh_dispatch(
        &mut self,
        key: &TaskKey,
        repo: &str,
        git_ref: &str,
        job: &JobConfig,
        first: bool,
        now: Timestamp,
    ) -> bool {
        // While another dispatch of this workflow in this repository is still
        // unattributed, a second one could be located as the first's run (or
        // the first's as this one's). One unresolved dispatch per workflow
        // keeps attribution unambiguous; this one waits a tick or two.
        if self.unresolved_dispatch_elsewhere(key, &job.workflow) {
            debug!(
                job = key.job,
                repo, "another dispatch of this workflow is still being located; waiting"
            );
            return false;
        }
        // Listed before every dispatch: to adopt on a first attempt, and to
        // know which runs already existed so the new one cannot be confused
        // with them.
        let runs = match self.api.recent_runs(repo, &job.workflow).await {
            Ok(runs) => runs,
            Err(error) => {
                debug!(repo, %error, "could not list runs before dispatching; will retry");
                return false;
            }
        };
        // Never for a manual fire: it was asked for a dispatch, and gets one.
        let manual = self.current(key).is_some_and(|c| c.manual);
        if first
            && !manual
            && let Some(run) = self.adoptable(key, git_ref, job, &runs)
        {
            info!(
                job = key.job,
                repo,
                run_id = run.id,
                "adopting GitHub's own scheduled run"
            );
            let (id, attempt, created) = (run.id, run.run_attempt, run.created_at);
            let saved = self.store.tasks.get(key).cloned();
            // The dependency watermark is when the adopted run began: it may
            // already have opened its update pull requests.
            self.mark_attempt(key, now, created.min(now));
            self.start_tracking(key, id, attempt, false);
            // Unrecorded, an adoption could be forgotten on restart and the
            // occurrence dispatched again once the adopted run completed.
            if !self.persist() {
                self.restore(key, saved);
                return false;
            }
            return true;
        }

        let saved = self.store.tasks.get(key).cloned();
        self.mark_attempt(key, now, now);
        // Read at the last moment before the request, not the tick's start: a
        // window that opens early can close before GitHub has listed a run
        // that was in fact created. Never later than the request either,
        // since it is the lower bound a matching run must have been created
        // after.
        let since = self.clock.now();
        self.set_phase(
            key,
            Phase::Locating {
                since,
                exclude: runs.iter().map(|run| run.id).collect(),
                git_ref: Some(git_ref.to_owned()),
            },
        );
        if !self.persist() {
            // Without the intent on disk a restart could dispatch this
            // occurrence again, so nothing is sent -- and nothing is spent:
            // the occurrence goes back to exactly where it was.
            self.restore(key, saved);
            return false;
        }

        match self
            .api
            .dispatch(repo, &job.workflow, git_ref, &job.inputs)
            .await
        {
            DispatchOutcome::Created(run_id) => {
                info!(job = key.job, repo, run_id, "dispatched");
                self.start_tracking(key, run_id, 1, false);
            }
            DispatchOutcome::AcceptedWithoutId => {
                info!(job = key.job, repo, "dispatched; locating run");
            }
            DispatchOutcome::Ambiguous(reason) => {
                warn!(
                    job = key.job,
                    repo, reason, "dispatch outcome unknown; checking for a run before retrying"
                );
            }
            DispatchOutcome::NotSent(reason) => {
                // Nothing reached GitHub, so nothing was spent: back to
                // exactly where it was, to go out on a later tick.
                debug!(
                    job = key.job,
                    repo, reason, "dispatch held back by the rate-limit reserve"
                );
                self.restore(key, saved);
                self.persist();
                return false;
            }
            DispatchOutcome::Rejected(reason) => {
                warn!(job = key.job, repo, reason, "dispatch rejected");
                self.finish(key, Outcome::Rejected, now);
                self.persist();
                return false;
            }
        }
        self.persist();
        true
    }

    /// Puts a task's state back to a snapshot taken before a write that was
    /// abandoned.
    fn restore(&mut self, key: &TaskKey, saved: Option<TaskState>) {
        match saved {
            Some(state) => {
                self.store.tasks.insert(key.clone(), state);
            }
            None => {
                self.store.tasks.remove(key);
            }
        }
    }

    /// Whether another task has a dispatch of `workflow` in the same
    /// repository whose run has not been identified yet.
    fn unresolved_dispatch_elsewhere(&self, key: &TaskKey, workflow: &str) -> bool {
        self.store.tasks.iter().any(|(other, state)| {
            other != key
                && other.repo == key.repo
                && self
                    .tasks
                    .get(other)
                    .and_then(|task| self.config.jobs.get(task.job))
                    .is_some_and(|job| job.workflow == workflow)
                && state
                    .current
                    .as_ref()
                    .is_some_and(|c| matches!(c.phase, Phase::Locating { .. }))
        })
    }

    /// Runs some task owns: the one it is following, and the one it last
    /// finished with.
    ///
    /// The finished ones matter as much as the live ones. A sibling's run can
    /// be identified from its dispatch response before the runs listing shows
    /// it, so it may be missing from another dispatch's pre-dispatch
    /// exclusions -- and if the sibling has finished by the time that other
    /// dispatch is located, only its last run id still proves whose it was.
    fn followed_runs(&self) -> HashSet<u64> {
        self.store
            .tasks
            .values()
            .flat_map(|state| {
                [
                    state.current.as_ref().and_then(|c| c.run_id),
                    state.last_run_id,
                ]
            })
            .flatten()
            .collect()
    }

    /// GitHub's own scheduled run of this workflow, if the job opted in and one
    /// is in progress that does this occurrence's work.
    ///
    /// Only for a job with `adopt_scheduled_runs`: a scheduled run gets no
    /// `inputs` context and can take different paths through a workflow that
    /// branches on its trigger, so equivalence is the operator's call, never
    /// assumed. Only `schedule` runs qualify: a dispatched run's inputs are
    /// not visible in the runs listing, so no `workflow_dispatch` run -- a
    /// human's, or another job's -- is ever taken as equivalent. Never for a
    /// manual fire. Where two
    /// jobs share one workflow in one repository, even a scheduled run cannot
    /// be attributed to either, so neither adopts. The run must also be on
    /// the job's ref, not followed by another task, and created no earlier
    /// than this occurrence came due -- an older one is GitHub's late firing
    /// of an earlier tick.
    fn adoptable<'r>(
        &self,
        key: &TaskKey,
        git_ref: &str,
        job: &JobConfig,
        runs: &'r [RunInfo],
    ) -> Option<&'r RunInfo> {
        if !job.adopt_scheduled_runs {
            return None;
        }
        let sharing = self
            .tasks
            .iter()
            .filter(|(k, task)| {
                k.repo == key.repo
                    && self
                        .config
                        .jobs
                        .get(task.job)
                        .is_some_and(|other| other.workflow == job.workflow)
            })
            .count();
        if sharing > 1 {
            return None;
        }
        let followed = self.followed_runs();
        let due = self.current(key)?.due;
        // Created at or after this occurrence came due -- exactly, with no
        // skew allowance: GitHub never fires early, and a scheduled run from
        // before the due time is its late firing of an earlier tick, which
        // crediting here would silently drop this one.
        let since = due;
        // And before the next occurrence: a run from then is the next
        // occurrence's, which supersedes this one if it is still waiting.
        let until = self
            .tasks
            .get(key)
            .and_then(|task| self.schedules.get(task.job))
            .and_then(|schedule| schedule.next_after(due))
            .unwrap_or(Timestamp::MAX);
        runs.iter().find(|run| {
            run.status != RunStatus::Completed
                && run.event == "schedule"
                && run.created_at >= since
                && run.created_at < until
                && run.head_branch.as_deref() == Some(git_ref)
                && !followed.contains(&run.id)
        })
    }

    fn would_dispatch(&mut self, key: &TaskKey, now: Timestamp) {
        let Some(task) = self.tasks.get(key) else {
            return;
        };
        let Some(due) = self.current(key).map(|c| c.due) else {
            return;
        };
        // Until the next occurrence: a run after that is the next one's.
        let window = self
            .schedules
            .get(task.job)
            .and_then(|schedule| schedule.next_after(due))
            .map_or(MAX_OBSERVE_WINDOW, |next| {
                next.duration_since(due)
                    .unsigned_abs()
                    .min(MAX_OBSERVE_WINDOW)
            });
        let deadline = later(due, window);
        info!(job = key.job, repo = task.repo, %due, "dry run: would dispatch now");
        self.mark_attempt(key, now, now);
        self.set_phase(key, Phase::Observing { deadline });
    }

    /// Counts an attempt. The first also records when the occurrence started:
    /// `watermark` is the dependency watermark (the start of an adopted run,
    /// otherwise `now`), and lateness is measured to `now`.
    fn mark_attempt(&mut self, key: &TaskKey, now: Timestamp, watermark: Timestamp) {
        if let Some(state) = self.store.tasks.get_mut(key)
            && let Some(current) = state.current.as_mut()
        {
            current.attempts = current.attempts.saturating_add(1);
            current.retry = None;
            if current.started_at.is_none() {
                current.started_at = Some(watermark);
                state.last_started_at = Some(watermark);
                state.last_lateness_seconds = Some(now.duration_since(current.due).as_secs());
            }
        }
    }

    /// Starts following a run. The queue timeout measures from *now*, read
    /// from the clock rather than the tick's start: a dispatch that went out
    /// late in a slow tick has only been queued since then.
    fn start_tracking(&mut self, key: &TaskKey, run_id: u64, attempt: u32, observed: bool) {
        let since = self.clock.now();
        if let Some(current) = self.current_mut(key) {
            current.run_id = Some(run_id);
            current.phase = Phase::Tracking {
                run_id,
                attempt,
                since,
                observed,
                poll_failing_since: None,
            };
        }
    }

    /// Starts or clears the clock on a tracked run's failing polls.
    fn set_poll_failing_since(&mut self, key: &TaskKey, value: Option<Timestamp>) {
        if let Some(current) = self.current_mut(key)
            && let Phase::Tracking {
                poll_failing_since, ..
            } = &mut current.phase
        {
            *poll_failing_since = value;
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
        if let Some(current) = self.current_mut(key) {
            current.retry = Some(retry);
            current.phase = Phase::Backoff { until };
        }
        self.persist();
    }

    fn finish(&mut self, key: &TaskKey, outcome: Outcome, now: Timestamp) {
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

    /// Where a task's runs live: repository, workflow, and -- once validated
    /// -- the ref it runs on.
    fn target(&self, key: &TaskKey) -> Option<Target> {
        let task = self.tasks.get(key)?;
        let job = self.config.jobs.get(task.job)?;
        let git_ref = match &task.validation {
            Validation::Valid { git_ref, .. } => Some(git_ref.clone()),
            _ => None,
        };
        Some(Target {
            repo: task.repo.clone(),
            workflow: job.workflow.clone(),
            git_ref,
        })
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
///
/// Runs listed just before the dispatch are excluded by id: the skew
/// allowance alone would admit one that finished seconds earlier, and the
/// occurrence would be judged by somebody else's run.
fn earliest_dispatch_since<'r>(
    runs: &'r [RunInfo],
    since: Timestamp,
    exclude: &[u64],
    git_ref: Option<&str>,
) -> Option<&'r RunInfo> {
    runs.iter()
        .filter(|run| {
            run.event == "workflow_dispatch"
                && run.created_at >= earlier(since, CLOCK_SKEW)
                && !exclude.contains(&run.id)
                && git_ref.is_none_or(|r| run.head_branch.as_deref().is_none_or(|b| b == r))
        })
        .min_by_key(|run| run.created_at)
}

/// Where a task's runs live.
#[derive(Debug, Clone)]
struct Target {
    repo: String,
    workflow: String,
    git_ref: Option<String>,
}

/// A cancel in progress, as stored in [`Phase::Cancelling`].
#[derive(Debug, Clone, Copy)]
struct PendingCancel {
    run_id: u64,
    refused: bool,
    since: Option<Timestamp>,
    sent: bool,
}

/// What came of a cancel request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelSent {
    /// Accepted, or possibly accepted.
    Sent,
    /// Definitively refused; asking again will not help.
    Refused,
    /// Refused locally by the rate-limit reserve; nothing reached GitHub.
    NotSent,
}

/// A run being followed, as stored in [`Phase::Tracking`].
#[derive(Debug, Clone, Copy)]
struct TrackedRun {
    run_id: u64,
    attempt: u32,
    since: Timestamp,
    observed: bool,
    poll_failing_since: Option<Timestamp>,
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
