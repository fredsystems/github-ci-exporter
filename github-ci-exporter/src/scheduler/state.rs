//! What the scheduler remembers across restarts.
//!
//! A restart must neither fire a job twice nor forget one in flight, so every
//! task's last handled occurrence and its current attempt are written to
//! `scheduler.json` in the state directory after every change. The write is
//! tmp-then-rename, like the `ETag` cache, so a crash mid-write leaves the
//! previous file intact rather than a truncated one.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use tracing::warn;

/// Bump when the persisted shape changes. A mismatch starts the scheduler with
/// no memory, which baselines every task to its latest occurrence -- nothing
/// fires spuriously, at the cost of not catching up one missed occurrence.
///
/// * 1 -- initial format.
/// * 2 -- retry intent, observation-only tracking, cancellation and re-run
///   confirmation phases, and pre-dispatch run exclusions are persisted.
const STATE_FORMAT_VERSION: u32 = 2;

/// Identifies one task: a job applied to one repository.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TaskKey {
    pub job: String,
    /// `owner/name`, lowercased.
    pub repo: String,
}

impl TaskKey {
    #[must_use]
    pub fn new(job: &str, repo: &str) -> Self {
        Self {
            job: job.to_owned(),
            repo: repo.to_ascii_lowercase(),
        }
    }

    #[must_use]
    pub fn owner(&self) -> &str {
        self.repo
            .split_once('/')
            .map_or(self.repo.as_str(), |(owner, _)| owner)
    }

    /// The `job|owner/name` form used as a JSON object key.
    fn encode(&self) -> String {
        format!("{}|{}", self.job, self.repo)
    }

    /// Splits at the *last* `|`: a job name may contain one, a GitHub
    /// repository name cannot.
    fn decode(raw: &str) -> Option<Self> {
        let (job, repo) = raw.rsplit_once('|')?;
        Some(Self::new(job, repo))
    }
}

/// How an occurrence ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Success,
    /// The run failed in its own code. Not retried.
    Failure,
    /// Something other than the scheduler cancelled the run -- typically a
    /// newer run superseding it in the same concurrency group.
    Cancelled,
    /// Every attempt failed on GitHub's side.
    GaveUp,
    /// GitHub refused the dispatch: disabled workflow, bad ref or input.
    Rejected,
    /// Due while the scheduler was down, and past its catch-up window by the
    /// time it came back.
    Missed,
    /// Dry run: GitHub's own scheduled run was observed and completed.
    ObservedGithubRun,
    /// Dry run: GitHub never produced a scheduled run for this occurrence.
    ObservedNothing,
    /// The run being followed was deleted. Not redispatched: whoever deleted
    /// it presumably meant to.
    RunMissing,
    /// GitHub could not be asked whether a run exists for so long that the
    /// occurrence was abandoned. Not redispatched, since a run may exist;
    /// not reported as success or as GitHub skipping it, since neither is
    /// known.
    Unresolved,
}

impl Outcome {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failure => "failure",
            Self::Cancelled => "cancelled",
            Self::GaveUp => "gave_up",
            Self::Rejected => "rejected",
            Self::Missed => "missed",
            Self::ObservedGithubRun => "observed_github_run",
            Self::ObservedNothing => "observed_nothing",
            Self::RunMissing => "run_missing",
            Self::Unresolved => "unresolved",
        }
    }

    pub const ALL: [Self; 10] = [
        Self::Success,
        Self::Failure,
        Self::Cancelled,
        Self::GaveUp,
        Self::Rejected,
        Self::Missed,
        Self::ObservedGithubRun,
        Self::ObservedNothing,
        Self::RunMissing,
        Self::Unresolved,
    ];
}

/// How a failed attempt is to be retried. Persisted with the occurrence, so a
/// restart during backoff retries the same way it would have without one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Retry {
    /// Dispatch a fresh run.
    Redispatch,
    /// Re-run only the failed jobs of this run, keeping the matrix entries
    /// that passed. `next_attempt` is the `run_attempt` that proves it took.
    Rerun { run_id: u64, next_attempt: u32 },
}

/// Where an occurrence in progress is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum Phase {
    /// Due, not yet dispatched: waiting on a dependency or on capacity.
    Waiting,
    /// A previous attempt failed on GitHub's side; the next one starts at
    /// `until`.
    Backoff { until: Timestamp },
    /// A dispatch is about to go out, or went out without GitHub saying which
    /// run it created -- a `204`, or an ambiguous failure that may or may not
    /// have created one. Entered and persisted *before* the request, so a
    /// crash between the request and the save is reconciled rather than
    /// dispatched again.
    ///
    /// Recent runs are searched for one created after `since` that is not in
    /// `exclude`, the runs that already existed before the dispatch. Only a
    /// listing that succeeded and found nothing, past the locate window, ever
    /// justifies dispatching again.
    Locating {
        since: Timestamp,
        #[serde(default)]
        exclude: Vec<u64>,
        /// The ref the dispatch was sent for. Recorded with the request so
        /// reconciliation matches what was asked for, even if validation is
        /// pending after a restart or the default branch has since changed.
        #[serde(default)]
        git_ref: Option<String>,
    },
    /// Following a run to completion. `attempt` is the `run_attempt` the run
    /// must reach before its conclusion counts, so a re-run is not judged by
    /// the conclusion of the attempt it replaced. `since` is when tracking of
    /// this attempt began, which is what the queued timeout measures from --
    /// a re-run keeps its run's original `created_at`.
    ///
    /// `observed` marks a run the scheduler did not start and must never act
    /// on: GitHub's own scheduled run, watched in a dry run. Persisted, so a
    /// restart into live mode does not start cancelling it.
    ///
    /// `poll_failing_since` is set while polls of the run keep failing and
    /// cleared by the next one that succeeds, so a healthy long run is never
    /// abandoned but one GitHub cannot report on is, as `unresolved`.
    Tracking {
        run_id: u64,
        attempt: u32,
        since: Timestamp,
        #[serde(default)]
        observed: bool,
        #[serde(default)]
        poll_failing_since: Option<Timestamp>,
    },
    /// A run stuck in the queue was asked to cancel. Its slot is held until
    /// GitHub confirms it is no longer running: a `202` only means the request
    /// was accepted, and a run that started in the meantime is followed
    /// rather than replaced. `refused` records that GitHub definitively
    /// refused the cancel, after which it is not asked again -- only polled.
    ///
    /// Bounded by `since`: a run that is still queued `queued_timeout` after
    /// the cancel -- refused, or accepted and ignored -- ends the occurrence as
    /// given up rather than holding its slot forever.
    ///
    /// `sent` is false between the intent being saved and the request
    /// going out. A phase restored with it false may never have been sent,
    /// so it is sent (cancelling is idempotent) before the deadline can end
    /// the occurrence.
    Cancelling {
        run_id: u64,
        #[serde(default)]
        refused: bool,
        #[serde(default)]
        since: Option<Timestamp>,
        #[serde(default)]
        sent: bool,
    },
    /// A re-run of failed jobs was requested without a clear answer. The run
    /// is polled for `next_attempt`; nothing else is written until that
    /// settles, so an accepted re-run is never duplicated by a fresh dispatch.
    ConfirmingRerun {
        run_id: u64,
        next_attempt: u32,
        since: Timestamp,
    },
    /// Dry run: waiting for the run GitHub's own `schedule:` should produce,
    /// until `deadline`.
    Observing { deadline: Timestamp },
}

/// An occurrence being worked on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Current {
    /// When it was due. For a manual fire, when it was requested.
    pub due: Timestamp,
    /// Requested through the fire endpoint, which dispatches for real even in
    /// dry run and skips dependency and capacity checks.
    pub manual: bool,
    /// Dispatches made so far, the first included.
    pub attempts: u32,
    pub phase: Phase,
    /// When the first dispatch went out, or in dry run would have.
    pub started_at: Option<Timestamp>,
    /// The run being followed or last followed, for the status endpoint.
    pub run_id: Option<u64>,
    /// Set if a dependency was given up on after `max_wait`.
    pub dependency_timed_out: bool,
    /// How the next attempt retries, set when entering backoff.
    #[serde(default)]
    pub retry: Option<Retry>,
}

impl Current {
    #[must_use]
    pub const fn new(due: Timestamp, manual: bool) -> Self {
        Self {
            due,
            manual,
            attempts: 0,
            phase: Phase::Waiting,
            started_at: None,
            run_id: None,
            dependency_timed_out: false,
            retry: None,
        }
    }

    /// Whether this occurrence holds a slot against the per-owner cap: any
    /// run the scheduler started, or may have started, that has not been
    /// confirmed finished. A run merely observed holds none.
    #[must_use]
    pub const fn in_flight(&self) -> bool {
        matches!(
            self.phase,
            Phase::Locating { .. }
                | Phase::Tracking {
                    observed: false,
                    ..
                }
                | Phase::Cancelling { .. }
                | Phase::ConfirmingRerun { .. }
        )
    }
}

/// Everything remembered about one task.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskState {
    /// The latest occurrence that was started or deliberately skipped. An
    /// occurrence at or before this is never started again.
    pub handled_through: Option<Timestamp>,
    pub current: Option<Current>,
    pub last_outcome: Option<Outcome>,
    pub last_started_at: Option<Timestamp>,
    pub last_finished_at: Option<Timestamp>,
    /// Lateness of the last start relative to its due time, in seconds.
    pub last_lateness_seconds: Option<i64>,
    /// Attempts the last finished occurrence used.
    pub last_attempts: Option<u32>,
    pub last_run_id: Option<u64>,
    /// Dry run: how long after its due time GitHub's own run was created.
    pub last_github_lag_seconds: Option<i64>,
}

#[derive(Debug, Serialize, Deserialize)]
struct StateFile {
    version: u32,
    tasks: BTreeMap<String, TaskState>,
}

/// The persisted task table.
#[derive(Debug, Default)]
pub struct Store {
    path: Option<PathBuf>,
    pub tasks: BTreeMap<TaskKey, TaskState>,
}

impl Store {
    /// Loads `path`, or starts empty if it is missing, unreadable, or written
    /// by another format version.
    #[must_use]
    pub fn load(path: &Path) -> Self {
        let tasks = match std::fs::read_to_string(path) {
            Ok(raw) => match serde_json::from_str::<StateFile>(&raw) {
                Ok(file) if file.version == STATE_FORMAT_VERSION => file
                    .tasks
                    .into_iter()
                    .filter_map(|(key, state)| Some((TaskKey::decode(&key)?, state)))
                    .collect(),
                Ok(_) => {
                    warn!(path = %path.display(), "scheduler state is another format version; starting fresh");
                    BTreeMap::new()
                }
                Err(error) => {
                    warn!(path = %path.display(), %error, "scheduler state is unreadable; starting fresh");
                    BTreeMap::new()
                }
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(error) => {
                warn!(path = %path.display(), %error, "could not read scheduler state; starting fresh");
                BTreeMap::new()
            }
        };
        Self {
            path: Some(path.to_path_buf()),
            tasks,
        }
    }

    /// A store that is never written, for tests.
    #[must_use]
    pub fn in_memory() -> Self {
        Self::default()
    }

    /// Writes the table, if this store has a path.
    ///
    /// # Errors
    /// Returns an error if the directory cannot be created or written.
    pub fn save(&self) -> std::io::Result<()> {
        let Some(path) = self.path.as_ref() else {
            return Ok(());
        };
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = StateFile {
            version: STATE_FORMAT_VERSION,
            tasks: self
                .tasks
                .iter()
                .map(|(key, state)| (key.encode(), state.clone()))
                .collect(),
        };
        let encoded = serde_json::to_string_pretty(&file)?;
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, encoded)?;
        std::fs::rename(&tmp, path)
    }
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    reason = "panicking is how a test reports failure"
)]
mod tests {
    use super::*;

    #[test]
    fn state_round_trips_through_disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("scheduler.json");
        let mut store = Store::load(&path);
        assert!(store.tasks.is_empty(), "a missing file starts empty");

        let due: Timestamp = "2026-12-06T05:00:00Z".parse().expect("ts");
        let mut current = Current::new(due, false);
        current.attempts = 1;
        current.phase = Phase::Tracking {
            run_id: 42,
            attempt: 1,
            since: due,
            observed: false,
            poll_failing_since: None,
        };
        store.tasks.insert(
            TaskKey::new("weekly", "SDR-Enthusiasts/Docker-Tar1090"),
            TaskState {
                handled_through: Some(due),
                current: Some(current),
                ..TaskState::default()
            },
        );
        store.save().expect("save");

        let reloaded = Store::load(&path);
        assert_eq!(reloaded.tasks, store.tasks);
        let key = reloaded.tasks.keys().next().expect("one task");
        assert_eq!(key.repo, "sdr-enthusiasts/docker-tar1090");
        assert_eq!(key.owner(), "sdr-enthusiasts");
    }

    #[test]
    fn a_job_name_containing_the_delimiter_round_trips() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("scheduler.json");
        let mut store = Store::load(&path);
        let key = TaskKey::new("weekly|auto", "fredsystems/nixos");
        store.tasks.insert(key.clone(), TaskState::default());
        store.save().expect("save");
        let reloaded = Store::load(&path);
        assert_eq!(reloaded.tasks.keys().collect::<Vec<_>>(), [&key]);
    }

    #[test]
    fn a_retry_plan_and_an_observation_flag_survive_a_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("scheduler.json");
        let due: Timestamp = "2026-12-06T05:00:00Z".parse().expect("ts");
        let mut store = Store::load(&path);
        let mut backing_off = Current::new(due, false);
        backing_off.phase = Phase::Backoff { until: due };
        backing_off.retry = Some(Retry::Rerun {
            run_id: 7,
            next_attempt: 2,
        });
        let mut observing = Current::new(due, false);
        observing.phase = Phase::Tracking {
            run_id: 8,
            attempt: 1,
            since: due,
            observed: true,
            poll_failing_since: None,
        };
        for (job, current) in [("a", backing_off), ("b", observing)] {
            store.tasks.insert(
                TaskKey::new(job, "fredsystems/nixos"),
                TaskState {
                    current: Some(current),
                    ..TaskState::default()
                },
            );
        }
        store.save().expect("save");
        assert_eq!(Store::load(&path).tasks, store.tasks);
        let observed = store
            .tasks
            .get(&TaskKey::new("b", "fredsystems/nixos"))
            .and_then(|s| s.current.as_ref())
            .expect("current");
        assert!(!observed.in_flight(), "an observed run holds no slot");
    }

    #[test]
    fn a_corrupt_or_foreign_version_file_starts_fresh() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("scheduler.json");
        std::fs::write(&path, "{not json").expect("write");
        assert!(Store::load(&path).tasks.is_empty());

        std::fs::write(&path, r#"{"version": 999, "tasks": {"a|b/c": {}}}"#).expect("write");
        assert!(Store::load(&path).tasks.is_empty());
    }
}
