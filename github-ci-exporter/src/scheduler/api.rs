//! The GitHub operations the scheduler needs, as a trait.
//!
//! The engine is written against [`SchedulerApi`] rather than against
//! [`crate::github::Client`] so its decisions -- retry or not, wait or not,
//! adopt or dispatch -- can be tested against a scripted fake, without a mock
//! HTTP server standing in for every branch of the state machine.
//! [`super::github::GitHubApi`] is the real implementation.

use std::{collections::BTreeMap, future::Future};

use jiff::Timestamp;
use serde::{Deserialize, Serialize};

/// Why an API call did not produce an answer.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ApiError {
    /// Transport failures, `5xx`, rate limiting: worth asking again later.
    #[error("transient: {0}")]
    Transient(String),
    /// The request was understood and refused. Asking again will not help.
    #[error("rejected: {0}")]
    Rejected(String),
    /// The thing asked about does not exist -- a deleted run, a missing
    /// workflow file. Distinct from [`Self::Rejected`] because a run that is
    /// gone is a terminal fact about it, not a refusal to answer.
    #[error("not found: {0}")]
    NotFound(String),
    /// Refused locally, before any request went out: the rate-limit
    /// budget is below its reserve. Certain to have had no effect, so it
    /// costs no attempt and needs no reconciliation.
    #[error("not sent: {0}")]
    NotSent(String),
}

/// What validation needs to know about a repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepoInfo {
    pub default_branch: String,
    pub archived: bool,
}

/// What validation needs to know about one workflow file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowInfo {
    /// `active`, `disabled_manually`, `disabled_inactivity`, ...
    pub state: String,
    /// The events the file declares under `on:`.
    pub triggers: Vec<String>,
    /// The file's own `schedule:` crons. Non-empty means GitHub will also
    /// fire it, which is expected in dry-run and a double-run in live mode.
    pub github_crons: Vec<String>,
}

impl WorkflowInfo {
    #[must_use]
    pub fn accepts_dispatch(&self) -> bool {
        self.triggers.iter().any(|t| t == "workflow_dispatch")
    }

    #[must_use]
    pub fn is_active(&self) -> bool {
        self.state == "active"
    }
}

/// A run's lifecycle, collapsed to what the engine distinguishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunStatus {
    /// Waiting for a runner: `queued`, `pending`, `requested`.
    Queued,
    /// Held for a deployment review. Not stuck: cancelling it would discard
    /// the pending approval, so the queue timeout does not apply.
    Waiting,
    InProgress,
    Completed,
}

impl RunStatus {
    #[must_use]
    pub fn from_api(status: &str) -> Self {
        match status {
            "in_progress" => Self::InProgress,
            "waiting" => Self::Waiting,
            "completed" => Self::Completed,
            _ => Self::Queued,
        }
    }
}

/// One workflow run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunInfo {
    pub id: u64,
    pub status: RunStatus,
    /// Set once completed: `success`, `failure`, `cancelled`, `timed_out`,
    /// `startup_failure`, `neutral`, `skipped`, `action_required`, `stale`.
    pub conclusion: Option<String>,
    pub event: String,
    /// The branch or tag the run executed against.
    #[serde(default)]
    pub head_branch: Option<String>,
    pub created_at: Timestamp,
    /// 1 for the original run, incremented by every re-run.
    pub run_attempt: u32,
}

/// The result of a dispatch request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchOutcome {
    /// GitHub created the run and said which.
    Created(u64),
    /// GitHub accepted the request but did not return the run, which is the
    /// pre-2026 `204` behaviour. The run has to be found by listing.
    AcceptedWithoutId,
    /// GitHub refused: the workflow is disabled, lacks `workflow_dispatch`,
    /// the ref or an input is wrong. Not retried.
    Rejected(String),
    /// No usable answer: a `5xx`, a timeout, a dropped connection, a rate
    /// limit. The run **may** have been created, so the engine looks for it
    /// before dispatching again.
    Ambiguous(String),
    /// Refused locally before the request went out -- see
    /// [`ApiError::NotSent`]. Nothing happened at GitHub.
    NotSent(String),
}

/// An open pull request, for deciding whether an upstream job has settled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullInfo {
    pub number: u64,
    pub head_ref: String,
    pub updated_at: Timestamp,
}

/// The open pull requests most recently updated, newest first.
///
/// `truncated` is set when the listing filled its page, so older-updated
/// pull requests may exist beyond it. Because the listing is sorted by update
/// time, everything updated after the last entry is present; a caller asking
/// "was anything updated since T" can trust the answer unless the last entry
/// is itself newer than T.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OpenPulls {
    pub pulls: Vec<PullInfo>,
    pub truncated: bool,
}

/// Everything the scheduler asks of GitHub. Repositories are `owner/name`.
///
/// Every method returns a `Send` future so the engine can run on its own
/// task.
pub trait SchedulerApi: Send + Sync {
    fn repo_info(&self, repo: &str) -> impl Future<Output = Result<RepoInfo, ApiError>> + Send;

    /// `Ok(None)` when the workflow file does not exist on the default
    /// branch.
    fn workflow_info(
        &self,
        repo: &str,
        default_branch: &str,
        workflow: &str,
    ) -> impl Future<Output = Result<Option<WorkflowInfo>, ApiError>> + Send;

    /// The workflow's most recent runs, newest first, any event or branch.
    fn recent_runs(
        &self,
        repo: &str,
        workflow: &str,
    ) -> impl Future<Output = Result<Vec<RunInfo>, ApiError>> + Send;

    fn run(
        &self,
        repo: &str,
        run_id: u64,
    ) -> impl Future<Output = Result<RunInfo, ApiError>> + Send;

    /// Whether every failed job in a completed run failed for reasons that
    /// are GitHub's, not the workflow's -- see the implementation for the
    /// exact rule.
    fn failure_is_infrastructure(
        &self,
        repo: &str,
        run_id: u64,
    ) -> impl Future<Output = Result<bool, ApiError>> + Send;

    fn dispatch(
        &self,
        repo: &str,
        workflow: &str,
        git_ref: &str,
        inputs: &BTreeMap<String, String>,
    ) -> impl Future<Output = DispatchOutcome> + Send;

    fn rerun_failed_jobs(
        &self,
        repo: &str,
        run_id: u64,
    ) -> impl Future<Output = Result<(), ApiError>> + Send;

    fn cancel(&self, repo: &str, run_id: u64) -> impl Future<Output = Result<(), ApiError>> + Send;

    fn open_pulls(&self, repo: &str) -> impl Future<Output = Result<OpenPulls, ApiError>> + Send;
}
