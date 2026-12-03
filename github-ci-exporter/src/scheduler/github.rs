//! [`SchedulerApi`] over the GitHub REST API.
//!
//! One [`Client`] per owner, each with its own token -- see
//! [`super::config::SchedulerConfig::token_files`]. Reads go through the
//! `ETag` cache like the collector's, so polling an in-flight run every tick
//! costs nothing while it has not changed. Writes go through
//! [`Client::post_json`], which never retries on its own: a dispatch that
//! failed ambiguously is resolved by the engine, which looks for the run
//! before asking again.

use std::collections::{BTreeMap, HashMap};

use jiff::Timestamp;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};

use super::api::{
    ApiError, DispatchOutcome, OpenPulls, PullInfo, RepoInfo, RunInfo, RunStatus, SchedulerApi,
    WorkflowInfo,
};
use crate::{
    github::{Client, ClientError, rest},
    model::Repo,
};

/// Runs fetched when looking for an existing or just-dispatched run: the API
/// maximum. A workflow's own listing is not diluted by its siblings, so a
/// run still in flight is hidden behind 100 newer runs of the same workflow
/// only if it has been running for 100 cycles of it.
const RECENT_RUNS: usize = 100;

/// The API maximum for both the jobs and the pull request listings.
const PAGE_SIZE: usize = 100;

/// Jobs pages read before a failure is classified from what was seen. A
/// matrix this large -- 1000 jobs -- is not one this fleet runs.
const MAX_JOB_PAGES: usize = 10;

/// The real implementation: a client per owner.
#[derive(Debug)]
pub struct GitHubApi {
    clients: HashMap<String, Client>,
}

impl GitHubApi {
    /// `clients` is keyed by owner; lookups are case-insensitive.
    #[must_use]
    pub fn new(clients: HashMap<String, Client>) -> Self {
        Self {
            clients: clients
                .into_iter()
                .map(|(owner, client)| (owner.to_ascii_lowercase(), client))
                .collect(),
        }
    }

    fn client(&self, repo: &str) -> Result<&Client, ApiError> {
        let owner = repo.split_once('/').map_or(repo, |(owner, _)| owner);
        self.clients
            .get(&owner.to_ascii_lowercase())
            .ok_or_else(|| ApiError::Rejected(format!("no scheduler token for owner `{owner}`")))
    }
}

/// Whether a response is GitHub throttling, a reason to wait, rather than a
/// permissions refusal, which is not.
///
/// Decided by the client from status and headers (`throttled`, see
/// [`crate::github::client::is_throttled`]). The body's wording is only a
/// fallback for a throttled response that arrives without the headers.
fn is_rate_limit(status: StatusCode, throttled: bool, body: &str) -> bool {
    throttled
        || status == StatusCode::TOO_MANY_REQUESTS
        || (status == StatusCode::FORBIDDEN && body.to_ascii_lowercase().contains("rate limit"))
}

fn classify(error: &ClientError) -> ApiError {
    match error {
        ClientError::Status { status, .. } if status.as_u16() == 404 => {
            ApiError::NotFound(error.to_string())
        }
        ClientError::Status {
            status,
            body,
            throttled,
            ..
        } if is_rate_limit(*status, *throttled, body) => ApiError::Transient(error.to_string()),
        ClientError::Status { status, .. } if status.is_client_error() => {
            ApiError::Rejected(error.to_string())
        }
        ClientError::Unauthorized { .. } => ApiError::Rejected(error.to_string()),
        ClientError::RateLimited { .. } => ApiError::NotSent(error.to_string()),
        _ => ApiError::Transient(error.to_string()),
    }
}

#[derive(Debug, Deserialize)]
struct RepoResponse {
    default_branch: String,
    archived: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct RepoProjection {
    default_branch: String,
    archived: bool,
}

#[derive(Debug, Deserialize)]
struct WorkflowResponse {
    state: String,
}

#[derive(Debug, Deserialize)]
struct RunsResponse {
    workflow_runs: Vec<RunEntry>,
}

#[derive(Debug, Deserialize)]
struct RunEntry {
    id: u64,
    status: String,
    conclusion: Option<String>,
    event: String,
    #[serde(default)]
    head_branch: Option<String>,
    created_at: Timestamp,
    #[serde(default = "first_attempt")]
    run_attempt: u32,
}

const fn first_attempt() -> u32 {
    1
}

impl From<RunEntry> for RunInfo {
    fn from(entry: RunEntry) -> Self {
        Self {
            id: entry.id,
            status: RunStatus::from_api(&entry.status),
            conclusion: entry.conclusion,
            event: entry.event,
            head_branch: entry.head_branch,
            created_at: entry.created_at,
            run_attempt: entry.run_attempt,
        }
    }
}

#[derive(Debug, Deserialize)]
struct JobsResponse {
    total_count: usize,
    jobs: Vec<JobEntry>,
}

/// One page of jobs, reduced to what classification needs.
#[derive(Debug, Serialize, Deserialize)]
struct JobsPage {
    total_count: usize,
    jobs: usize,
    infrastructure: bool,
}

#[derive(Debug, Deserialize)]
struct JobEntry {
    conclusion: Option<String>,
    #[serde(default)]
    steps: Vec<StepEntry>,
}

#[derive(Debug, Deserialize)]
struct StepEntry {
    name: String,
    conclusion: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PullEntry {
    number: u64,
    head: PullHead,
    updated_at: Timestamp,
}

#[derive(Debug, Deserialize)]
struct PullHead {
    #[serde(rename = "ref")]
    git_ref: String,
}

#[derive(Debug, Deserialize)]
struct DispatchResponse {
    workflow_run_id: u64,
}

/// Whether every failed job in a run failed for a reason that is GitHub's.
///
/// A job counts as an infrastructure failure when it failed without any step
/// of its own failing: no steps at all (a runner was never assigned), only
/// `Set up job` failing (the runner could not be provisioned or the action
/// download failed), or steps that never concluded because the runner was
/// lost mid-run. A step that ran the workflow's own code and failed is a real
/// failure, and one of those anywhere in the run means it is not retried:
/// re-running a genuinely broken `nix flake update` only hides it.
///
/// A run with no failed job at all (cancelled siblings, a failure GitHub
/// attributes to the run rather than a job) is treated as infrastructure.
fn jobs_failed_on_infrastructure(jobs: &[JobEntry]) -> bool {
    jobs.iter()
        .filter(|job| job.conclusion.as_deref() == Some("failure"))
        .all(|job| {
            let failed_steps: Vec<&StepEntry> = job
                .steps
                .iter()
                .filter(|step| step.conclusion.as_deref() == Some("failure"))
                .collect();
            failed_steps.is_empty() || failed_steps.iter().all(|step| step.name == "Set up job")
        })
}

impl SchedulerApi for GitHubApi {
    async fn repo_info(&self, repo: &str) -> Result<RepoInfo, ApiError> {
        let client = self.client(repo)?;
        let (info, _) = client
            .get_cached(&format!("/repos/{repo}"), |r: RepoResponse| {
                RepoProjection {
                    default_branch: r.default_branch,
                    archived: r.archived,
                }
            })
            .await
            .map_err(|e| classify(&e))?;
        Ok(RepoInfo {
            default_branch: info.default_branch,
            archived: info.archived,
        })
    }

    async fn workflow_info(
        &self,
        repo: &str,
        default_branch: &str,
        workflow: &str,
    ) -> Result<Option<WorkflowInfo>, ApiError> {
        let client = self.client(repo)?;
        let state = match client
            .get_cached(
                &format!("/repos/{repo}/actions/workflows/{workflow}"),
                |r: WorkflowResponse| r.state,
            )
            .await
        {
            Ok((state, _)) => state,
            Err(error) => match classify(&error) {
                ApiError::NotFound(_) => return Ok(None),
                other => return Err(other),
            },
        };

        let (owner, name) = repo.split_once('/').unwrap_or((repo, ""));
        let target = Repo {
            owner: owner.to_owned(),
            name: name.to_owned(),
            default_branch: default_branch.to_owned(),
        };
        let definition = match rest::fetch_workflow_definition(
            client,
            &target,
            &format!(".github/workflows/{workflow}"),
        )
        .await
        {
            Ok(definition) => definition,
            // GitHub still lists a workflow for a little while after its file
            // is deleted from the default branch.
            Err(error) => match classify(&error) {
                ApiError::NotFound(_) => return Ok(None),
                other => return Err(other),
            },
        };

        Ok(Some(WorkflowInfo {
            state,
            triggers: definition.triggers,
            github_crons: definition.crons,
        }))
    }

    async fn recent_runs(&self, repo: &str, workflow: &str) -> Result<Vec<RunInfo>, ApiError> {
        let client = self.client(repo)?;
        let (runs, _) = client
            .get_cached(
                &format!("/repos/{repo}/actions/workflows/{workflow}/runs?per_page={RECENT_RUNS}"),
                |r: RunsResponse| {
                    r.workflow_runs
                        .into_iter()
                        .map(RunInfo::from)
                        .collect::<Vec<_>>()
                },
            )
            .await
            .map_err(|e| classify(&e))?;
        Ok(runs)
    }

    async fn run(&self, repo: &str, run_id: u64) -> Result<RunInfo, ApiError> {
        let client = self.client(repo)?;
        let (run, _) = client
            .get_cached(
                &format!("/repos/{repo}/actions/runs/{run_id}"),
                |r: RunEntry| RunInfo::from(r),
            )
            .await
            .map_err(|e| classify(&e))?;
        Ok(run)
    }

    /// Reads every page before answering `true`: one real failure on a later
    /// page of a large matrix makes the whole run a real failure. Stops at the
    /// first page with one. A page that fails to load fails the call rather
    /// than classifying from partial data; a matrix past [`MAX_JOB_PAGES`] is
    /// answered `false`, the direction that does not retry.
    async fn failure_is_infrastructure(&self, repo: &str, run_id: u64) -> Result<bool, ApiError> {
        let client = self.client(repo)?;
        let mut seen = 0;
        for page in 1..=MAX_JOB_PAGES {
            let (verdict, _) = client
                .get_cached(
                    &format!(
                        "/repos/{repo}/actions/runs/{run_id}/jobs?filter=latest&per_page={PAGE_SIZE}&page={page}"
                    ),
                    |r: JobsResponse| JobsPage {
                        total_count: r.total_count,
                        jobs: r.jobs.len(),
                        infrastructure: jobs_failed_on_infrastructure(&r.jobs),
                    },
                )
                .await
                .map_err(|e| classify(&e))?;
            if !verdict.infrastructure {
                return Ok(false);
            }
            seen += verdict.jobs;
            if verdict.jobs == 0 || seen >= verdict.total_count {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn dispatch(
        &self,
        repo: &str,
        workflow: &str,
        git_ref: &str,
        inputs: &BTreeMap<String, String>,
    ) -> DispatchOutcome {
        let client = match self.client(repo) {
            Ok(client) => client,
            Err(error) => return DispatchOutcome::Rejected(error.to_string()),
        };
        let payload = serde_json::json!({
            "ref": git_ref,
            "inputs": inputs,
            "return_run_details": true,
        });
        let response = match client
            .post_json(
                &format!("/repos/{repo}/actions/workflows/{workflow}/dispatches"),
                &payload,
            )
            .await
        {
            Ok(response) => response,
            Err(ClientError::Unauthorized { status }) => {
                return DispatchOutcome::Rejected(format!("unauthorized ({status})"));
            }
            Err(error @ ClientError::RateLimited { .. }) => {
                return DispatchOutcome::NotSent(error.to_string());
            }
            Err(error) => return DispatchOutcome::Ambiguous(error.to_string()),
        };

        match response.status {
            StatusCode::NO_CONTENT => DispatchOutcome::AcceptedWithoutId,
            status if status.is_success() => {
                // Accepted, but a body that is not what was asked for still
                // means the run exists; it just has to be found.
                serde_json::from_str::<DispatchResponse>(&response.body)
                    .map_or(DispatchOutcome::AcceptedWithoutId, |body| {
                        DispatchOutcome::Created(body.workflow_run_id)
                    })
            }
            // A secondary rate limit arrives as 403 or 429. Nothing was
            // created, but treating it as ambiguous costs only a lookup.
            status if is_rate_limit(status, response.throttled, &response.body) => {
                DispatchOutcome::Ambiguous(format!("{}: {}", response.status, response.body))
            }
            status if status.is_client_error() => DispatchOutcome::Rejected(format!(
                "{status}: {}",
                response.body.chars().take(300).collect::<String>()
            )),
            status => DispatchOutcome::Ambiguous(format!("{status}")),
        }
    }

    async fn rerun_failed_jobs(&self, repo: &str, run_id: u64) -> Result<(), ApiError> {
        post_expecting_success(
            self.client(repo)?,
            &format!("/repos/{repo}/actions/runs/{run_id}/rerun-failed-jobs"),
        )
        .await
    }

    async fn cancel(&self, repo: &str, run_id: u64) -> Result<(), ApiError> {
        post_expecting_success(
            self.client(repo)?,
            &format!("/repos/{repo}/actions/runs/{run_id}/cancel"),
        )
        .await
    }

    /// Sorted by last update, newest first, so one page holds everything
    /// updated more recently than its last entry. That is the only question
    /// the dependency gate asks, so pagination is not needed: a full page is
    /// flagged `truncated` and the caller treats an answer it cannot be sure
    /// of as unsettled.
    async fn open_pulls(&self, repo: &str) -> Result<OpenPulls, ApiError> {
        let client = self.client(repo)?;
        let (pulls, _) = client
            .get_cached(
                &format!(
                    "/repos/{repo}/pulls?state=open&sort=updated&direction=desc&per_page={PAGE_SIZE}"
                ),
                |r: Vec<PullEntry>| {
                    r.into_iter()
                        .map(|p| PullInfo {
                            number: p.number,
                            head_ref: p.head.git_ref,
                            updated_at: p.updated_at,
                        })
                        .collect::<Vec<_>>()
                },
            )
            .await
            .map_err(|e| classify(&e))?;
        Ok(OpenPulls {
            truncated: pulls.len() >= PAGE_SIZE,
            pulls,
        })
    }
}

async fn post_expecting_success(client: &Client, path: &str) -> Result<(), ApiError> {
    let response = client
        .post_json(path, &serde_json::json!({}))
        .await
        .map_err(|e| classify(&e))?;
    if response.status.is_success() {
        Ok(())
    } else if response.status.is_server_error()
        || is_rate_limit(response.status, response.throttled, &response.body)
    {
        Err(ApiError::Transient(response.status.to_string()))
    } else if response.status == StatusCode::NOT_FOUND {
        Err(ApiError::NotFound(response.status.to_string()))
    } else {
        Err(ApiError::Rejected(format!(
            "{}: {}",
            response.status,
            response.body.chars().take(300).collect::<String>()
        )))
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
    use serde_json::json;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{body_partial_json, method, path, query_param},
    };

    use super::*;

    fn api_for(server: &MockServer) -> GitHubApi {
        let client = Client::new("t", &server.uri(), &format!("{}/graphql", server.uri()))
            .expect("client builds");
        GitHubApi::new(HashMap::from([("FredSystems".to_owned(), client)]))
    }

    fn job(conclusion: &str, steps: &[(&str, &str)]) -> JobEntry {
        JobEntry {
            conclusion: Some(conclusion.to_owned()),
            steps: steps
                .iter()
                .map(|(name, conclusion)| StepEntry {
                    name: (*name).to_owned(),
                    conclusion: Some((*conclusion).to_owned()),
                })
                .collect(),
        }
    }

    #[test]
    fn a_failed_workflow_step_is_a_real_failure() {
        let jobs = [job(
            "failure",
            &[("Set up job", "success"), ("nix flake update", "failure")],
        )];
        assert!(!jobs_failed_on_infrastructure(&jobs));
    }

    #[test]
    fn a_job_that_failed_in_setup_or_with_no_failing_step_is_infrastructure() {
        assert!(jobs_failed_on_infrastructure(&[job(
            "failure",
            &[("Set up job", "failure")]
        )]));
        assert!(jobs_failed_on_infrastructure(&[job("failure", &[])]));
        // The runner was lost mid-step: the step never concluded `failure`.
        assert!(jobs_failed_on_infrastructure(&[job(
            "failure",
            &[("Set up job", "success"), ("Build", "cancelled")]
        )]));
    }

    #[test]
    fn one_real_failure_among_infrastructure_failures_is_not_retried() {
        let jobs = [
            job("failure", &[("Set up job", "failure")]),
            job("failure", &[("Set up job", "success"), ("Test", "failure")]),
            job("success", &[("Set up job", "success")]),
        ];
        assert!(!jobs_failed_on_infrastructure(&jobs));
    }

    #[tokio::test]
    async fn dispatch_sends_ref_inputs_and_asks_for_the_run_id() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(
                "/repos/fredsystems/nixos/actions/workflows/update-flakes.yaml/dispatches",
            ))
            .and(body_partial_json(json!({
                "ref": "main",
                "inputs": {"target": "auto"},
                "return_run_details": true
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "workflow_run_id": 42,
                "run_url": "x",
                "html_url": "y"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = api_for(&server)
            .dispatch(
                "fredsystems/nixos",
                "update-flakes.yaml",
                "main",
                &BTreeMap::from([("target".to_owned(), "auto".to_owned())]),
            )
            .await;
        assert_eq!(outcome, DispatchOutcome::Created(42));
    }

    #[tokio::test]
    async fn dispatch_classifies_204_422_and_502() {
        for (status, expected) in [
            (204, "accepted"),
            (422, "rejected"),
            (404, "rejected"),
            (502, "ambiguous"),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(status).set_body_string("nope"))
                .mount(&server)
                .await;
            let outcome = api_for(&server)
                .dispatch("fredsystems/x", "w.yaml", "main", &BTreeMap::new())
                .await;
            let kind = match outcome {
                DispatchOutcome::AcceptedWithoutId => "accepted",
                DispatchOutcome::Rejected(_) => "rejected",
                DispatchOutcome::Ambiguous(_) => "ambiguous",
                DispatchOutcome::Created(_) => "created",
                DispatchOutcome::NotSent(_) => "not_sent",
            };
            assert_eq!(kind, expected, "status {status}");
        }
    }

    #[tokio::test]
    async fn dispatch_to_an_owner_without_a_token_is_rejected_without_a_request() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let outcome = api_for(&server)
            .dispatch("someone-else/x", "w.yaml", "main", &BTreeMap::new())
            .await;
        assert!(matches!(outcome, DispatchOutcome::Rejected(_)));
    }

    #[tokio::test]
    async fn a_missing_workflow_is_none_not_an_error() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(
                "/repos/fredsystems/x/actions/workflows/update-flakes.yaml",
            ))
            .respond_with(ResponseTemplate::new(404).set_body_string("Not Found"))
            .mount(&server)
            .await;
        let info = api_for(&server)
            .workflow_info("fredsystems/x", "main", "update-flakes.yaml")
            .await;
        assert_eq!(info, Ok(None));
    }

    #[tokio::test]
    async fn workflow_info_reads_state_triggers_and_github_crons() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(
                "/repos/fredsystems/x/actions/workflows/update-flakes.yaml",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"state": "active"})))
            .mount(&server)
            .await;
        let yaml = "on:\n  schedule:\n    - cron: \"0 5 * * 0\"\n  workflow_dispatch:\n";
        Mock::given(method("GET"))
            .and(path(
                "/repos/fredsystems/x/contents/.github/workflows/update-flakes.yaml",
            ))
            .and(query_param("ref", "master"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "content": base64(yaml),
                "encoding": "base64"
            })))
            .mount(&server)
            .await;

        let info = api_for(&server)
            .workflow_info("fredsystems/x", "master", "update-flakes.yaml")
            .await
            .expect("ok")
            .expect("present");
        assert!(info.is_active());
        assert!(info.accepts_dispatch());
        assert_eq!(info.github_crons, ["0 5 * * 0"]);
    }

    #[tokio::test]
    async fn recent_runs_and_open_pulls_are_projected() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/repos/fredsystems/x/actions/workflows/w.yaml/runs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "workflow_runs": [{
                    "id": 9, "status": "in_progress", "conclusion": null,
                    "event": "workflow_dispatch", "created_at": "2026-12-06T05:00:10Z",
                    "run_attempt": 2
                }]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/fredsystems/x/pulls"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
                "number": 3, "head": {"ref": "update-nixpkgs"},
                "updated_at": "2026-12-06T05:03:00Z"
            }])))
            .mount(&server)
            .await;

        let api = api_for(&server);
        let runs = api
            .recent_runs("fredsystems/x", "w.yaml")
            .await
            .expect("ok");
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, RunStatus::InProgress);
        assert_eq!(runs[0].run_attempt, 2);

        let pulls = api.open_pulls("fredsystems/x").await.expect("ok");
        assert_eq!(pulls.pulls[0].head_ref, "update-nixpkgs");
        assert!(!pulls.truncated);
    }

    #[tokio::test]
    async fn rerun_and_cancel_classify_server_errors_as_transient() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(
                "/repos/fredsystems/x/actions/runs/5/rerun-failed-jobs",
            ))
            .respond_with(ResponseTemplate::new(201))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/repos/fredsystems/x/actions/runs/5/cancel"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;
        let api = api_for(&server);
        assert_eq!(api.rerun_failed_jobs("fredsystems/x", 5).await, Ok(()));
        assert!(matches!(
            api.cancel("fredsystems/x", 5).await,
            Err(ApiError::Transient(_))
        ));
    }

    #[tokio::test]
    async fn a_secondary_rate_limit_is_transient_and_a_missing_run_is_not_found() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/repos/fredsystems/x"))
            .respond_with(
                ResponseTemplate::new(403)
                    .set_body_string("You have exceeded a secondary rate limit"),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/fredsystems/x/actions/runs/9"))
            .respond_with(ResponseTemplate::new(404).set_body_string("Not Found"))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/repos/fredsystems/x/actions/runs/9/cancel"))
            .respond_with(ResponseTemplate::new(403).set_body_string("API rate limit exceeded"))
            .mount(&server)
            .await;
        let api = api_for(&server);
        assert!(matches!(
            api.repo_info("fredsystems/x").await,
            Err(ApiError::Transient(_))
        ));
        assert!(matches!(
            api.run("fredsystems/x", 9).await,
            Err(ApiError::NotFound(_))
        ));
        assert!(matches!(
            api.cancel("fredsystems/x", 9).await,
            Err(ApiError::Transient(_))
        ));
    }

    fn jobs_page(total: usize, conclusions: &[(&str, &str)]) -> serde_json::Value {
        json!({
            "total_count": total,
            "jobs": conclusions.iter().map(|(job, step)| json!({
                "conclusion": job,
                "steps": [{"name": "Build", "conclusion": step}]
            })).collect::<Vec<_>>()
        })
    }

    #[tokio::test]
    async fn a_real_failure_on_a_later_jobs_page_is_still_a_real_failure() {
        let server = MockServer::start().await;
        let jobs = "/repos/fredsystems/x/actions/runs/5/jobs";
        Mock::given(method("GET"))
            .and(path(jobs))
            .and(query_param("page", "1"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(jobs_page(2, &[("failure", "cancelled")])),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(jobs))
            .and(query_param("page", "2"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(jobs_page(2, &[("failure", "failure")])),
            )
            .mount(&server)
            .await;
        assert_eq!(
            api_for(&server)
                .failure_is_infrastructure("fredsystems/x", 5)
                .await,
            Ok(false)
        );
    }

    #[tokio::test]
    async fn every_jobs_page_must_agree_before_a_failure_is_called_infrastructure() {
        let server = MockServer::start().await;
        let jobs = "/repos/fredsystems/x/actions/runs/5/jobs";
        Mock::given(method("GET"))
            .and(path(jobs))
            .and(query_param("page", "1"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(jobs_page(2, &[("failure", "cancelled")])),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(jobs))
            .and(query_param("page", "2"))
            .respond_with(ResponseTemplate::new(410))
            .mount(&server)
            .await;
        assert!(
            api_for(&server)
                .failure_is_infrastructure("fredsystems/x", 5)
                .await
                .is_err(),
            "an unreadable page must not be read as agreement"
        );
    }

    #[tokio::test]
    async fn open_pulls_asks_for_newest_first_and_flags_a_full_page() {
        let server = MockServer::start().await;
        let page: Vec<serde_json::Value> = (0..100)
            .map(|n| {
                json!({
                    "number": n, "head": {"ref": "renovate/x"},
                    "updated_at": "2026-12-06T05:03:00Z"
                })
            })
            .collect();
        Mock::given(method("GET"))
            .and(path("/repos/fredsystems/x/pulls"))
            .and(query_param("sort", "updated"))
            .and(query_param("direction", "desc"))
            .respond_with(ResponseTemplate::new(200).set_body_json(page))
            .mount(&server)
            .await;
        let pulls = api_for(&server)
            .open_pulls("fredsystems/x")
            .await
            .expect("ok");
        assert!(pulls.truncated);
    }

    #[tokio::test]
    async fn a_throttled_403_is_recognised_by_its_headers_not_its_wording() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(
                "/repos/fredsystems/x/actions/workflows/w.yaml/dispatches",
            ))
            .respond_with(
                ResponseTemplate::new(403)
                    .insert_header("retry-after", "60")
                    .set_body_string("Please slow down"),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(
                "/repos/fredsystems/y/actions/workflows/w.yaml/dispatches",
            ))
            .respond_with(
                ResponseTemplate::new(403)
                    .set_body_string("Resource not accessible by personal access token"),
            )
            .mount(&server)
            .await;
        let api = api_for(&server);
        assert!(matches!(
            api.dispatch("fredsystems/x", "w.yaml", "main", &BTreeMap::new())
                .await,
            DispatchOutcome::Ambiguous(_)
        ));
        assert!(
            matches!(
                api.dispatch("fredsystems/y", "w.yaml", "main", &BTreeMap::new())
                    .await,
                DispatchOutcome::Rejected(_)
            ),
            "a permissions 403 is still a refusal"
        );
    }

    #[tokio::test]
    async fn a_dispatch_refused_by_the_local_budget_is_not_sent_and_says_so() {
        let server = MockServer::start().await;
        let future_reset = (Timestamp::now().as_second() + 3600).to_string();
        Mock::given(method("GET"))
            .and(path("/repos/fredsystems/x"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("x-ratelimit-limit", "5000")
                    .insert_header("x-ratelimit-remaining", "10")
                    .insert_header("x-ratelimit-reset", future_reset.as_str())
                    .set_body_json(json!({"default_branch": "main", "archived": false})),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;

        let api = api_for(&server);
        api.repo_info("fredsystems/x")
            .await
            .expect("drains the budget");
        let outcome = api
            .dispatch("fredsystems/x", "w.yaml", "main", &BTreeMap::new())
            .await;
        assert!(
            matches!(outcome, DispatchOutcome::NotSent(_)),
            "{outcome:?}"
        );
    }

    fn base64(input: &str) -> String {
        const TABLE: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let bytes = input.as_bytes();
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let b = [
                chunk[0],
                chunk.get(1).copied().unwrap_or(0),
                chunk.get(2).copied().unwrap_or(0),
            ];
            let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
            for i in 0..4 {
                if i <= chunk.len() {
                    out.push(TABLE[((n >> (18 - 6 * i)) & 63) as usize] as char);
                } else {
                    out.push('=');
                }
            }
        }
        out
    }
}
