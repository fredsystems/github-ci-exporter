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
    ApiError, DispatchOutcome, PullInfo, RepoInfo, RunInfo, RunStatus, SchedulerApi, WorkflowInfo,
};
use crate::{
    github::{Client, ClientError, rest},
    model::Repo,
};

/// Runs fetched when looking for an existing or just-dispatched run. A
/// workflow's own listing is not diluted by its siblings, so this reaches
/// back well past anything still in flight.
const RECENT_RUNS: usize = 20;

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

fn classify(error: &ClientError) -> ApiError {
    match error {
        ClientError::Status { status, .. }
            if status.is_client_error() && *status != StatusCode::TOO_MANY_REQUESTS =>
        {
            ApiError::Rejected(error.to_string())
        }
        ClientError::Unauthorized { .. } => ApiError::Rejected(error.to_string()),
        _ => ApiError::Transient(error.to_string()),
    }
}

const fn is_not_found(error: &ClientError) -> bool {
    matches!(error, ClientError::Status { status, .. } if status.as_u16() == 404)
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
            created_at: entry.created_at,
            run_attempt: entry.run_attempt,
        }
    }
}

#[derive(Debug, Deserialize)]
struct JobsResponse {
    jobs: Vec<JobEntry>,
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
            Err(error) if is_not_found(&error) => return Ok(None),
            Err(error) => return Err(classify(&error)),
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
            Err(error) if is_not_found(&error) => return Ok(None),
            Err(error) => return Err(classify(&error)),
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

    async fn failure_is_infrastructure(&self, repo: &str, run_id: u64) -> Result<bool, ApiError> {
        let client = self.client(repo)?;
        let (infrastructure, _) = client
            .get_cached(
                &format!("/repos/{repo}/actions/runs/{run_id}/jobs?filter=latest&per_page=100"),
                |r: JobsResponse| jobs_failed_on_infrastructure(&r.jobs),
            )
            .await
            .map_err(|e| classify(&e))?;
        Ok(infrastructure)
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
            StatusCode::TOO_MANY_REQUESTS | StatusCode::FORBIDDEN
                if response.body.contains("rate limit") =>
            {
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

    async fn open_pulls(&self, repo: &str) -> Result<Vec<PullInfo>, ApiError> {
        let client = self.client(repo)?;
        let (pulls, _) = client
            .get_cached(
                &format!("/repos/{repo}/pulls?state=open&per_page=100"),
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
        Ok(pulls)
    }
}

async fn post_expecting_success(client: &Client, path: &str) -> Result<(), ApiError> {
    let response = client
        .post_json(path, &serde_json::json!({}))
        .await
        .map_err(|e| classify(&e))?;
    if response.status.is_success() {
        Ok(())
    } else if response.status.is_server_error() || response.status == StatusCode::TOO_MANY_REQUESTS
    {
        Err(ApiError::Transient(response.status.to_string()))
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
        assert_eq!(pulls[0].head_ref, "update-nixpkgs");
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
