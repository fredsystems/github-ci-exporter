//! The engine's decisions, against a scripted fake GitHub.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    path::PathBuf,
    sync::{Arc, Mutex},
};

use jiff::Timestamp;

use super::*;
use crate::scheduler::{
    api::{PullInfo, RepoInfo, WorkflowInfo},
    config::JobConfig,
};

// ---------------------------------------------------------------------------
// A scripted GitHub.
// ---------------------------------------------------------------------------

/// Which of the fake's endpoints are failing.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Outage {
    #[default]
    None,
    /// Every run listing fails.
    Listings,
    /// Every poll of a single run fails.
    Polls,
}

/// How the fake answers a cancel request.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum CancelBehaviour {
    /// Accepted, and the run stops.
    #[default]
    Takes,
    /// Accepted, but the run keeps waiting in the queue.
    Ignored,
    /// Definitively refused.
    Refused,
    /// Held back by the local rate-limit reserve.
    NotSent,
}

#[derive(Debug, Default)]
struct FakeState {
    now: Option<Timestamp>,
    archived: Vec<String>,
    default_branch: HashMap<String, String>,
    /// `repo` -> workflow info; absent means the default (active, dispatchable).
    workflows: HashMap<String, Option<WorkflowInfo>>,
    runs: HashMap<u64, (String, RunInfo)>,
    dispatch_script: VecDeque<DispatchOutcome>,
    dispatches: Vec<(String, String, String, BTreeMap<String, String>)>,
    reruns: Vec<u64>,
    cancels: Vec<u64>,
    infrastructure: HashMap<u64, bool>,
    pulls: HashMap<String, Vec<PullInfo>>,
    pulls_truncated: bool,
    next_id: u64,
    /// Which GitHub endpoints are failing.
    outage: Outage,
    /// Runs that 404 when polled.
    deleted: Vec<u64>,
    /// Scripted answers to re-run requests; `None` means accept.
    rerun_script: VecDeque<Option<ApiError>>,
    /// What a cancel request does.
    cancel: CancelBehaviour,
    /// When set, each dispatch records what the state file on disk said at
    /// the moment the request went out.
    state_file: Option<PathBuf>,
    state_at_dispatch: Vec<String>,
    /// The state file's contents each time a cancel went out.
    state_at_cancel: Vec<String>,
    /// While set, runs created are left out of listings until it clears --
    /// GitHub's listing lagging a dispatch that already returned an id.
    hide_new_runs_from_listing: bool,
    hidden: Vec<u64>,
}

#[derive(Debug, Default)]
struct Fake(Mutex<FakeState>);

impl Fake {
    fn with<R>(&self, f: impl FnOnce(&mut FakeState) -> R) -> R {
        f(&mut self.0.lock().expect("fake lock"))
    }

    fn set_now(&self, now: Timestamp) {
        self.with(|s| s.now = Some(now));
    }

    fn dispatch_count(&self) -> usize {
        self.with(|s| s.dispatches.len())
    }

    fn dispatched_repos(&self) -> Vec<String> {
        self.with(|s| s.dispatches.iter().map(|d| d.0.clone()).collect())
    }

    fn add_run(&self, repo: &str, event: &str, status: RunStatus, created_at: Timestamp) -> u64 {
        self.with(|s| {
            s.next_id += 1;
            let id = 1000 + s.next_id;
            s.runs.insert(
                id,
                (
                    repo.to_ascii_lowercase(),
                    RunInfo {
                        id,
                        status,
                        conclusion: None,
                        event: event.to_owned(),
                        head_branch: Some("main".to_owned()),
                        created_at,
                        run_attempt: 1,
                    },
                ),
            );
            id
        })
    }

    fn complete(&self, id: u64, conclusion: &str) {
        self.with(|s| {
            if let Some((_, run)) = s.runs.get_mut(&id) {
                run.status = RunStatus::Completed;
                run.conclusion = Some(conclusion.to_owned());
            }
        });
    }

    fn set_status(&self, id: u64, status: RunStatus) {
        self.with(|s| {
            if let Some((_, run)) = s.runs.get_mut(&id) {
                run.status = status;
            }
        });
    }

    fn last_run_id(&self) -> u64 {
        self.with(|s| 1000 + s.next_id)
    }
}

#[allow(
    clippy::unused_async_trait_impl,
    reason = "the fake answers synchronously; the trait is async for the real client"
)]
impl SchedulerApi for Arc<Fake> {
    async fn repo_info(&self, repo: &str) -> Result<RepoInfo, ApiError> {
        Ok(self.with(|s| RepoInfo {
            default_branch: s
                .default_branch
                .get(repo)
                .cloned()
                .unwrap_or_else(|| "main".to_owned()),
            archived: s.archived.iter().any(|a| a == repo),
        }))
    }

    async fn workflow_info(
        &self,
        repo: &str,
        _default_branch: &str,
        _workflow: &str,
    ) -> Result<Option<WorkflowInfo>, ApiError> {
        Ok(self.with(|s| {
            s.workflows.get(repo).cloned().unwrap_or_else(|| {
                Some(WorkflowInfo {
                    state: "active".to_owned(),
                    triggers: vec!["workflow_dispatch".to_owned(), "schedule".to_owned()],
                    github_crons: vec!["0 5 * * 0".to_owned()],
                })
            })
        }))
    }

    async fn recent_runs(&self, repo: &str, _workflow: &str) -> Result<Vec<RunInfo>, ApiError> {
        if self.with(|s| s.outage) == Outage::Listings {
            return Err(ApiError::Transient("listing down".to_owned()));
        }
        Ok(self.with(|s| {
            let mut runs: Vec<RunInfo> = s
                .runs
                .values()
                .filter(|(r, run)| {
                    r.eq_ignore_ascii_case(repo)
                        && !(s.hide_new_runs_from_listing && s.hidden.contains(&run.id))
                })
                .map(|(_, run)| run.clone())
                .collect();
            runs.sort_by_key(|run| std::cmp::Reverse(run.created_at));
            runs
        }))
    }

    async fn run(&self, _repo: &str, run_id: u64) -> Result<RunInfo, ApiError> {
        if self.with(|s| s.outage) == Outage::Polls {
            return Err(ApiError::Transient("polls down".to_owned()));
        }
        if self.with(|s| s.deleted.contains(&run_id)) {
            return Err(ApiError::NotFound("gone".to_owned()));
        }
        self.with(|s| s.runs.get(&run_id).map(|(_, run)| run.clone()))
            .ok_or_else(|| ApiError::Rejected("no such run".to_owned()))
    }

    async fn failure_is_infrastructure(&self, _repo: &str, run_id: u64) -> Result<bool, ApiError> {
        Ok(self.with(|s| s.infrastructure.get(&run_id).copied().unwrap_or(false)))
    }

    async fn dispatch(
        &self,
        repo: &str,
        workflow: &str,
        git_ref: &str,
        inputs: &BTreeMap<String, String>,
    ) -> DispatchOutcome {
        let scripted = self.with(|s| {
            if let Some(path) = &s.state_file {
                let on_disk = std::fs::read_to_string(path).unwrap_or_default();
                s.state_at_dispatch.push(on_disk);
            }
            s.dispatches.push((
                repo.to_ascii_lowercase(),
                workflow.to_owned(),
                git_ref.to_owned(),
                inputs.clone(),
            ));
            s.dispatch_script.pop_front()
        });
        let now = self.with(|s| s.now).expect("fake clock set");
        match scripted {
            // Ambiguous-but-created: the run exists even though the response
            // said nothing useful.
            Some(DispatchOutcome::AcceptedWithoutId) => {
                self.add_run(repo, "workflow_dispatch", RunStatus::Queued, now);
                DispatchOutcome::AcceptedWithoutId
            }
            Some(DispatchOutcome::Created(_)) | None => {
                let id = self.add_run(repo, "workflow_dispatch", RunStatus::Queued, now);
                self.with(|s| {
                    if s.hide_new_runs_from_listing {
                        s.hidden.push(id);
                    }
                });
                DispatchOutcome::Created(id)
            }
            Some(other) => other,
        }
    }

    async fn rerun_failed_jobs(&self, _repo: &str, run_id: u64) -> Result<(), ApiError> {
        let scripted = self.with(|s| s.rerun_script.pop_front().flatten());
        if let Some(ApiError::Rejected(reason)) = scripted {
            return Err(ApiError::Rejected(reason));
        }
        self.with(|s| {
            s.reruns.push(run_id);
            if let Some((_, run)) = s.runs.get_mut(&run_id) {
                run.run_attempt += 1;
                run.status = RunStatus::Queued;
                run.conclusion = None;
            }
        });
        // A transient answer still lets the re-run happen: the response was
        // lost, not the request.
        scripted.map_or(Ok(()), Err)
    }

    async fn cancel(&self, _repo: &str, run_id: u64) -> Result<(), ApiError> {
        self.with(|s| {
            if let Some(path) = &s.state_file {
                let on_disk = std::fs::read_to_string(path).unwrap_or_default();
                s.state_at_cancel.push(on_disk);
            }
        });
        if self.with(|s| s.cancel) == CancelBehaviour::NotSent {
            return Err(ApiError::NotSent("reserve".to_owned()));
        }
        self.with(|s| s.cancels.push(run_id));
        if self.with(|s| s.cancel) == CancelBehaviour::Refused {
            return Err(ApiError::Rejected("cannot cancel".to_owned()));
        }
        if self.with(|s| s.cancel) == CancelBehaviour::Takes {
            self.complete(run_id, "cancelled");
        }
        Ok(())
    }

    async fn open_pulls(&self, repo: &str) -> Result<OpenPulls, ApiError> {
        Ok(self.with(|s| OpenPulls {
            pulls: s.pulls.get(repo).cloned().unwrap_or_default(),
            truncated: s.pulls_truncated,
        }))
    }
}

// ---------------------------------------------------------------------------
// Helpers.
// ---------------------------------------------------------------------------

fn at(raw: &str) -> Timestamp {
    raw.parse().expect("valid timestamp")
}

fn job(name: &str, repos: &[&str], cron: &str) -> JobConfig {
    JobConfig {
        name: name.to_owned(),
        repos: repos.iter().map(|r| (*r).to_owned()).collect(),
        exclude: Vec::new(),
        workflow: "update-flakes.yaml".to_owned(),
        cron: cron.to_owned(),
        inputs: BTreeMap::new(),
        git_ref: None,
        after: Vec::new(),
        max_wait: None,
        settle_pr_prefix: "update-".to_owned(),
        adopt_scheduled_runs: false,
    }
}

/// `job`, opted in to standing GitHub's scheduled run in for a dispatch.
fn adopting(mut job: JobConfig) -> JobConfig {
    job.adopt_scheduled_runs = true;
    job
}

fn config(mode: Mode, jobs: Vec<JobConfig>) -> SchedulerConfig {
    let config = SchedulerConfig {
        mode,
        token_files: BTreeMap::from([
            ("fredsystems".to_owned(), PathBuf::from("/t")),
            ("sdr-enthusiasts".to_owned(), PathBuf::from("/t")),
        ]),
        jobs,
        ..SchedulerConfig::default()
    };
    config.validate().expect("test config must be valid");
    config
}

/// An engine on the fake's clock, so every timestamp it reads is the
/// test's.
fn build(config: SchedulerConfig, fake: &Arc<Fake>, store: Store) -> Engine<Arc<Fake>> {
    let clock_source = Arc::clone(fake);
    Engine::new(config, Arc::clone(fake), store).with_clock(Clock::from_fn(move || {
        clock_source
            .with(|s| s.now)
            .unwrap_or(Timestamp::UNIX_EPOCH)
    }))
}

fn engine(mode: Mode, jobs: Vec<JobConfig>) -> (Engine<Arc<Fake>>, Arc<Fake>) {
    let fake = Arc::new(Fake::default());
    (build(config(mode, jobs), &fake, Store::in_memory()), fake)
}

/// One full pass: refresh against `index`, then tick, with the fake's clock
/// set to `now`.
async fn step(engine: &mut Engine<Arc<Fake>>, fake: &Fake, now: Timestamp) {
    fake.set_now(now);
    engine.refresh_tasks(now, Some(&[])).await;
    engine.tick(now).await;
}

async fn step_with_index(
    engine: &mut Engine<Arc<Fake>>,
    fake: &Fake,
    now: Timestamp,
    index: &[IndexedRepo],
) {
    fake.set_now(now);
    engine.refresh_tasks(now, Some(index)).await;
    engine.tick(now).await;
}

fn state<'a>(engine: &'a Engine<Arc<Fake>>, job: &str, repo: &str) -> &'a TaskState {
    engine
        .store
        .tasks
        .get(&TaskKey::new(job, repo))
        .expect("task has state")
}

fn indexed(owner: &str, name: &str) -> IndexedRepo {
    IndexedRepo {
        owner: owner.to_owned(),
        name: name.to_owned(),
        archived: false,
    }
}

// 2026-12-06 is a Sunday; "0 5 * * 0" is due at 05:00 that day.
const BEFORE: &str = "2026-12-06T04:59:00Z";
const DUE: &str = "2026-12-06T05:00:00Z";

// ---------------------------------------------------------------------------
// Due detection.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_new_task_is_baselined_and_fires_only_at_its_next_occurrence() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    // Deployed mid-week: the previous Sunday is in the past, and must not be
    // fired just because the scheduler has never seen this task before.
    step(&mut engine, &fake, at(BEFORE)).await;
    assert_eq!(fake.dispatch_count(), 0);

    step(&mut engine, &fake, at("2026-12-06T05:00:20Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    let current = state(&engine, "weekly", "fredsystems/nixos")
        .current
        .as_ref()
        .expect("in progress");
    assert_eq!(current.due, at(DUE));
    assert!(matches!(current.phase, Phase::Tracking { .. }));
    assert_eq!(
        state(&engine, "weekly", "fredsystems/nixos").last_lateness_seconds,
        Some(20)
    );
}

#[tokio::test]
async fn inputs_and_the_default_branch_are_sent_with_the_dispatch() {
    let mut nixos = job("weekly", &["fredsystems/fred-site"], "0 5 * * 0");
    nixos.inputs = BTreeMap::from([("target".to_owned(), "auto".to_owned())]);
    let (mut engine, fake) = engine(Mode::Live, vec![nixos]);
    fake.with(|s| {
        s.default_branch
            .insert("fredsystems/fred-site".to_owned(), "master".to_owned());
    });

    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    let (repo, workflow, git_ref, inputs) = fake.with(|s| s.dispatches[0].clone());
    assert_eq!(repo, "fredsystems/fred-site");
    assert_eq!(workflow, "update-flakes.yaml");
    assert_eq!(git_ref, "master");
    assert_eq!(inputs.get("target").map(String::as_str), Some("auto"));
}

#[tokio::test]
async fn a_missed_occurrence_inside_the_catch_up_window_still_fires() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    // Down from 04:59 until 09:00: four hours late, inside the 6h window.
    step(&mut engine, &fake, at("2026-12-06T09:00:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    assert_eq!(
        state(&engine, "weekly", "fredsystems/nixos").last_lateness_seconds,
        Some(4 * 3600)
    );
}

#[tokio::test]
async fn a_missed_occurrence_past_the_catch_up_window_is_recorded_not_fired() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at("2026-12-06T12:00:00Z")).await;
    assert_eq!(fake.dispatch_count(), 0);
    let state = state(&engine, "weekly", "fredsystems/nixos");
    assert_eq!(state.last_outcome, Some(Outcome::Missed));
    assert!(state.current.is_none());
}

#[tokio::test]
async fn an_hourly_job_catches_up_only_within_its_own_interval() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("hourly", &["fredsystems/nixos"], "17 * * * *")],
    );
    step(&mut engine, &fake, at("2026-12-06T04:00:00Z")).await;
    // 05:17 was due 70 minutes ago at 06:27 -- but 06:17 is the latest, and
    // only 10 minutes old, so that one fires and 05:17 is simply superseded.
    step(&mut engine, &fake, at("2026-12-06T06:27:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    let current = state(&engine, "hourly", "fredsystems/nixos")
        .current
        .as_ref()
        .expect("in progress");
    assert_eq!(current.due, at("2026-12-06T06:17:00Z"));
}

#[tokio::test]
async fn an_occurrence_is_never_started_twice() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    let id = fake.last_run_id();
    fake.complete(id, "success");
    step(&mut engine, &fake, at("2026-12-06T05:10:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:20:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    assert_eq!(
        state(&engine, "weekly", "fredsystems/nixos").last_outcome,
        Some(Outcome::Success)
    );
}

// ---------------------------------------------------------------------------
// Persistence across a restart.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_restart_resumes_tracking_instead_of_dispatching_again() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("scheduler.json");
    let jobs = vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")];
    let fake = Arc::new(Fake::default());

    let mut first = build(config(Mode::Live, jobs.clone()), &fake, Store::load(&path));
    step(&mut first, &fake, at(BEFORE)).await;
    step(&mut first, &fake, at(DUE)).await;
    assert_eq!(fake.dispatch_count(), 1);
    drop(first);

    let mut second = build(config(Mode::Live, jobs), &fake, Store::load(&path));
    fake.complete(fake.last_run_id(), "success");
    step(&mut second, &fake, at("2026-12-06T05:05:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1, "the restart must not redispatch");
    assert_eq!(
        state(&second, "weekly", "fredsystems/nixos").last_outcome,
        Some(Outcome::Success)
    );
}

#[tokio::test]
async fn before_discovery_completes_fleet_wide_tasks_and_their_state_are_kept() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["sdr-enthusiasts/*"], "0 5 * * 0")],
    );
    let index = [indexed("sdr-enthusiasts", "docker-tar1090")];
    step_with_index(&mut engine, &fake, at(BEFORE), &index).await;
    step_with_index(&mut engine, &fake, at(DUE), &index).await;
    assert_eq!(fake.dispatch_count(), 1);

    // An empty index must not read as "the fleet is gone".
    fake.set_now(at("2026-12-06T05:01:00Z"));
    engine.refresh_tasks(at("2026-12-06T05:01:00Z"), None).await;
    engine.tick(at("2026-12-06T05:01:00Z")).await;
    assert!(
        state(&engine, "weekly", "sdr-enthusiasts/docker-tar1090")
            .current
            .is_some()
    );
}

// ---------------------------------------------------------------------------
// Validation and fleet-wide expansion.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn owner_wildcards_expand_to_repositories_with_the_workflow_only() {
    let mut weekly = job("weekly", &["sdr-enthusiasts/*"], "0 5 * * 0");
    weekly.exclude = vec!["sdr-enthusiasts/excluded".to_owned()];
    let cgw = job(
        "cgw",
        &["sdr-enthusiasts/common-github-workflows"],
        "0 14 L * *",
    );
    let (mut engine, fake) = engine(Mode::Live, vec![weekly, cgw]);
    fake.with(|s| {
        s.workflows
            .insert("sdr-enthusiasts/no-flake".to_owned(), None);
        s.archived.push("sdr-enthusiasts/archived".to_owned());
    });
    let mut archived = indexed("sdr-enthusiasts", "archived");
    archived.archived = true;
    let index = [
        indexed("sdr-enthusiasts", "docker-tar1090"),
        indexed("sdr-enthusiasts", "no-flake"),
        indexed("sdr-enthusiasts", "excluded"),
        indexed("sdr-enthusiasts", "common-github-workflows"),
        archived,
        indexed("fredsystems", "nixos"),
    ];
    step_with_index(&mut engine, &fake, at(BEFORE), &index).await;

    let keys: Vec<String> = engine
        .snapshot(at(BEFORE))
        .tasks
        .iter()
        .map(|t| format!("{}:{}/{}", t.job, t.owner, t.repo))
        .collect();
    assert_eq!(
        keys,
        [
            "cgw:sdr-enthusiasts/common-github-workflows",
            "weekly:sdr-enthusiasts/docker-tar1090",
        ]
    );
}

#[tokio::test]
async fn an_explicit_task_with_a_broken_workflow_is_reported_and_not_run() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![
            job("missing", &["fredsystems/a"], "0 5 * * 0"),
            job("disabled", &["fredsystems/b"], "0 5 * * 0"),
            job("cron-only", &["fredsystems/c"], "0 5 * * 0"),
        ],
    );
    fake.with(|s| {
        s.workflows.insert("fredsystems/a".to_owned(), None);
        s.workflows.insert(
            "fredsystems/b".to_owned(),
            Some(WorkflowInfo {
                state: "disabled_manually".to_owned(),
                triggers: vec!["workflow_dispatch".to_owned()],
                github_crons: Vec::new(),
            }),
        );
        s.workflows.insert(
            "fredsystems/c".to_owned(),
            Some(WorkflowInfo {
                state: "active".to_owned(),
                triggers: vec!["schedule".to_owned()],
                github_crons: vec!["0 5 * * 0".to_owned()],
            }),
        );
    });
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    assert_eq!(fake.dispatch_count(), 0);

    let reasons: Vec<&str> = engine
        .snapshot(at(DUE))
        .tasks
        .iter()
        .map(|t| t.validation.as_str())
        .collect();
    assert_eq!(
        reasons,
        [
            "no_workflow_dispatch",
            "workflow_disabled",
            "workflow_missing"
        ]
    );
}

// ---------------------------------------------------------------------------
// Dry run.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_dry_run_dispatches_nothing_and_observes_githubs_own_run() {
    let (mut engine, fake) = engine(
        Mode::DryRun,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    assert_eq!(fake.dispatch_count(), 0);
    assert!(matches!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .as_ref()
            .expect("observing")
            .phase,
        Phase::Observing { .. }
    ));

    // GitHub fires its own run nine hours late.
    let id = fake.add_run(
        "fredsystems/nixos",
        "schedule",
        RunStatus::Queued,
        at("2026-12-06T14:00:00Z"),
    );
    step(&mut engine, &fake, at("2026-12-06T14:01:00Z")).await;
    assert_eq!(
        state(&engine, "weekly", "fredsystems/nixos").last_github_lag_seconds,
        Some(9 * 3600)
    );

    // Stuck in GitHub's queue: a dry run never cancels anything.
    step(&mut engine, &fake, at("2026-12-06T16:00:00Z")).await;
    assert!(fake.with(|s| s.cancels.is_empty()));

    fake.complete(id, "failure");
    step(&mut engine, &fake, at("2026-12-06T16:05:00Z")).await;
    let state = state(&engine, "weekly", "fredsystems/nixos");
    assert_eq!(state.last_outcome, Some(Outcome::ObservedGithubRun));
    assert!(fake.with(|s| s.reruns.is_empty()));
}

#[tokio::test]
async fn a_dry_run_records_when_github_never_runs_the_occurrence() {
    let (mut engine, fake) = engine(
        Mode::DryRun,
        vec![job("hourly", &["fredsystems/nixos"], "17 * * * *")],
    );
    step(&mut engine, &fake, at("2026-12-06T04:00:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T04:17:00Z")).await;
    // An hourly job is only observed for an hour.
    step(&mut engine, &fake, at("2026-12-06T05:17:30Z")).await;
    assert_eq!(
        state(&engine, "hourly", "fredsystems/nixos").last_outcome,
        Some(Outcome::ObservedNothing)
    );
}

#[tokio::test]
async fn a_manual_fire_in_dry_run_dispatches_for_real() {
    let (mut engine, fake) = engine(
        Mode::DryRun,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    step(&mut engine, &fake, at("2026-12-03T12:00:00Z")).await;
    let key = TaskKey::new("weekly", "fredsystems/nixos");
    engine.request_fire(&key).expect("fire accepted");
    step(&mut engine, &fake, at("2026-12-03T12:00:05Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    assert_eq!(engine.request_fire(&key), Err(FireError::Busy));

    fake.complete(fake.last_run_id(), "success");
    step(&mut engine, &fake, at("2026-12-03T12:05:00Z")).await;
    assert_eq!(
        state(&engine, "weekly", "fredsystems/nixos").last_outcome,
        Some(Outcome::Success)
    );
}

#[tokio::test]
async fn firing_an_unknown_or_invalid_task_is_refused() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    fake.with(|s| {
        s.workflows.insert("fredsystems/nixos".to_owned(), None);
    });
    step(&mut engine, &fake, at(BEFORE)).await;
    assert_eq!(
        engine.request_fire(&TaskKey::new("nope", "fredsystems/nixos")),
        Err(FireError::UnknownTask)
    );
    assert_eq!(
        engine.request_fire(&TaskKey::new("weekly", "fredsystems/nixos")),
        Err(FireError::NotValid("workflow_missing"))
    );
}

// ---------------------------------------------------------------------------
// Spreading.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_per_owner_cap_spreads_a_burst_across_ticks() {
    let repos: Vec<String> = (0..7).map(|i| format!("docker-{i}")).collect();
    let index: Vec<IndexedRepo> = repos
        .iter()
        .map(|name| indexed("sdr-enthusiasts", name))
        .collect();
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![
            job("weekly", &["sdr-enthusiasts/*"], "0 5 * * 0"),
            job("nixos", &["fredsystems/nixos"], "0 5 * * 0"),
        ],
    );
    step_with_index(&mut engine, &fake, at(BEFORE), &index).await;
    step_with_index(&mut engine, &fake, at(DUE), &index).await;

    // Five for sdr-enthusiasts, and fredsystems has its own allowance.
    let dispatched = fake.dispatched_repos();
    assert_eq!(dispatched.len(), 6, "{dispatched:?}");
    assert_eq!(
        dispatched
            .iter()
            .filter(|r| r.starts_with("sdr-enthusiasts/"))
            .count(),
        5
    );

    // Nothing more until something finishes.
    step_with_index(&mut engine, &fake, at("2026-12-06T05:01:00Z"), &index).await;
    assert_eq!(fake.dispatch_count(), 6);

    let first_two: Vec<u64> = fake.with(|s| {
        let mut ids: Vec<(u64, String)> = s
            .runs
            .iter()
            .filter(|(_, (repo, _))| repo.starts_with("sdr-enthusiasts/"))
            .map(|(id, (repo, _))| (*id, repo.clone()))
            .collect();
        ids.sort();
        ids.iter().take(2).map(|(id, _)| *id).collect()
    });
    for id in first_two {
        fake.complete(id, "success");
    }
    step_with_index(&mut engine, &fake, at("2026-12-06T05:02:00Z"), &index).await;
    assert_eq!(fake.dispatch_count(), 8);
}

#[tokio::test]
async fn a_dry_run_is_not_throttled_by_the_cap() {
    let index: Vec<IndexedRepo> = (0..7)
        .map(|i| indexed("sdr-enthusiasts", &format!("docker-{i}")))
        .collect();
    let (mut engine, fake) = engine(
        Mode::DryRun,
        vec![job("weekly", &["sdr-enthusiasts/*"], "0 5 * * 0")],
    );
    step_with_index(&mut engine, &fake, at(BEFORE), &index).await;
    step_with_index(&mut engine, &fake, at(DUE), &index).await;
    let observing = engine
        .snapshot(at(DUE))
        .tasks
        .iter()
        .filter(|t| {
            t.state
                .current
                .as_ref()
                .is_some_and(|c| matches!(c.phase, Phase::Observing { .. }))
        })
        .count();
    assert_eq!(observing, 7);
}

// ---------------------------------------------------------------------------
// Ordering.
// ---------------------------------------------------------------------------

fn ordered_jobs() -> Vec<JobConfig> {
    let upstream = job(
        "precommit",
        &["fredsystems/pre-commit-checks"],
        "0 12 L * *",
    );
    let mut downstream = job(
        "cgw",
        &["sdr-enthusiasts/common-github-workflows"],
        "0 12 L * *",
    );
    downstream.after = vec!["precommit".to_owned()];
    vec![upstream, downstream]
}

const MONTH_END: &str = "2026-12-31T12:00:00Z";

#[tokio::test]
async fn a_dependent_waits_for_its_upstream_run_and_merged_update_prs() {
    let (mut engine, fake) = engine(Mode::Live, ordered_jobs());
    step(&mut engine, &fake, at("2026-12-31T11:00:00Z")).await;
    step(&mut engine, &fake, at(MONTH_END)).await;
    assert_eq!(fake.dispatched_repos(), ["fredsystems/pre-commit-checks"]);
    assert!(
        engine
            .snapshot(at(MONTH_END))
            .tasks
            .iter()
            .any(|t| t.job == "cgw" && t.waiting_on_dependency)
    );

    // Upstream run finishes, but its update PR is still open.
    let upstream_run = fake.last_run_id();
    fake.complete(upstream_run, "success");
    fake.with(|s| {
        s.pulls.insert(
            "fredsystems/pre-commit-checks".to_owned(),
            vec![PullInfo {
                number: 1,
                head_ref: "update-nixpkgs".to_owned(),
                updated_at: at("2026-12-31T12:03:00Z"),
            }],
        );
    });
    step(&mut engine, &fake, at("2026-12-31T12:05:00Z")).await;
    assert_eq!(
        fake.dispatch_count(),
        1,
        "unmerged update PR holds cgw back"
    );

    // A PR on another prefix, or one older than the upstream start, does not.
    fake.with(|s| {
        s.pulls.insert(
            "fredsystems/pre-commit-checks".to_owned(),
            vec![
                PullInfo {
                    number: 2,
                    head_ref: "renovate/foo".to_owned(),
                    updated_at: at("2026-12-31T12:04:00Z"),
                },
                PullInfo {
                    number: 3,
                    head_ref: "update-stale".to_owned(),
                    updated_at: at("2026-11-01T00:00:00Z"),
                },
            ],
        );
    });
    step(&mut engine, &fake, at("2026-12-31T12:10:00Z")).await;
    assert_eq!(
        fake.dispatched_repos(),
        [
            "fredsystems/pre-commit-checks",
            "sdr-enthusiasts/common-github-workflows"
        ]
    );
    let cgw = state(&engine, "cgw", "sdr-enthusiasts/common-github-workflows");
    assert!(!cgw.current.as_ref().expect("running").dependency_timed_out);
}

#[tokio::test]
async fn a_dependent_gives_up_waiting_after_max_wait() {
    let mut jobs = ordered_jobs();
    jobs[1].max_wait = Some(std::time::Duration::from_secs(3600));
    let (mut engine, fake) = engine(Mode::Live, jobs);
    step(&mut engine, &fake, at("2026-12-31T11:00:00Z")).await;
    step(&mut engine, &fake, at(MONTH_END)).await;
    // The upstream run never finishes.
    step(&mut engine, &fake, at("2026-12-31T12:59:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    step(&mut engine, &fake, at("2026-12-31T13:00:30Z")).await;
    assert_eq!(fake.dispatch_count(), 2);
    let cgw = state(&engine, "cgw", "sdr-enthusiasts/common-github-workflows");
    assert!(cgw.current.as_ref().expect("running").dependency_timed_out);
}

#[tokio::test]
async fn an_upstream_pr_from_an_earlier_cycle_does_not_hold_back_a_later_one() {
    let mut upstream = job("precommit", &["fredsystems/pre-commit-checks"], "0 6 * * 5");
    upstream.settle_pr_prefix = "update-".to_owned();
    let mut weekly = job("weekly", &["fredsystems/nixos"], "0 5 * * 0");
    weekly.after = vec!["precommit".to_owned()];
    let (mut engine, fake) = engine(Mode::Live, vec![upstream, weekly]);

    // Friday 2026-12-04 06:00: the upstream runs, and its PR gets stuck.
    step(&mut engine, &fake, at("2026-12-04T05:00:00Z")).await;
    step(&mut engine, &fake, at("2026-12-04T06:00:00Z")).await;
    fake.complete(fake.last_run_id(), "success");
    fake.with(|s| {
        s.pulls.insert(
            "fredsystems/pre-commit-checks".to_owned(),
            vec![PullInfo {
                number: 9,
                head_ref: "update-nixpkgs".to_owned(),
                updated_at: at("2026-12-04T06:05:00Z"),
            }],
        );
    });
    step(&mut engine, &fake, at("2026-12-04T06:10:00Z")).await;

    // Sunday 05:00: that is two days and a full max_wait ago.
    step(&mut engine, &fake, at(DUE)).await;
    assert_eq!(fake.dispatch_count(), 2);
}

// ---------------------------------------------------------------------------
// Retries.
// ---------------------------------------------------------------------------

async fn dispatched_one(mode: Mode) -> (Engine<Arc<Fake>>, Arc<Fake>) {
    let (mut engine, fake) = engine(
        mode,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    assert_eq!(fake.dispatch_count(), 1);
    (engine, fake)
}

#[tokio::test]
async fn a_startup_failure_is_redispatched_after_backoff_and_then_given_up() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;

    fake.complete(fake.last_run_id(), "startup_failure");
    step(&mut engine, &fake, at("2026-12-06T05:01:00Z")).await;
    assert!(matches!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .as_ref()
            .expect("retrying")
            .phase,
        Phase::Backoff { .. }
    ));
    // Backoff is 5 minutes after the first attempt.
    step(&mut engine, &fake, at("2026-12-06T05:05:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    step(&mut engine, &fake, at("2026-12-06T05:06:30Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:06:40Z")).await;
    assert_eq!(fake.dispatch_count(), 2);

    // Second and third attempts fail the same way; three is the default cap.
    fake.complete(fake.last_run_id(), "startup_failure");
    step(&mut engine, &fake, at("2026-12-06T05:07:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:17:30Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:17:40Z")).await;
    assert_eq!(fake.dispatch_count(), 3);
    fake.complete(fake.last_run_id(), "startup_failure");
    step(&mut engine, &fake, at("2026-12-06T05:18:00Z")).await;

    let state = state(&engine, "weekly", "fredsystems/nixos");
    assert_eq!(state.last_outcome, Some(Outcome::GaveUp));
    assert_eq!(state.last_attempts, Some(3));
    assert!(state.current.is_none());
}

#[tokio::test]
async fn an_infrastructure_failure_reruns_the_failed_jobs_of_the_same_run() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    let run = fake.last_run_id();
    fake.with(|s| {
        s.infrastructure.insert(run, true);
    });
    fake.complete(run, "failure");
    step(&mut engine, &fake, at("2026-12-06T05:01:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:06:30Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:06:40Z")).await;
    assert_eq!(fake.with(|s| s.reruns.clone()), [run]);
    assert_eq!(fake.dispatch_count(), 1, "a re-run is not a new dispatch");

    fake.complete(run, "success");
    step(&mut engine, &fake, at("2026-12-06T05:10:00Z")).await;
    let state = state(&engine, "weekly", "fredsystems/nixos");
    assert_eq!(state.last_outcome, Some(Outcome::Success));
    assert_eq!(state.last_attempts, Some(2));
}

#[tokio::test]
async fn a_rerun_is_not_judged_by_the_attempt_it_replaced() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    let run = fake.last_run_id();
    fake.with(|s| {
        s.infrastructure.insert(run, true);
    });
    fake.complete(run, "failure");
    step(&mut engine, &fake, at("2026-12-06T05:01:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:06:30Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:06:40Z")).await;

    // GitHub has not caught up: attempt 1 is still what it reports. Were the
    // engine to judge it, it would classify it afresh -- and this time as a
    // real failure, ending the occurrence.
    fake.with(|s| {
        s.infrastructure.insert(run, false);
        if let Some((_, r)) = s.runs.get_mut(&run) {
            r.run_attempt = 1;
            r.status = RunStatus::Completed;
            r.conclusion = Some("failure".to_owned());
        }
    });
    step(&mut engine, &fake, at("2026-12-06T05:07:00Z")).await;
    assert!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .is_some(),
        "the stale attempt-1 failure must not end the occurrence"
    );
}

#[tokio::test]
async fn a_real_failure_is_reported_and_not_retried() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    fake.complete(fake.last_run_id(), "failure");
    step(&mut engine, &fake, at("2026-12-06T05:01:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:20:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    assert!(fake.with(|s| s.reruns.is_empty()));
    assert_eq!(
        state(&engine, "weekly", "fredsystems/nixos").last_outcome,
        Some(Outcome::Failure)
    );
}

#[tokio::test]
async fn a_cancelled_run_is_reported_and_not_retried() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    fake.complete(fake.last_run_id(), "cancelled");
    step(&mut engine, &fake, at("2026-12-06T05:01:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:20:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    assert_eq!(
        state(&engine, "weekly", "fredsystems/nixos").last_outcome,
        Some(Outcome::Cancelled)
    );
}

#[tokio::test]
async fn a_run_stuck_in_the_queue_is_cancelled_and_redispatched() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    let stuck = fake.last_run_id();
    step(&mut engine, &fake, at("2026-12-06T05:44:00Z")).await;
    assert!(
        fake.with(|s| s.cancels.is_empty()),
        "45m is the default timeout"
    );
    step(&mut engine, &fake, at("2026-12-06T05:46:00Z")).await;
    assert_eq!(fake.with(|s| s.cancels.clone()), [stuck]);
    // The cancellation is confirmed on the next poll, then backoff, then a
    // fresh dispatch.
    step(&mut engine, &fake, at("2026-12-06T05:47:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:52:30Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:52:40Z")).await;
    assert_eq!(fake.dispatch_count(), 2);
}

#[tokio::test]
async fn a_cancelled_run_keeps_its_slot_until_github_confirms_it_stopped() {
    let mut cap_one = config(
        Mode::Live,
        vec![
            job("a", &["fredsystems/a"], "0 5 * * 0"),
            job("b", &["fredsystems/b"], "0 5 * * 0"),
        ],
    );
    cap_one.max_in_flight_per_owner = 1;
    let fake = Arc::new(Fake::default());
    let mut engine = build(cap_one, &fake, Store::in_memory());
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    assert_eq!(fake.dispatched_repos(), ["fredsystems/a"]);

    // a sits in the queue; the cancel is accepted but does not take.
    fake.with(|s| s.cancel = CancelBehaviour::Ignored);
    step(&mut engine, &fake, at("2026-12-06T05:46:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:47:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:55:00Z")).await;
    assert_eq!(
        fake.dispatched_repos(),
        ["fredsystems/a"],
        "b must not start while a may still be running"
    );

    // It started after all: a is followed, not replaced.
    let a_run = fake.with(|s| {
        s.runs
            .iter()
            .find(|(_, (repo, _))| repo == "fredsystems/a")
            .map(|(id, _)| *id)
            .expect("a's run")
    });
    fake.set_status(a_run, RunStatus::InProgress);
    step(&mut engine, &fake, at("2026-12-06T05:56:00Z")).await;
    assert!(matches!(
        state(&engine, "a", "fredsystems/a")
            .current
            .as_ref()
            .expect("running")
            .phase,
        Phase::Tracking { run_id, .. } if run_id == a_run
    ));
    assert_eq!(fake.dispatch_count(), 1);
}

#[tokio::test]
async fn a_run_that_started_is_not_subject_to_the_queue_timeout() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    fake.set_status(fake.last_run_id(), RunStatus::InProgress);
    step(&mut engine, &fake, at("2026-12-06T07:00:00Z")).await;
    assert!(fake.with(|s| s.cancels.is_empty()));
    assert_eq!(fake.dispatch_count(), 1);
}

#[tokio::test]
async fn an_ambiguous_dispatch_that_created_a_run_is_found_not_repeated() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    fake.with(|s| {
        s.dispatch_script
            .push_back(DispatchOutcome::AcceptedWithoutId);
    });
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    step(&mut engine, &fake, at("2026-12-06T05:00:30Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    let current = state(&engine, "weekly", "fredsystems/nixos")
        .current
        .clone()
        .expect("in progress");
    assert_eq!(
        current.run_id,
        Some(fake.last_run_id()),
        "the run created by the ambiguous dispatch is tracked"
    );
}

#[tokio::test]
async fn an_ambiguous_dispatch_that_created_nothing_is_retried() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    fake.with(|s| {
        s.dispatch_script
            .push_back(DispatchOutcome::Ambiguous("502".to_owned()));
    });
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    step(&mut engine, &fake, at("2026-12-06T05:02:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1, "still inside the locate window");
    step(&mut engine, &fake, at("2026-12-06T05:03:30Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:09:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:09:10Z")).await;
    assert_eq!(fake.dispatch_count(), 2);
}

#[tokio::test]
async fn a_rejected_dispatch_is_not_retried() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    fake.with(|s| {
        s.dispatch_script
            .push_back(DispatchOutcome::Rejected("422".to_owned()));
    });
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    step(&mut engine, &fake, at("2026-12-06T06:00:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    assert_eq!(
        state(&engine, "weekly", "fredsystems/nixos").last_outcome,
        Some(Outcome::Rejected)
    );
}

#[tokio::test]
async fn a_run_already_in_progress_is_adopted_instead_of_duplicated() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![adopting(job("weekly", &["fredsystems/nixos"], "0 5 * * 0"))],
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    // GitHub's own schedule beat us to it, for once -- exactly on time.
    let theirs = fake.add_run(
        "fredsystems/nixos",
        "schedule",
        RunStatus::InProgress,
        at(DUE),
    );
    step(&mut engine, &fake, at("2026-12-06T05:00:20Z")).await;
    assert_eq!(fake.dispatch_count(), 0);
    assert_eq!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .as_ref()
            .and_then(|c| c.run_id),
        Some(theirs)
    );
}

#[tokio::test]
async fn a_retry_does_not_wait_on_dependencies_again() {
    let (mut engine, fake) = engine(Mode::Live, ordered_jobs());
    step(&mut engine, &fake, at("2026-12-31T11:00:00Z")).await;
    step(&mut engine, &fake, at(MONTH_END)).await;
    let upstream = fake.last_run_id();
    fake.complete(upstream, "success");
    step(&mut engine, &fake, at("2026-12-31T12:01:00Z")).await;
    assert_eq!(fake.dispatch_count(), 2);

    // cgw fails to start; meanwhile the upstream comes due again by hand.
    fake.complete(fake.last_run_id(), "startup_failure");
    engine
        .request_fire(&TaskKey::new("precommit", "fredsystems/pre-commit-checks"))
        .expect("fire");
    step(&mut engine, &fake, at("2026-12-31T12:02:00Z")).await;
    step(&mut engine, &fake, at("2026-12-31T12:07:30Z")).await;
    step(&mut engine, &fake, at("2026-12-31T12:07:40Z")).await;
    let cgw_dispatches = fake
        .dispatched_repos()
        .iter()
        .filter(|r| r.ends_with("common-github-workflows"))
        .count();
    assert_eq!(
        cgw_dispatches, 2,
        "the retry went out despite the busy upstream"
    );
}

// ---------------------------------------------------------------------------
// Review hardening: no duplicate runs, no lost intent.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_dispatch_intent_is_on_disk_before_the_request_goes_out() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("scheduler.json");
    let fake = Arc::new(Fake::default());
    fake.with(|s| s.state_file = Some(path.clone()));
    let mut engine = build(
        config(
            Mode::Live,
            vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
        ),
        &fake,
        Store::load(&path),
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    let on_disk = fake.with(|s| s.state_at_dispatch.clone());
    assert_eq!(on_disk.len(), 1);
    assert!(
        on_disk[0].contains("\"locating\""),
        "a crash during the request must find a locating record, not an unhandled occurrence: {}",
        on_disk[0]
    );
}

#[tokio::test]
async fn a_lookup_that_keeps_failing_never_justifies_a_second_dispatch() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    fake.with(|s| {
        s.dispatch_script
            .push_back(DispatchOutcome::Ambiguous("502".to_owned()));
    });
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    fake.with(|s| s.outage = Outage::Listings);
    for minute in 1..30 {
        step(
            &mut engine,
            &fake,
            at(&format!("2026-12-06T05:{minute:02}:00Z")),
        )
        .await;
    }
    assert_eq!(fake.dispatch_count(), 1);
    assert!(matches!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .as_ref()
            .expect("still locating")
            .phase,
        Phase::Locating { .. }
    ));
}

#[tokio::test]
async fn a_run_that_existed_before_the_dispatch_is_never_mistaken_for_it() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    // A human's dispatch finished 20 seconds before ours went out.
    let theirs = fake.add_run(
        "fredsystems/nixos",
        "workflow_dispatch",
        RunStatus::Completed,
        at("2026-12-06T04:59:40Z"),
    );
    fake.complete(theirs, "success");
    fake.with(|s| {
        s.dispatch_script
            .push_back(DispatchOutcome::Ambiguous("timeout".to_owned()));
    });
    step(&mut engine, &fake, at(DUE)).await;
    step(&mut engine, &fake, at("2026-12-06T05:00:30Z")).await;
    let current = state(&engine, "weekly", "fredsystems/nixos")
        .current
        .as_ref()
        .expect("in progress");
    assert_ne!(current.run_id, Some(theirs));
}

#[tokio::test]
async fn adoption_requires_the_jobs_ref_and_a_scheduled_or_dispatched_run() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    let on_branch = fake.add_run(
        "fredsystems/nixos",
        "workflow_dispatch",
        RunStatus::InProgress,
        at("2026-12-06T04:59:00Z"),
    );
    fake.with(|s| {
        if let Some((_, run)) = s.runs.get_mut(&on_branch) {
            run.head_branch = Some("some-feature".to_owned());
        }
    });
    fake.add_run(
        "fredsystems/nixos",
        "pull_request",
        RunStatus::InProgress,
        at("2026-12-06T04:59:10Z"),
    );
    step(&mut engine, &fake, at(DUE)).await;
    assert_eq!(fake.dispatch_count(), 1, "neither run does this job's work");
}

#[tokio::test]
async fn jobs_sharing_a_workflow_never_adopt_each_others_runs() {
    let mut auto = job("auto", &["fredsystems/nixos"], "0 5 * * 0");
    auto.inputs = BTreeMap::from([("target".to_owned(), "auto".to_owned())]);
    let mut manual = job("manual", &["fredsystems/nixos"], "0 6 * * 0");
    manual.inputs = BTreeMap::from([("target".to_owned(), "manual".to_owned())]);
    let (mut engine, fake) = engine(Mode::Live, vec![auto, manual]);
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    // auto is still running when manual comes due.
    step(&mut engine, &fake, at("2026-12-06T06:00:00Z")).await;
    let inputs: Vec<String> = fake.with(|s| {
        s.dispatches
            .iter()
            .filter_map(|d| d.3.get("target").cloned())
            .collect()
    });
    assert_eq!(inputs, ["auto", "manual"]);
}

#[tokio::test]
async fn an_adopted_run_dates_the_dependency_watermark_from_its_own_start() {
    let mut jobs = ordered_jobs();
    jobs[0].adopt_scheduled_runs = true;
    let (mut engine, fake) = engine(Mode::Live, jobs);
    step(&mut engine, &fake, at("2026-12-31T11:00:00Z")).await;
    let started = at("2026-12-31T12:00:05Z");
    fake.add_run(
        "fredsystems/pre-commit-checks",
        "schedule",
        RunStatus::InProgress,
        started,
    );
    step(&mut engine, &fake, at("2026-12-31T12:00:40Z")).await;
    assert_eq!(fake.dispatch_count(), 0, "adopted");
    assert_eq!(
        state(&engine, "precommit", "fredsystems/pre-commit-checks").last_started_at,
        Some(started)
    );
}

#[tokio::test]
async fn a_full_page_of_newer_pull_requests_is_treated_as_unsettled() {
    let (mut engine, fake) = engine(Mode::Live, ordered_jobs());
    step(&mut engine, &fake, at("2026-12-31T11:00:00Z")).await;
    step(&mut engine, &fake, at(MONTH_END)).await;
    fake.complete(fake.last_run_id(), "success");
    // A full page, every entry newer than the upstream start, none update-*:
    // an update-* PR may be just past it.
    fake.with(|s| {
        s.pulls_truncated = true;
        s.pulls.insert(
            "fredsystems/pre-commit-checks".to_owned(),
            vec![PullInfo {
                number: 1,
                head_ref: "renovate/x".to_owned(),
                updated_at: at("2026-12-31T12:04:00Z"),
            }],
        );
    });
    step(&mut engine, &fake, at("2026-12-31T12:05:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
}

#[tokio::test]
async fn a_dry_run_observation_survives_a_restart_into_live_without_being_cancelled() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("scheduler.json");
    let jobs = vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")];
    let fake = Arc::new(Fake::default());

    let mut dry = build(
        config(Mode::DryRun, jobs.clone()),
        &fake,
        Store::load(&path),
    );
    step(&mut dry, &fake, at(BEFORE)).await;
    step(&mut dry, &fake, at(DUE)).await;
    fake.add_run(
        "fredsystems/nixos",
        "schedule",
        RunStatus::Queued,
        at("2026-12-06T05:30:00Z"),
    );
    step(&mut dry, &fake, at("2026-12-06T05:31:00Z")).await;
    drop(dry);

    let mut live = build(config(Mode::Live, jobs), &fake, Store::load(&path));
    // Long past the queue timeout: a run the scheduler started would be
    // cancelled here. This one is GitHub's, and only observed.
    step(&mut live, &fake, at("2026-12-06T07:00:00Z")).await;
    assert!(fake.with(|s| s.cancels.is_empty()));
    assert_eq!(fake.dispatch_count(), 0);
}

#[tokio::test]
async fn a_rerun_plan_survives_a_restart_during_backoff() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("scheduler.json");
    let jobs = vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")];
    let fake = Arc::new(Fake::default());

    let mut first = build(config(Mode::Live, jobs.clone()), &fake, Store::load(&path));
    step(&mut first, &fake, at(BEFORE)).await;
    step(&mut first, &fake, at(DUE)).await;
    let run = fake.last_run_id();
    fake.with(|s| {
        s.infrastructure.insert(run, true);
    });
    fake.complete(run, "failure");
    step(&mut first, &fake, at("2026-12-06T05:01:00Z")).await;
    drop(first);

    let mut second = build(config(Mode::Live, jobs), &fake, Store::load(&path));
    step(&mut second, &fake, at("2026-12-06T05:06:30Z")).await;
    step(&mut second, &fake, at("2026-12-06T05:06:40Z")).await;
    assert_eq!(fake.with(|s| s.reruns.clone()), [run]);
    assert_eq!(
        fake.dispatch_count(),
        1,
        "still a re-run, not a fresh dispatch"
    );
}

async fn failed_on_infrastructure() -> (Engine<Arc<Fake>>, Arc<Fake>, u64) {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    let run = fake.last_run_id();
    fake.with(|s| {
        s.infrastructure.insert(run, true);
    });
    fake.complete(run, "failure");
    step(&mut engine, &fake, at("2026-12-06T05:01:00Z")).await;
    (engine, fake, run)
}

#[tokio::test]
async fn an_ambiguous_rerun_is_confirmed_by_polling_not_duplicated() {
    let (mut engine, fake, run) = failed_on_infrastructure().await;
    fake.with(|s| {
        s.rerun_script
            .push_back(Some(ApiError::Transient("timeout".to_owned())));
    });
    step(&mut engine, &fake, at("2026-12-06T05:06:30Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:06:40Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:07:00Z")).await;
    assert_eq!(
        fake.dispatch_count(),
        1,
        "the accepted re-run is not duplicated"
    );
    assert!(matches!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .as_ref()
            .expect("in progress")
            .phase,
        Phase::Tracking { run_id, attempt: 2, .. } if run_id == run
    ));
}

#[tokio::test]
async fn a_refused_rerun_falls_back_to_a_fresh_dispatch() {
    let (mut engine, fake, _) = failed_on_infrastructure().await;
    fake.with(|s| {
        s.rerun_script
            .push_back(Some(ApiError::Rejected("too old".to_owned())));
    });
    step(&mut engine, &fake, at("2026-12-06T05:06:30Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:06:40Z")).await;
    assert_eq!(fake.dispatch_count(), 2);
}

#[tokio::test]
async fn a_deleted_run_ends_the_occurrence_and_frees_the_task() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    let run = fake.last_run_id();
    fake.with(|s| s.deleted.push(run));
    step(&mut engine, &fake, at("2026-12-06T05:01:00Z")).await;
    let state = state(&engine, "weekly", "fredsystems/nixos");
    assert_eq!(state.last_outcome, Some(Outcome::RunMissing));
    assert!(state.current.is_none());
    assert_eq!(fake.dispatch_count(), 1, "not redispatched");
}

#[tokio::test]
async fn a_run_waiting_for_deployment_approval_is_not_cancelled() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    fake.set_status(fake.last_run_id(), RunStatus::Waiting);
    step(&mut engine, &fake, at("2026-12-06T08:00:00Z")).await;
    assert!(fake.with(|s| s.cancels.is_empty()));
}

#[tokio::test]
async fn a_dry_run_does_not_attribute_the_next_occurrences_run_to_this_one() {
    let (mut engine, fake) = engine(
        Mode::DryRun,
        vec![job("hourly", &["fredsystems/nixos"], "17 * * * *")],
    );
    step(&mut engine, &fake, at("2026-12-06T04:00:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T04:17:00Z")).await;
    // GitHub skips 04:17 entirely and fires 05:17 on time.
    fake.add_run(
        "fredsystems/nixos",
        "schedule",
        RunStatus::Queued,
        at("2026-12-06T05:17:05Z"),
    );
    step(&mut engine, &fake, at("2026-12-06T05:17:30Z")).await;
    let state = state(&engine, "hourly", "fredsystems/nixos");
    assert_eq!(state.last_github_lag_seconds, None);
}

#[tokio::test]
async fn a_shared_workflow_does_not_adopt_an_untracked_run_it_cannot_identify() {
    let mut auto = job("auto", &["fredsystems/nixos"], "0 5 * * 0");
    auto.inputs = BTreeMap::from([("target".to_owned(), "auto".to_owned())]);
    let mut manual = job("manual", &["fredsystems/nixos"], "0 6 1 * *");
    manual.inputs = BTreeMap::from([("target".to_owned(), "manual".to_owned())]);
    let (mut engine, fake) = engine(Mode::Live, vec![auto, manual]);
    step(&mut engine, &fake, at("2026-12-06T04:00:00Z")).await;
    // Somebody dispatched update-flakes by hand, with unknown inputs.
    fake.add_run(
        "fredsystems/nixos",
        "workflow_dispatch",
        RunStatus::InProgress,
        at("2026-12-06T04:58:00Z"),
    );
    step(&mut engine, &fake, at(DUE)).await;
    assert_eq!(
        fake.dispatch_count(),
        1,
        "auto cannot tell whether that run had its inputs, so it dispatches its own"
    );
}

// ---------------------------------------------------------------------------
// Second review round.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_job_with_inputs_never_adopts_a_run_whose_inputs_are_unknown() {
    let mut nixos = job("auto", &["fredsystems/nixos"], "0 5 * * 0");
    nixos.inputs = BTreeMap::from([("target".to_owned(), "auto".to_owned())]);
    let (mut engine, fake) = engine(Mode::Live, vec![nixos]);
    step(&mut engine, &fake, at(BEFORE)).await;
    fake.add_run(
        "fredsystems/nixos",
        "schedule",
        RunStatus::InProgress,
        at("2026-12-06T04:59:50Z"),
    );
    step(&mut engine, &fake, at(DUE)).await;
    assert_eq!(fake.dispatch_count(), 1);
}

#[tokio::test]
async fn a_humans_dispatch_is_never_adopted() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    fake.add_run(
        "fredsystems/nixos",
        "workflow_dispatch",
        RunStatus::InProgress,
        at("2026-12-06T04:59:50Z"),
    );
    step(&mut engine, &fake, at(DUE)).await;
    assert_eq!(fake.dispatch_count(), 1, "its inputs cannot be checked");
}

#[tokio::test]
async fn a_restart_into_dry_run_never_cancels_a_run_started_while_live() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("scheduler.json");
    let jobs = vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")];
    let fake = Arc::new(Fake::default());
    let mut live = build(config(Mode::Live, jobs.clone()), &fake, Store::load(&path));
    step(&mut live, &fake, at(BEFORE)).await;
    step(&mut live, &fake, at(DUE)).await;
    drop(live);

    let mut dry = build(config(Mode::DryRun, jobs), &fake, Store::load(&path));
    step(&mut dry, &fake, at("2026-12-06T07:00:00Z")).await;
    step(&mut dry, &fake, at("2026-12-06T07:01:00Z")).await;
    assert!(fake.with(|s| s.cancels.is_empty()));
    assert_eq!(fake.dispatch_count(), 1);
}

#[tokio::test]
async fn a_refused_cancel_is_not_sent_again() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    fake.with(|s| s.cancel = CancelBehaviour::Refused);
    step(&mut engine, &fake, at("2026-12-06T05:46:00Z")).await;
    for minute in 47..59 {
        step(
            &mut engine,
            &fake,
            at(&format!("2026-12-06T05:{minute}:00Z")),
        )
        .await;
    }
    assert_eq!(fake.with(|s| s.cancels.len()), 1);
    assert!(matches!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .as_ref()
            .expect("held")
            .phase,
        Phase::Cancelling { refused: true, .. }
    ));
}

#[tokio::test]
async fn a_failed_lookup_at_the_deadline_is_not_reported_as_github_skipping_it() {
    let (mut engine, fake) = engine(
        Mode::DryRun,
        vec![job("hourly", &["fredsystems/nixos"], "17 * * * *")],
    );
    step(&mut engine, &fake, at("2026-12-06T04:00:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T04:17:00Z")).await;
    // GitHub did run it, but the listing is down when the window closes.
    fake.add_run(
        "fredsystems/nixos",
        "schedule",
        RunStatus::Completed,
        at("2026-12-06T04:40:00Z"),
    );
    fake.with(|s| s.outage = Outage::Listings);
    step(&mut engine, &fake, at("2026-12-06T05:17:30Z")).await;
    assert_ne!(
        state(&engine, "hourly", "fredsystems/nixos").last_outcome,
        Some(Outcome::ObservedNothing)
    );
    fake.with(|s| s.outage = Outage::None);
    step(&mut engine, &fake, at("2026-12-06T05:18:00Z")).await;
    assert_eq!(
        state(&engine, "hourly", "fredsystems/nixos").last_github_lag_seconds,
        Some(23 * 60)
    );
}

#[tokio::test]
async fn a_rerun_reserves_its_attempt_in_the_same_save_as_its_intent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("scheduler.json");
    let mut two = config(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    two.max_attempts = 2;
    let fake = Arc::new(Fake::default());
    let mut first = build(two.clone(), &fake, Store::load(&path));
    step(&mut first, &fake, at(BEFORE)).await;
    step(&mut first, &fake, at(DUE)).await;
    let run = fake.last_run_id();
    fake.with(|s| {
        s.infrastructure.insert(run, true);
        s.rerun_script
            .push_back(Some(ApiError::Transient("timeout".to_owned())));
    });
    fake.complete(run, "failure");
    step(&mut first, &fake, at("2026-12-06T05:01:00Z")).await;
    step(&mut first, &fake, at("2026-12-06T05:06:30Z")).await;
    step(&mut first, &fake, at("2026-12-06T05:06:40Z")).await;
    drop(first);

    // After the restart the re-run (attempt 2) fails on GitHub's side too.
    let mut second = build(two, &fake, Store::load(&path));
    step(&mut second, &fake, at("2026-12-06T05:07:00Z")).await;
    fake.complete(run, "failure");
    step(&mut second, &fake, at("2026-12-06T05:08:00Z")).await;
    let state = state(&second, "weekly", "fredsystems/nixos");
    assert_eq!(
        state.last_outcome,
        Some(Outcome::GaveUp),
        "no third attempt"
    );
    assert_eq!(state.last_attempts, Some(2));
}

#[tokio::test]
async fn a_refused_rerun_whose_fallback_cannot_list_resumes_the_fallback() {
    let (mut engine, fake, _) = failed_on_infrastructure().await;
    fake.with(|s| {
        s.rerun_script
            .push_back(Some(ApiError::Rejected("too old".to_owned())));
        s.outage = Outage::Listings;
    });
    step(&mut engine, &fake, at("2026-12-06T05:06:30Z")).await;
    let current = state(&engine, "weekly", "fredsystems/nixos")
        .current
        .clone()
        .expect("in progress");
    assert_eq!(current.phase, Phase::Waiting);
    assert_eq!(current.retry, Some(Retry::Redispatch));
    assert!(!current.in_flight(), "no slot held while nothing is out");

    fake.with(|s| s.outage = Outage::None);
    step(&mut engine, &fake, at("2026-12-06T05:07:00Z")).await;
    assert_eq!(fake.dispatch_count(), 2);
    assert_eq!(
        fake.with(|s| s.reruns.len()),
        0,
        "the refused re-run is not retried"
    );
}

#[tokio::test]
async fn a_failed_intent_save_spends_nothing() {
    // A state path under a file can never be written.
    let blocker = tempfile::NamedTempFile::new().expect("file");
    let path = blocker.path().join("scheduler.json");
    let mut one = config(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    one.max_attempts = 1;
    let fake = Arc::new(Fake::default());
    let mut engine = build(one, &fake, Store::load(&path));
    step(&mut engine, &fake, at(BEFORE)).await;
    for minute in 0..10 {
        step(
            &mut engine,
            &fake,
            at(&format!("2026-12-06T05:{minute:02}:00Z")),
        )
        .await;
    }
    assert_eq!(
        fake.dispatch_count(),
        0,
        "nothing is sent without its intent on disk"
    );
    let current = state(&engine, "weekly", "fredsystems/nixos")
        .current
        .clone()
        .expect("still due");
    assert_eq!(current.attempts, 0);
    assert_eq!(current.phase, Phase::Waiting);
}

#[tokio::test]
async fn the_locate_window_opens_when_the_request_goes_out_not_when_the_tick_began() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    fake.with(|s| {
        s.dispatch_script
            .push_back(DispatchOutcome::Ambiguous("502".to_owned()));
    });
    // A slow tick: it began at 05:00 but reached the dispatch at 05:05.
    fake.set_now(at("2026-12-06T05:05:00Z"));
    engine.refresh_tasks(at(DUE), Some(&[])).await;
    engine.tick(at(DUE)).await;
    // Two minutes after the request -- inside the window -- with no run yet.
    step(&mut engine, &fake, at("2026-12-06T05:07:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    assert!(
        matches!(
            state(&engine, "weekly", "fredsystems/nixos")
                .current
                .as_ref()
                .expect("in progress")
                .phase,
            Phase::Locating { .. }
        ),
        "still inside the window measured from the request, so not given up on"
    );
}

#[tokio::test]
async fn two_jobs_on_one_workflow_never_have_unattributed_dispatches_at_once() {
    let mut auto = job("auto", &["fredsystems/nixos"], "0 5 * * 0");
    auto.inputs = BTreeMap::from([("target".to_owned(), "auto".to_owned())]);
    let mut manual = job("manual", &["fredsystems/nixos"], "0 5 * * 0");
    manual.inputs = BTreeMap::from([("target".to_owned(), "manual".to_owned())]);
    let (mut engine, fake) = engine(Mode::Live, vec![auto, manual]);
    fake.with(|s| {
        s.dispatch_script
            .push_back(DispatchOutcome::Ambiguous("502".to_owned()));
    });
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    assert_eq!(
        fake.dispatch_count(),
        1,
        "the second waits for the first's run"
    );
    // The ambiguous dispatch did create a run; once located, the other goes.
    fake.add_run(
        "fredsystems/nixos",
        "workflow_dispatch",
        RunStatus::Queued,
        at("2026-12-06T05:00:01Z"),
    );
    step(&mut engine, &fake, at("2026-12-06T05:01:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:02:00Z")).await;
    assert_eq!(fake.dispatch_count(), 2);
}

#[tokio::test]
async fn last_tick_reports_when_the_tick_finished() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    fake.set_now(at("2026-12-06T05:04:00Z"));
    engine.refresh_tasks(at(DUE), Some(&[])).await;
    engine.tick(at(DUE)).await;
    assert_eq!(
        engine.snapshot(at(DUE)).last_tick,
        Some(at("2026-12-06T05:04:00Z"))
    );
}

// ---------------------------------------------------------------------------
// Adversarial review.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_belated_scheduled_run_from_an_earlier_tick_is_not_credited_to_this_one() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![adopting(job("hourly", &["fredsystems/nixos"], "0 * * * *"))],
    );
    step(&mut engine, &fake, at("2026-12-06T04:30:00Z")).await;
    // GitHub fires its 05:00 tick at 05:40; it is still running at 06:00.
    fake.add_run(
        "fredsystems/nixos",
        "schedule",
        RunStatus::InProgress,
        at("2026-12-06T05:40:00Z"),
    );
    step(&mut engine, &fake, at("2026-12-06T06:00:00Z")).await;
    assert_eq!(fake.dispatch_count(), 1, "06:00 gets its own run");
}

#[tokio::test]
async fn a_failed_save_while_adopting_spends_nothing_and_forgets_nothing() {
    let blocker = tempfile::NamedTempFile::new().expect("file");
    let path = blocker.path().join("scheduler.json");
    let fake = Arc::new(Fake::default());
    let mut engine = build(
        config(
            Mode::Live,
            vec![adopting(job("weekly", &["fredsystems/nixos"], "0 5 * * 0"))],
        ),
        &fake,
        Store::load(&path),
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    fake.add_run(
        "fredsystems/nixos",
        "schedule",
        RunStatus::InProgress,
        at("2026-12-06T05:00:05Z"),
    );
    step(&mut engine, &fake, at("2026-12-06T05:00:10Z")).await;
    let current = state(&engine, "weekly", "fredsystems/nixos")
        .current
        .clone()
        .expect("still due");
    assert_eq!(current.attempts, 0);
    assert_eq!(current.phase, Phase::Waiting);
    assert_eq!(fake.dispatch_count(), 0);
}

#[tokio::test]
async fn a_run_that_stays_queued_after_a_refused_cancel_releases_its_slot() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    fake.with(|s| s.cancel = CancelBehaviour::Refused);
    step(&mut engine, &fake, at("2026-12-06T05:46:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T06:30:00Z")).await;
    assert!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .is_some(),
        "within the queue timeout it is still waited on"
    );
    step(&mut engine, &fake, at("2026-12-06T06:32:00Z")).await;
    let state = state(&engine, "weekly", "fredsystems/nixos");
    assert_eq!(state.last_outcome, Some(Outcome::GaveUp));
    assert!(state.current.is_none());
    assert_eq!(
        fake.dispatch_count(),
        1,
        "not redispatched: the run may yet go"
    );
}

#[tokio::test]
async fn an_ignored_cancel_is_bounded_the_same_way() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    fake.with(|s| s.cancel = CancelBehaviour::Ignored);
    step(&mut engine, &fake, at("2026-12-06T05:46:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T06:32:00Z")).await;
    assert_eq!(
        state(&engine, "weekly", "fredsystems/nixos").last_outcome,
        Some(Outcome::GaveUp)
    );
}

#[tokio::test]
async fn a_listing_that_never_recovers_ends_locating_as_unresolved() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    fake.with(|s| {
        s.dispatch_script
            .push_back(DispatchOutcome::Ambiguous("502".to_owned()));
    });
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    fake.with(|s| s.outage = Outage::Listings);
    step(&mut engine, &fake, at("2026-12-06T06:59:00Z")).await;
    assert!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .is_some(),
        "inside the give-up window it keeps waiting"
    );
    step(&mut engine, &fake, at("2026-12-06T07:01:00Z")).await;
    let state = state(&engine, "weekly", "fredsystems/nixos");
    assert_eq!(state.last_outcome, Some(Outcome::Unresolved));
    assert_eq!(
        fake.dispatch_count(),
        1,
        "never redispatched without evidence"
    );
}

#[tokio::test]
async fn a_dry_run_observation_that_can_never_look_ends_as_unresolved() {
    let (mut engine, fake) = engine(
        Mode::DryRun,
        vec![job("hourly", &["fredsystems/nixos"], "17 * * * *")],
    );
    step(&mut engine, &fake, at("2026-12-06T04:00:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T04:17:00Z")).await;
    fake.with(|s| s.outage = Outage::Listings);
    // The window closes at 05:17; two hours past it, it is abandoned.
    step(&mut engine, &fake, at("2026-12-06T07:18:00Z")).await;
    assert_eq!(
        state(&engine, "hourly", "fredsystems/nixos").last_outcome,
        Some(Outcome::Unresolved)
    );
}

#[tokio::test]
async fn a_dispatch_held_back_by_the_local_rate_limit_spends_no_attempt() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    fake.with(|s| {
        s.dispatch_script
            .push_back(DispatchOutcome::NotSent("reserve".to_owned()));
    });
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    let current = state(&engine, "weekly", "fredsystems/nixos")
        .current
        .clone()
        .expect("still due");
    assert_eq!(current.attempts, 0);
    assert_eq!(current.phase, Phase::Waiting);
    step(&mut engine, &fake, at("2026-12-06T05:01:00Z")).await;
    assert!(matches!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .as_ref()
            .expect("running")
            .phase,
        Phase::Tracking { .. }
    ));
}

// ---------------------------------------------------------------------------
// Third review round.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn adoption_is_off_unless_the_job_opts_in() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    fake.add_run(
        "fredsystems/nixos",
        "schedule",
        RunStatus::InProgress,
        at(DUE),
    );
    step(&mut engine, &fake, at("2026-12-06T05:00:20Z")).await;
    assert_eq!(
        fake.dispatch_count(),
        1,
        "a scheduled run may take another path"
    );
}

#[tokio::test]
async fn adoption_starts_exactly_at_the_due_time() {
    for (created, adopted) in [("2026-12-06T04:59:59Z", false), (DUE, true)] {
        let (mut engine, fake) = engine(
            Mode::Live,
            vec![adopting(job("weekly", &["fredsystems/nixos"], "0 5 * * 0"))],
        );
        step(&mut engine, &fake, at(BEFORE)).await;
        fake.add_run(
            "fredsystems/nixos",
            "schedule",
            RunStatus::InProgress,
            at(created),
        );
        step(&mut engine, &fake, at("2026-12-06T05:00:20Z")).await;
        assert_eq!(fake.dispatch_count() == 0, adopted, "created {created}");
    }
}

#[tokio::test]
async fn a_manual_fire_is_never_satisfied_by_adoption() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![adopting(job("weekly", &["fredsystems/nixos"], "0 5 * * 0"))],
    );
    step(&mut engine, &fake, at("2026-12-03T12:00:00Z")).await;
    fake.add_run(
        "fredsystems/nixos",
        "schedule",
        RunStatus::InProgress,
        at("2026-12-03T12:00:05Z"),
    );
    engine
        .request_fire(&TaskKey::new("weekly", "fredsystems/nixos"))
        .expect("fire");
    step(&mut engine, &fake, at("2026-12-03T12:00:05Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
}

#[tokio::test]
async fn a_tracked_run_whose_polls_keep_failing_ends_as_unresolved() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    let run = fake.last_run_id();
    fake.set_status(run, RunStatus::InProgress);
    step(&mut engine, &fake, at("2026-12-06T05:01:00Z")).await;
    fake.with(|s| s.outage = Outage::Polls);
    step(&mut engine, &fake, at("2026-12-06T05:02:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T07:01:00Z")).await;
    assert!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .is_some(),
        "inside two hours of failing polls it is still followed"
    );
    step(&mut engine, &fake, at("2026-12-06T07:03:00Z")).await;
    assert_eq!(
        state(&engine, "weekly", "fredsystems/nixos").last_outcome,
        Some(Outcome::Unresolved)
    );
}

#[tokio::test]
async fn a_successful_poll_resets_the_failing_poll_clock() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    fake.set_status(fake.last_run_id(), RunStatus::InProgress);
    fake.with(|s| s.outage = Outage::Polls);
    step(&mut engine, &fake, at("2026-12-06T05:01:00Z")).await;
    fake.with(|s| s.outage = Outage::None);
    step(&mut engine, &fake, at("2026-12-06T06:30:00Z")).await;
    fake.with(|s| s.outage = Outage::Polls);
    step(&mut engine, &fake, at("2026-12-06T06:31:00Z")).await;
    // 2h after the first failure, but only 1h after the latest streak began.
    step(&mut engine, &fake, at("2026-12-06T07:30:00Z")).await;
    assert!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .is_some()
    );
}

#[tokio::test]
async fn a_cancel_held_back_by_the_rate_limit_starts_no_deadline() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    fake.with(|s| s.cancel = CancelBehaviour::NotSent);
    step(&mut engine, &fake, at("2026-12-06T05:46:00Z")).await;
    assert!(matches!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .as_ref()
            .expect("still tracked")
            .phase,
        Phase::Tracking { .. }
    ));
}

#[tokio::test]
async fn a_cancel_intent_is_on_disk_before_the_request_goes_out() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("scheduler.json");
    let fake = Arc::new(Fake::default());
    let mut engine = build(
        config(
            Mode::Live,
            vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
        ),
        &fake,
        Store::load(&path),
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    step(&mut engine, &fake, at(DUE)).await;
    fake.with(|s| s.state_file = Some(path.clone()));
    step(&mut engine, &fake, at("2026-12-06T05:46:00Z")).await;
    let on_disk = fake.with(|s| s.state_at_cancel.clone());
    assert_eq!(on_disk.len(), 1);
    assert!(on_disk[0].contains("\"cancelling\""), "{}", on_disk[0]);
}

#[tokio::test]
async fn the_queue_timeout_counts_from_when_the_dispatch_actually_went_out() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")],
    );
    step(&mut engine, &fake, at(BEFORE)).await;
    // A slow tick: due at 05:00, request sent at 05:05.
    fake.set_now(at("2026-12-06T05:05:00Z"));
    engine.refresh_tasks(at(DUE), Some(&[])).await;
    engine.tick(at(DUE)).await;
    // 46 minutes after the due time, 41 after the request.
    step(&mut engine, &fake, at("2026-12-06T05:46:00Z")).await;
    assert!(fake.with(|s| s.cancels.is_empty()));
}

#[tokio::test]
async fn a_lowered_attempt_limit_applies_to_a_retry_saved_before_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("scheduler.json");
    let jobs = vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")];
    let fake = Arc::new(Fake::default());
    let mut first = build(config(Mode::Live, jobs.clone()), &fake, Store::load(&path));
    step(&mut first, &fake, at(BEFORE)).await;
    step(&mut first, &fake, at(DUE)).await;
    fake.complete(fake.last_run_id(), "startup_failure");
    step(&mut first, &fake, at("2026-12-06T05:01:00Z")).await;
    drop(first);

    let mut lowered = config(Mode::Live, jobs);
    lowered.max_attempts = 1;
    let mut second = build(lowered, &fake, Store::load(&path));
    step(&mut second, &fake, at("2026-12-06T05:07:00Z")).await;
    step(&mut second, &fake, at("2026-12-06T05:07:10Z")).await;
    assert_eq!(fake.dispatch_count(), 1);
    assert_eq!(
        state(&second, "weekly", "fredsystems/nixos").last_outcome,
        Some(Outcome::GaveUp)
    );
}

#[tokio::test]
async fn a_finished_siblings_run_is_never_claimed_by_another_dispatch() {
    let mut auto = job("auto", &["fredsystems/nixos"], "0 5 * * 0");
    auto.inputs = BTreeMap::from([("target".to_owned(), "auto".to_owned())]);
    let mut manual = job("manual", &["fredsystems/nixos"], "0 5 * * 0");
    manual.inputs = BTreeMap::from([("target".to_owned(), "manual".to_owned())]);
    let (mut engine, fake) = engine(Mode::Live, vec![auto, manual]);
    step(&mut engine, &fake, at(BEFORE)).await;
    // auto's dispatch returns its id at once; manual's is ambiguous and
    // creates nothing. The listing does not show auto's run yet when
    // manual lists before dispatching.
    fake.with(|s| {
        s.hide_new_runs_from_listing = true;
        s.dispatch_script.push_back(DispatchOutcome::Created(0));
        s.dispatch_script
            .push_back(DispatchOutcome::Ambiguous("502".to_owned()));
    });
    step(&mut engine, &fake, at(DUE)).await;
    let autos_run = fake.with(|s| s.runs.keys().copied().max().expect("auto's run"));
    fake.complete(autos_run, "success");
    fake.with(|s| s.hide_new_runs_from_listing = false);
    step(&mut engine, &fake, at("2026-12-06T05:01:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:02:00Z")).await;
    let manual = state(&engine, "manual", "fredsystems/nixos");
    assert_ne!(
        manual.current.as_ref().and_then(|c| c.run_id),
        Some(autos_run),
        "auto's finished run is still auto's"
    );
    assert_ne!(manual.last_run_id, Some(autos_run));
}

// ---------------------------------------------------------------------------
// Fourth review round.
// ---------------------------------------------------------------------------

/// Two jobs for one owner with a cap of one: `blocker` holds the slot.
fn capped(mut waiting: JobConfig) -> SchedulerConfig {
    let mut config = config(
        Mode::Live,
        vec![job("blocker", &["fredsystems/a"], "0 4 * * *"), {
            waiting.repos = vec!["fredsystems/b".to_owned()];
            waiting
        }],
    );
    config.max_in_flight_per_owner = 1;
    config
}

#[tokio::test]
async fn an_occurrence_still_waiting_when_a_newer_one_comes_due_is_superseded() {
    let fake = Arc::new(Fake::default());
    let mut engine = build(
        capped(job("hourly", &[], "0 * * * *")),
        &fake,
        Store::in_memory(),
    );
    step(&mut engine, &fake, at("2026-12-06T03:59:00Z")).await;
    // blocker takes the only slot at 04:00 and keeps it.
    step(&mut engine, &fake, at("2026-12-06T04:00:00Z")).await;
    fake.set_status(fake.last_run_id(), RunStatus::InProgress);
    step(&mut engine, &fake, at("2026-12-06T05:00:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T06:00:00Z")).await;
    let hourly = state(&engine, "hourly", "fredsystems/b");
    assert_eq!(
        hourly.last_outcome,
        Some(Outcome::Missed),
        "05:00 is superseded"
    );
    assert_eq!(
        hourly.current.as_ref().map(|c| c.due),
        Some(at("2026-12-06T06:00:00Z")),
        "06:00 is the one that runs"
    );
    assert_eq!(fake.dispatched_repos(), ["fredsystems/a"]);
}

#[tokio::test]
async fn a_dispatched_occurrence_is_not_superseded() {
    let (mut engine, fake) = engine(
        Mode::Live,
        vec![job("hourly", &["fredsystems/nixos"], "0 * * * *")],
    );
    step(&mut engine, &fake, at("2026-12-06T04:59:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T05:00:00Z")).await;
    fake.set_status(fake.last_run_id(), RunStatus::InProgress);
    step(&mut engine, &fake, at("2026-12-06T06:00:00Z")).await;
    let current = state(&engine, "hourly", "fredsystems/nixos")
        .current
        .clone()
        .expect("still running");
    assert_eq!(current.due, at("2026-12-06T05:00:00Z"));
    assert_eq!(fake.dispatch_count(), 1);
}

#[tokio::test]
async fn a_cancel_deadline_runs_from_the_cancel_not_the_ticks_start() {
    let (mut engine, fake) = dispatched_one(Mode::Live).await;
    fake.with(|s| s.cancel = CancelBehaviour::Ignored);
    // The pass began at 05:46 but reached the cancel at 06:32.
    fake.set_now(at("2026-12-06T06:32:00Z"));
    engine
        .refresh_tasks(at("2026-12-06T05:46:00Z"), Some(&[]))
        .await;
    engine.tick(at("2026-12-06T05:46:00Z")).await;
    step(&mut engine, &fake, at("2026-12-06T06:33:00Z")).await;
    assert!(
        state(&engine, "weekly", "fredsystems/nixos")
            .current
            .is_some(),
        "the cancel has had a minute, not 47"
    );
}

#[tokio::test]
async fn a_saved_but_unsent_cancel_is_sent_before_it_can_be_given_up() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("scheduler.json");
    let jobs = vec![job("weekly", &["fredsystems/nixos"], "0 5 * * 0")];
    let fake = Arc::new(Fake::default());
    let mut first = build(config(Mode::Live, jobs.clone()), &fake, Store::load(&path));
    step(&mut first, &fake, at(BEFORE)).await;
    step(&mut first, &fake, at(DUE)).await;
    let run = fake.last_run_id();
    drop(first);

    // Simulate a crash between saving the cancel intent and sending it.
    let mut store = Store::load(&path);
    let current = store
        .tasks
        .get_mut(&TaskKey::new("weekly", "fredsystems/nixos"))
        .and_then(|s| s.current.as_mut())
        .expect("in progress");
    current.phase = Phase::Cancelling {
        run_id: run,
        refused: false,
        since: Some(at("2026-12-06T05:46:00Z")),
        sent: false,
    };
    store.save().expect("save");

    // Back hours later: the run is still queued.
    fake.with(|s| s.cancel = CancelBehaviour::Ignored);
    let mut second = build(config(Mode::Live, jobs), &fake, Store::load(&path));
    step(&mut second, &fake, at("2026-12-06T09:00:00Z")).await;
    assert_eq!(fake.with(|s| s.cancels.clone()), [run], "sent first");
    assert!(
        state(&second, "weekly", "fredsystems/nixos")
            .current
            .is_some(),
        "and given its own deadline"
    );
}
