//! The scheduler's slice of the operator configuration.
//!
//! Lives here rather than in [`crate::config`] because every rule in it is
//! about scheduling: what a job is, which repositories it expands to, and what
//! makes a job definition invalid. [`crate::config::Config`] embeds it as its
//! `scheduler` table and calls [`SchedulerConfig::validate`] from its own
//! validation, so a bad job is a startup error like any other config typo.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::PathBuf,
    time::Duration,
};

use serde::{Deserialize, Serialize};

use super::cron::Schedule;
use crate::config::{jiff_duration, jiff_duration_option};

/// How long a dependent job may wait for its upstream jobs before running
/// anyway.
const DEFAULT_MAX_WAIT: Duration = Duration::from_secs(6 * 3600);

/// The longest a missed occurrence stays worth firing after its due time.
///
/// Only a task's *latest* occurrence is ever considered, so this never fires
/// one that a newer occurrence has already superseded.
const DEFAULT_CATCH_UP: Duration = Duration::from_secs(6 * 3600);

/// How long a dispatched run may sit `queued` before it is treated as lost.
const DEFAULT_QUEUED_TIMEOUT: Duration = Duration::from_secs(45 * 60);

/// Base delay between attempts; attempt `n` waits `n` times this.
const DEFAULT_RETRY_BACKOFF: Duration = Duration::from_secs(5 * 60);

/// How often the scheduler wakes. Also the run-polling cadence.
const DEFAULT_TICK: Duration = Duration::from_secs(60);

/// The fastest tick accepted. Every tick polls each in-flight run, so a
/// tighter loop spends rate-limit budget without making anything start sooner
/// than the minute-granularity cron expressions allow.
const MIN_TICK: Duration = Duration::from_secs(15);

/// The branch prefix `fredsystems/flake-update-action` opens its PRs under.
const DEFAULT_SETTLE_PR_PREFIX: &str = "update-";

/// GitHub's cap on `workflow_dispatch` inputs per request.
const MAX_DISPATCH_INPUTS: usize = 25;

/// Whether the scheduler acts, only reports what it would do, or is off.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Mode {
    /// Not started at all, and the collector ignores the job list.
    #[default]
    Off,
    /// Every decision is made and published, but nothing is dispatched. The
    /// run GitHub's own `schedule:` trigger produces is observed in its place,
    /// which is what lets a dry run be compared against GitHub's behaviour.
    ///
    /// An operator's explicit fire request still dispatches for real: that is
    /// how the live path is exercised before the switch.
    DryRun,
    /// Dispatches.
    Live,
}

impl Mode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::DryRun => "dry-run",
            Self::Live => "live",
        }
    }
}

/// The `[scheduler]` table.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct SchedulerConfig {
    pub mode: Mode,

    /// A token per repository owner, as a path to a file containing it.
    ///
    /// Separate from the exporter's own token because that one is meant to be
    /// read-only, and dispatching needs Actions write. Per owner because a
    /// fine-grained token -- the only kind that can be limited to Actions
    /// write without granting `repo` -- is scoped to a single owner.
    pub token_files: BTreeMap<String, PathBuf>,

    /// Upper bound on dispatched runs that have not yet completed, per owner.
    ///
    /// This, not a time window, is what spreads a burst out: GitHub's limit is
    /// on concurrent jobs, so the right throttle is on concurrency.
    pub max_in_flight_per_owner: u32,

    /// Attempts per occurrence, including the first.
    pub max_attempts: u32,

    #[serde(with = "jiff_duration")]
    pub retry_backoff: Duration,

    #[serde(with = "jiff_duration")]
    pub queued_timeout: Duration,

    #[serde(with = "jiff_duration")]
    pub catch_up: Duration,

    /// Default for [`JobConfig::max_wait`].
    #[serde(with = "jiff_duration")]
    pub max_wait: Duration,

    #[serde(with = "jiff_duration")]
    pub tick: Duration,

    pub jobs: Vec<JobConfig>,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            mode: Mode::Off,
            token_files: BTreeMap::new(),
            max_in_flight_per_owner: 5,
            max_attempts: 3,
            retry_backoff: DEFAULT_RETRY_BACKOFF,
            queued_timeout: DEFAULT_QUEUED_TIMEOUT,
            catch_up: DEFAULT_CATCH_UP,
            max_wait: DEFAULT_MAX_WAIT,
            tick: DEFAULT_TICK,
            jobs: Vec::new(),
        }
    }
}

/// One `[[scheduler.jobs]]` entry: a workflow, a cron, and the repositories
/// it runs in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobConfig {
    /// Unique, and what `after` refers to.
    pub name: String,

    /// `owner/name`, or `owner/*` for every unarchived repository of that
    /// owner whose default branch has the workflow file.
    pub repos: Vec<String>,

    /// `owner/name` entries removed from an `owner/*` expansion.
    #[serde(default)]
    pub exclude: Vec<String>,

    /// The workflow's file name under `.github/workflows/`.
    pub workflow: String,

    /// 5-field cron in UTC. `L` in the day-of-month field means the last day
    /// of the month.
    pub cron: String,

    /// `workflow_dispatch` inputs, sent as strings.
    #[serde(default)]
    pub inputs: BTreeMap<String, String>,

    /// Branch or tag to run against. Defaults to the default branch.
    #[serde(default, rename = "ref", skip_serializing_if = "Option::is_none")]
    pub git_ref: Option<String>,

    /// Jobs that must have finished, and whose update pull requests must have
    /// settled, before this one starts.
    #[serde(default)]
    pub after: Vec<String>,

    /// How long to wait on `after` before starting anyway. Defaults to
    /// [`SchedulerConfig::max_wait`].
    #[serde(
        default,
        with = "jiff_duration_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub max_wait: Option<Duration>,

    /// Open pull requests whose head branch starts with this, updated since
    /// this job dispatched, hold back the jobs that depend on it. An empty
    /// string disables the check, so a dependent waits only for the run.
    #[serde(default = "default_settle_pr_prefix")]
    pub settle_pr_prefix: String,

    /// Whether GitHub's own scheduled run of this workflow may stand in for
    /// a dispatch, while the file still has its `schedule:` block.
    ///
    /// Off by default, because the two triggers are not equivalent in
    /// general: a scheduled run gets no `inputs` context, and a workflow may
    /// branch on `github.event_name` or `github.event.schedule` (nixos'
    /// update-flakes does). Turn it on only for a workflow that does the same
    /// work either way.
    #[serde(default)]
    pub adopt_scheduled_runs: bool,
}

fn default_settle_pr_prefix() -> String {
    DEFAULT_SETTLE_PR_PREFIX.to_owned()
}

/// A repository pattern from [`JobConfig::repos`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepoPattern {
    Exact(String),
    /// Every repository of this owner.
    Owner(String),
}

impl RepoPattern {
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        if let Some(owner) = raw.strip_suffix("/*") {
            return (!owner.is_empty() && !owner.contains('/'))
                .then(|| Self::Owner(owner.to_owned()));
        }
        crate::model::is_full_repo_name(raw).then(|| Self::Exact(raw.to_owned()))
    }

    #[must_use]
    pub fn owner(&self) -> &str {
        match self {
            Self::Exact(full) => full
                .split_once('/')
                .map_or(full.as_str(), |(owner, _)| owner),
            Self::Owner(owner) => owner,
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SchedulerConfigError {
    #[error("scheduler job has an empty name")]
    EmptyName,
    #[error("scheduler job `{0}` is defined more than once")]
    DuplicateName(String),
    #[error("scheduler job `{0}` lists no repositories")]
    NoRepos(String),
    #[error(
        "scheduler job `{job}` has invalid repository `{entry}`; expected `owner/name` or `owner/*`"
    )]
    InvalidRepo { job: String, entry: String },
    #[error("scheduler job `{job}` has invalid exclude `{entry}`; expected `owner/name`")]
    InvalidExclude { job: String, entry: String },
    #[error(
        "scheduler job `{job}` has invalid workflow `{workflow}`; expected a file name ending .yml or .yaml"
    )]
    InvalidWorkflow { job: String, workflow: String },
    #[error("scheduler job `{job}` has an invalid cron `{cron}`; expected 5 fields in UTC")]
    InvalidCron { job: String, cron: String },
    #[error(
        "scheduler job `{job}` has {count} inputs; GitHub accepts at most {MAX_DISPATCH_INPUTS}"
    )]
    TooManyInputs { job: String, count: usize },
    #[error("scheduler job `{job}` runs after unknown job `{after}`")]
    UnknownDependency { job: String, after: String },
    #[error("scheduler job `{0}` depends on itself, directly or through other jobs")]
    DependencyCycle(String),
    #[error(
        "scheduler job `{job}` targets owner `{owner}`, which has no entry in scheduler.token_files"
    )]
    MissingToken { job: String, owner: String },
    #[error("scheduler.token_files names owner `{0}` more than once, ignoring case")]
    DuplicateTokenOwner(String),
    #[error("scheduler.max_in_flight_per_owner must be at least 1")]
    NoCapacity,
    #[error("scheduler.max_attempts must be at least 1")]
    NoAttempts,
    #[error("scheduler.tick must be at least {MIN_TICK:?}, got {0:?}")]
    TickTooShort(Duration),
}

impl SchedulerConfig {
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.mode != Mode::Off
    }

    /// Rejects anything that would make a job silently never run, or run
    /// somewhere it should not.
    ///
    /// Checked even when the scheduler is off, so a job list is known good
    /// before the switch that turns it on.
    ///
    /// # Errors
    /// Returns the first problem found.
    pub fn validate(&self) -> Result<(), SchedulerConfigError> {
        if self.max_in_flight_per_owner == 0 {
            return Err(SchedulerConfigError::NoCapacity);
        }
        if self.max_attempts == 0 {
            return Err(SchedulerConfigError::NoAttempts);
        }
        if self.tick < MIN_TICK {
            return Err(SchedulerConfigError::TickTooShort(self.tick));
        }

        // GitHub owners are case-insensitive, and so are the client lookups;
        // two entries differing only in case would leave which token wins to
        // hash order.
        let mut token_owners = HashSet::new();
        for owner in self.token_files.keys() {
            if !token_owners.insert(owner.to_ascii_lowercase()) {
                return Err(SchedulerConfigError::DuplicateTokenOwner(owner.clone()));
            }
        }

        let mut names = HashSet::new();
        for job in &self.jobs {
            if job.name.trim().is_empty() {
                return Err(SchedulerConfigError::EmptyName);
            }
            if !names.insert(job.name.as_str()) {
                return Err(SchedulerConfigError::DuplicateName(job.name.clone()));
            }
            job.validate()?;
            if self.is_enabled() {
                for pattern in job.patterns() {
                    if !token_owners.contains(&pattern.owner().to_ascii_lowercase()) {
                        return Err(SchedulerConfigError::MissingToken {
                            job: job.name.clone(),
                            owner: pattern.owner().to_owned(),
                        });
                    }
                }
            }
        }

        for job in &self.jobs {
            for after in &job.after {
                if !names.contains(after.as_str()) {
                    return Err(SchedulerConfigError::UnknownDependency {
                        job: job.name.clone(),
                        after: after.clone(),
                    });
                }
            }
        }
        self.check_acyclic()
    }

    /// Depth-first search for a dependency cycle. A cycle would deadlock
    /// every job on it until each one's `max_wait` expired, every time.
    fn check_acyclic(&self) -> Result<(), SchedulerConfigError> {
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum Mark {
            Visiting,
            Done,
        }
        fn visit<'a>(
            name: &'a str,
            edges: &HashMap<&'a str, &'a [String]>,
            marks: &mut HashMap<&'a str, Mark>,
        ) -> Result<(), SchedulerConfigError> {
            match marks.get(name) {
                Some(Mark::Done) => return Ok(()),
                Some(Mark::Visiting) => {
                    return Err(SchedulerConfigError::DependencyCycle(name.to_owned()));
                }
                None => {}
            }
            marks.insert(name, Mark::Visiting);
            for next in edges.get(name).copied().unwrap_or_default() {
                visit(next, edges, marks)?;
            }
            marks.insert(name, Mark::Done);
            Ok(())
        }

        let edges: HashMap<&str, &[String]> = self
            .jobs
            .iter()
            .map(|job| (job.name.as_str(), job.after.as_slice()))
            .collect();
        let mut marks = HashMap::new();
        for job in &self.jobs {
            visit(&job.name, &edges, &mut marks)?;
        }
        Ok(())
    }

    /// The cron expressions this scheduler fires `workflow_path` on in
    /// `full_name`, for the collector's staleness interval.
    ///
    /// Once a workflow's `schedule:` block is removed in favour of this
    /// scheduler, its definition no longer says it is cadenced, and without
    /// this the staleness alert would stop covering exactly the workflows the
    /// scheduler exists to keep running.
    ///
    /// Purely static: an `owner/*` job is assumed to cover every repository of
    /// that owner, and the workflow path does the narrowing. Empty when the
    /// scheduler is off.
    ///
    /// A job pinned to a `ref` other than `default_branch` is left out: the
    /// collector reports default-branch runs only, so its cadence would be
    /// measured against runs the job never produces.
    #[must_use]
    pub fn crons_for(
        &self,
        full_name: &str,
        workflow_path: &str,
        default_branch: &str,
    ) -> Vec<&str> {
        if !self.is_enabled() {
            return Vec::new();
        }
        self.jobs
            .iter()
            .filter(|job| job.workflow_path() == workflow_path)
            .filter(|job| {
                job.git_ref
                    .as_deref()
                    .is_none_or(|git_ref| git_ref == default_branch)
            })
            .filter(|job| self.job_covers(job, full_name))
            .map(|job| job.cron.as_str())
            .collect()
    }

    /// Whether `job` applies to `full_name`, ignoring whether the workflow
    /// file exists there.
    ///
    /// An explicit entry always applies. An `owner/*` entry applies unless the
    /// repository is excluded, or another job names it explicitly for the
    /// same workflow -- so a repository can be pulled out of a fleet-wide
    /// weekly job and given its own cadence without listing an exclude in two
    /// places.
    #[must_use]
    pub fn job_covers(&self, job: &JobConfig, full_name: &str) -> bool {
        job.patterns().iter().any(|pattern| match pattern {
            RepoPattern::Exact(exact) => exact.eq_ignore_ascii_case(full_name),
            RepoPattern::Owner(owner) => {
                full_name
                    .split_once('/')
                    .is_some_and(|(o, _)| o.eq_ignore_ascii_case(owner))
                    && !job.excludes(full_name)
                    && !self.explicitly_claimed(&job.workflow, full_name)
            }
        })
    }

    /// Whether any job names `full_name` explicitly for `workflow`.
    #[must_use]
    pub fn explicitly_claimed(&self, workflow: &str, full_name: &str) -> bool {
        self.jobs.iter().any(|job| {
            job.workflow == workflow
                && job.patterns().iter().any(|pattern| {
                    matches!(pattern, RepoPattern::Exact(exact) if exact.eq_ignore_ascii_case(full_name))
                })
        })
    }
}

impl JobConfig {
    fn validate(&self) -> Result<(), SchedulerConfigError> {
        if self.repos.is_empty() {
            return Err(SchedulerConfigError::NoRepos(self.name.clone()));
        }
        for entry in &self.repos {
            if RepoPattern::parse(entry).is_none() {
                return Err(SchedulerConfigError::InvalidRepo {
                    job: self.name.clone(),
                    entry: entry.clone(),
                });
            }
        }
        for entry in &self.exclude {
            if !crate::model::is_full_repo_name(entry) {
                return Err(SchedulerConfigError::InvalidExclude {
                    job: self.name.clone(),
                    entry: entry.clone(),
                });
            }
        }
        let path = std::path::Path::new(&self.workflow);
        let workflow_ok = !self.workflow.contains('/')
            && path.file_stem().is_some_and(|stem| !stem.is_empty())
            && path.extension().is_some_and(|ext| {
                ext.eq_ignore_ascii_case("yml") || ext.eq_ignore_ascii_case("yaml")
            });
        if !workflow_ok {
            return Err(SchedulerConfigError::InvalidWorkflow {
                job: self.name.clone(),
                workflow: self.workflow.clone(),
            });
        }
        if Schedule::parse(&self.cron).is_none() {
            return Err(SchedulerConfigError::InvalidCron {
                job: self.name.clone(),
                cron: self.cron.clone(),
            });
        }
        if self.inputs.len() > MAX_DISPATCH_INPUTS {
            return Err(SchedulerConfigError::TooManyInputs {
                job: self.name.clone(),
                count: self.inputs.len(),
            });
        }
        if self.after.contains(&self.name) {
            return Err(SchedulerConfigError::DependencyCycle(self.name.clone()));
        }
        Ok(())
    }

    /// Parsed repository patterns. Validation guarantees every entry parses,
    /// so an unparsable one -- unreachable after startup -- is dropped rather
    /// than matched.
    #[must_use]
    pub fn patterns(&self) -> Vec<RepoPattern> {
        self.repos
            .iter()
            .filter_map(|raw| RepoPattern::parse(raw))
            .collect()
    }

    #[must_use]
    pub fn excludes(&self, full_name: &str) -> bool {
        self.exclude
            .iter()
            .any(|entry| entry.eq_ignore_ascii_case(full_name))
    }

    #[must_use]
    pub fn workflow_path(&self) -> String {
        format!(".github/workflows/{}", self.workflow)
    }

    #[must_use]
    pub fn max_wait_or(&self, default: Duration) -> Duration {
        self.max_wait.unwrap_or(default)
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
            settle_pr_prefix: default_settle_pr_prefix(),
            adopt_scheduled_runs: false,
        }
    }

    fn enabled(jobs: Vec<JobConfig>) -> SchedulerConfig {
        let mut token_files = BTreeMap::new();
        token_files.insert("fredsystems".to_owned(), PathBuf::from("/t/f"));
        token_files.insert("sdr-enthusiasts".to_owned(), PathBuf::from("/t/s"));
        SchedulerConfig {
            mode: Mode::DryRun,
            token_files,
            jobs,
            ..SchedulerConfig::default()
        }
    }

    #[test]
    fn the_default_is_off_and_valid() {
        let config = SchedulerConfig::default();
        assert_eq!(config.mode, Mode::Off);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn a_well_formed_job_list_validates() {
        let mut second = job("weekly", &["sdr-enthusiasts/*"], "0 5 * * 0");
        second.after = vec!["precommit".to_owned()];
        let config = enabled(vec![
            job(
                "precommit",
                &["fredsystems/pre-commit-checks"],
                "0 12 L * *",
            ),
            second,
        ]);
        assert_eq!(config.validate(), Ok(()));
    }

    #[test]
    fn a_duplicate_job_name_is_rejected() {
        let config = enabled(vec![
            job("a", &["fredsystems/x"], "0 5 * * 0"),
            job("a", &["fredsystems/y"], "0 5 * * 0"),
        ]);
        assert_eq!(
            config.validate(),
            Err(SchedulerConfigError::DuplicateName("a".to_owned()))
        );
    }

    #[test]
    fn malformed_repositories_and_workflows_are_rejected() {
        for bad in ["nope", "a/b/c", "/*", "a/"] {
            let config = enabled(vec![job("a", &[bad], "0 5 * * 0")]);
            assert!(
                matches!(
                    config.validate(),
                    Err(SchedulerConfigError::InvalidRepo { .. })
                ),
                "{bad:?} must be rejected"
            );
        }
        for bad in ["ci", ".github/workflows/ci.yml", ".yml"] {
            let mut j = job("a", &["fredsystems/x"], "0 5 * * 0");
            bad.clone_into(&mut j.workflow);
            assert!(
                matches!(
                    enabled(vec![j]).validate(),
                    Err(SchedulerConfigError::InvalidWorkflow { .. })
                ),
                "{bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn a_six_field_or_garbage_cron_is_rejected() {
        for bad in ["0 0 5 * * 0", "not a cron", "61 * * * *"] {
            assert!(
                matches!(
                    enabled(vec![job("a", &["fredsystems/x"], bad)]).validate(),
                    Err(SchedulerConfigError::InvalidCron { .. })
                ),
                "{bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn an_unknown_dependency_is_rejected() {
        let mut j = job("a", &["fredsystems/x"], "0 5 * * 0");
        j.after = vec!["missing".to_owned()];
        assert!(matches!(
            enabled(vec![j]).validate(),
            Err(SchedulerConfigError::UnknownDependency { .. })
        ));
    }

    #[test]
    fn a_dependency_cycle_is_rejected() {
        let mut a = job("a", &["fredsystems/x"], "0 5 * * 0");
        a.after = vec!["b".to_owned()];
        let mut b = job("b", &["fredsystems/y"], "0 5 * * 0");
        b.after = vec!["a".to_owned()];
        assert!(matches!(
            enabled(vec![a, b]).validate(),
            Err(SchedulerConfigError::DependencyCycle(_))
        ));

        let mut own = job("own", &["fredsystems/x"], "0 5 * * 0");
        own.after = vec!["own".to_owned()];
        assert!(matches!(
            enabled(vec![own]).validate(),
            Err(SchedulerConfigError::DependencyCycle(_))
        ));
    }

    #[test]
    fn an_enabled_scheduler_needs_a_token_for_every_owner_it_targets() {
        let config = enabled(vec![job("a", &["fredclausen/thing"], "0 5 * * 0")]);
        assert_eq!(
            config.validate(),
            Err(SchedulerConfigError::MissingToken {
                job: "a".to_owned(),
                owner: "fredclausen".to_owned()
            })
        );

        // Off: the job list is still validated, but tokens are not required
        // until it would actually dispatch.
        let off = SchedulerConfig {
            mode: Mode::Off,
            ..config
        };
        assert_eq!(off.validate(), Ok(()));
    }

    #[test]
    fn crons_for_matches_explicit_and_owner_entries_by_workflow_path() {
        let config = enabled(vec![
            job("weekly", &["sdr-enthusiasts/*"], "0 5 * * 0"),
            job(
                "cgw",
                &["sdr-enthusiasts/common-github-workflows"],
                "0 14 L * *",
            ),
        ]);
        let path = ".github/workflows/update-flakes.yaml";
        assert_eq!(
            config.crons_for("sdr-enthusiasts/docker-tar1090", path, "main"),
            ["0 5 * * 0"]
        );
        // Named explicitly by another job for the same workflow, so the
        // fleet-wide entry steps aside.
        assert_eq!(
            config.crons_for("sdr-enthusiasts/common-github-workflows", path, "main"),
            ["0 14 L * *"]
        );
        assert_eq!(
            config.crons_for(
                "sdr-enthusiasts/docker-tar1090",
                ".github/workflows/ci.yml",
                "main"
            ),
            Vec::<&str>::new()
        );
        assert_eq!(
            config.crons_for("fredsystems/nixos", path, "main"),
            Vec::<&str>::new()
        );
    }

    #[test]
    fn crons_for_honours_excludes_and_is_case_insensitive() {
        let mut weekly = job("weekly", &["sdr-enthusiasts/*"], "0 5 * * 0");
        weekly.exclude = vec!["sdr-enthusiasts/docker-acarshub".to_owned()];
        let config = enabled(vec![weekly]);
        let path = ".github/workflows/update-flakes.yaml";
        assert_eq!(
            config.crons_for("SDR-Enthusiasts/Docker-ACARSHub", path, "main"),
            Vec::<&str>::new()
        );
        assert_eq!(
            config.crons_for("SDR-Enthusiasts/x", path, "main"),
            ["0 5 * * 0"]
        );
    }

    #[test]
    fn crons_for_is_empty_when_the_scheduler_is_off() {
        let config = SchedulerConfig {
            mode: Mode::Off,
            ..enabled(vec![job("a", &["fredsystems/nixos"], "0 5 * * 0")])
        };
        assert_eq!(
            config.crons_for(
                "fredsystems/nixos",
                ".github/workflows/update-flakes.yaml",
                "main"
            ),
            Vec::<&str>::new()
        );
    }

    #[test]
    fn two_explicit_jobs_on_the_same_workflow_both_apply() {
        // nixos runs update-flakes weekly for auto inputs and monthly for
        // manual ones: two jobs, one workflow, both explicit.
        let config = enabled(vec![
            job("auto", &["fredsystems/nixos"], "0 5 * * 0"),
            job("manual", &["fredsystems/nixos"], "0 6 1 * *"),
        ]);
        assert_eq!(
            config.crons_for(
                "fredsystems/nixos",
                ".github/workflows/update-flakes.yaml",
                "main"
            ),
            ["0 5 * * 0", "0 6 1 * *"]
        );
    }

    #[test]
    fn token_owners_match_repositories_ignoring_case() {
        let config = enabled(vec![job("a", &["FredSystems/nixos"], "0 5 * * 0")]);
        assert_eq!(config.validate(), Ok(()));
    }

    #[test]
    fn a_token_owner_listed_twice_in_different_case_is_rejected() {
        let mut config = enabled(vec![job("a", &["fredsystems/nixos"], "0 5 * * 0")]);
        config
            .token_files
            .insert("FredSystems".to_owned(), PathBuf::from("/t/other"));
        assert!(matches!(
            config.validate(),
            Err(SchedulerConfigError::DuplicateTokenOwner(_))
        ));
    }

    #[test]
    fn a_job_pinned_to_another_ref_contributes_no_default_branch_cadence() {
        let mut release = job("release", &["fredsystems/nixos"], "0 5 * * 0");
        release.git_ref = Some("release".to_owned());
        let mut pinned_main = job("main", &["fredsystems/nixos"], "0 6 1 * *");
        pinned_main.git_ref = Some("main".to_owned());
        let config = enabled(vec![release, pinned_main]);
        assert_eq!(
            config.crons_for(
                "fredsystems/nixos",
                ".github/workflows/update-flakes.yaml",
                "main"
            ),
            ["0 6 1 * *"]
        );
    }

    #[test]
    fn a_job_table_parses_from_toml() {
        let raw = r#"
            mode = "dry-run"
            max_in_flight_per_owner = 3
            catch_up = "2h"

            [token_files]
            fredsystems = "/run/credentials/x/dispatch-fredsystems"

            [[jobs]]
            name = "nixos-update-flakes"
            repos = ["fredsystems/nixos"]
            workflow = "update-flakes.yaml"
            cron = "0 5 * * 0"
            inputs = { target = "auto" }
            after = []
            max_wait = "3h"
        "#;
        let config: SchedulerConfig = toml_from_str(raw);
        assert_eq!(config.mode, Mode::DryRun);
        assert_eq!(config.max_in_flight_per_owner, 3);
        assert_eq!(config.catch_up, Duration::from_secs(7200));
        let job = config.jobs.first().expect("one job");
        assert_eq!(job.inputs.get("target").map(String::as_str), Some("auto"));
        assert_eq!(job.max_wait, Some(Duration::from_secs(3 * 3600)));
        assert_eq!(job.settle_pr_prefix, "update-");
        assert_eq!(config.validate(), Ok(()));
    }

    fn toml_from_str(raw: &str) -> SchedulerConfig {
        use figment::{
            Figment,
            providers::{Format, Toml},
        };
        Figment::from(figment::providers::Serialized::defaults(
            SchedulerConfig::default(),
        ))
        .merge(Toml::string(raw))
        .extract()
        .expect("scheduler table should parse")
    }
}
