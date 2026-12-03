//! The scheduler's metric families, rendered from an [`Snapshot`].
//!
//! Rebuilt from scratch every tick into its own registry, for the same reason
//! the collector rebuilds its own (see [`crate::metrics`]): a task that stops
//! existing must stop producing series, and a scrape must never see half a
//! tick. Every value is a gauge derived from persisted state, so nothing here
//! needs carrying across the swap.

use prometheus_client::{
    encoding::EncodeLabelSet,
    metrics::{family::Family, gauge::Gauge},
    registry::Registry,
};

use super::{
    engine::{Snapshot, TaskSnapshot, Validation},
    state::{Outcome, Phase},
};

/// Per-task labels.
///
/// The scheduler job is `scheduler_job`, not `job`: Prometheus attaches its
/// own `job` target label to every scraped series, and a clashing exposed
/// label is silently renamed to `exported_job`, which no rule would think to
/// select on.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct TaskLabels {
    scheduler_job: String,
    org: String,
    repo: String,
    workflow: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct TaskValueLabels {
    scheduler_job: String,
    org: String,
    repo: String,
    workflow: String,
    value: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ModeLabels {
    mode: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OwnerLabels {
    org: String,
}

fn labels(task: &TaskSnapshot) -> TaskLabels {
    TaskLabels {
        scheduler_job: task.job.clone(),
        org: task.owner.clone(),
        repo: task.repo.clone(),
        workflow: task.workflow.clone(),
    }
}

fn valued(task: &TaskSnapshot, value: &str) -> TaskValueLabels {
    TaskValueLabels {
        scheduler_job: task.job.clone(),
        org: task.owner.clone(),
        repo: task.repo.clone(),
        workflow: task.workflow.clone(),
        value: value.to_owned(),
    }
}

const fn phase_name(phase: &Phase) -> &'static str {
    match phase {
        Phase::Waiting => "waiting",
        Phase::Backoff { .. } => "backoff",
        Phase::Locating { .. } => "locating",
        Phase::Tracking {
            observed: false, ..
        } => "tracking",
        Phase::Cancelling { .. } => "cancelling",
        Phase::ConfirmingRerun { .. } => "confirming_rerun",
        // Waiting for GitHub's own run, or following it once it appeared.
        Phase::Tracking { observed: true, .. } | Phase::Observing { .. } => "observing",
    }
}

/// Renders `snapshot` into a fresh `github_scheduler`-prefixed registry.
#[must_use]
#[allow(clippy::too_many_lines)] // A flat list of registrations and fills.
pub fn render(snapshot: &Snapshot) -> Registry {
    let mut registry = Registry::with_prefix("github_scheduler");

    let mode = Family::<ModeLabels, Gauge>::default();
    registry.register(
        "mode",
        "1 for the scheduler's current mode: off, dry-run, or live",
        mode.clone(),
    );
    let last_tick = Gauge::<i64>::default();
    registry.register(
        "last_tick_timestamp_seconds",
        "When the scheduler last completed a tick",
        last_tick.clone(),
    );
    let in_flight = Family::<OwnerLabels, Gauge>::default();
    registry.register(
        "in_flight",
        "Dispatched runs not yet completed, per owner",
        in_flight.clone(),
    );
    let max_in_flight = Gauge::<i64>::default();
    registry.register(
        "max_in_flight_per_owner",
        "The configured cap on in-flight runs per owner",
        max_in_flight.clone(),
    );
    let validation = Family::<TaskValueLabels, Gauge>::default();
    registry.register(
        "task_validation",
        "1 for each task's validation status: valid, pending, or why it cannot be scheduled",
        validation.clone(),
    );
    let github_schedule = Family::<TaskLabels, Gauge>::default();
    registry.register(
        "github_schedule_present",
        "1 if the workflow file still declares its own schedule, which GitHub will also fire",
        github_schedule.clone(),
    );
    let next_due = Family::<TaskLabels, Gauge>::default();
    registry.register(
        "next_due_timestamp_seconds",
        "When this task's next occurrence is due",
        next_due.clone(),
    );
    let current_due = Family::<TaskLabels, Gauge>::default();
    registry.register(
        "current_due_timestamp_seconds",
        "Due time of the occurrence in progress; absent when idle",
        current_due.clone(),
    );
    let phase = Family::<TaskValueLabels, Gauge>::default();
    registry.register(
        "phase",
        "1 for the phase of the occurrence in progress: waiting, backoff, locating, tracking, cancelling, confirming_rerun, or observing",
        phase.clone(),
    );
    let attempts = Family::<TaskLabels, Gauge>::default();
    registry.register(
        "current_attempts",
        "Dispatch attempts made so far for the occurrence in progress",
        attempts.clone(),
    );
    let waiting_on_dependency = Family::<TaskLabels, Gauge>::default();
    registry.register(
        "waiting_on_dependency",
        "1 if the occurrence in progress is held back by an upstream job",
        waiting_on_dependency.clone(),
    );
    let last_started = Family::<TaskLabels, Gauge>::default();
    registry.register(
        "last_start_timestamp_seconds",
        "When the most recent occurrence was dispatched (or, in dry run, would have been)",
        last_started.clone(),
    );
    let last_finished = Family::<TaskLabels, Gauge>::default();
    registry.register(
        "last_finish_timestamp_seconds",
        "When the most recent occurrence finished",
        last_finished.clone(),
    );
    let last_outcome = Family::<TaskValueLabels, Gauge>::default();
    registry.register(
        "last_outcome",
        "1 for how the most recent occurrence ended",
        last_outcome.clone(),
    );
    let last_lateness = Family::<TaskLabels, Gauge>::default();
    registry.register(
        "last_lateness_seconds",
        "How long after its due time the most recent occurrence started",
        last_lateness.clone(),
    );
    let last_attempts = Family::<TaskLabels, Gauge>::default();
    registry.register(
        "last_attempts",
        "Dispatch attempts the most recent finished occurrence used",
        last_attempts.clone(),
    );
    let github_lag = Family::<TaskLabels, Gauge>::default();
    registry.register(
        "github_lag_seconds",
        "Dry run: how long after its due time GitHub's own scheduled run was created",
        github_lag.clone(),
    );

    mode.get_or_create(&ModeLabels {
        mode: snapshot.mode.to_owned(),
    })
    .set(1);
    if let Some(at) = snapshot.last_tick {
        last_tick.set(at.as_second());
    }
    max_in_flight.set(i64::from(snapshot.max_in_flight_per_owner));
    for (owner, count) in &snapshot.in_flight {
        in_flight
            .get_or_create(&OwnerLabels { org: owner.clone() })
            .set(i64::from(*count));
    }

    for task in &snapshot.tasks {
        let task_labels = labels(task);
        validation
            .get_or_create(&valued(task, task.validation.as_str()))
            .set(1);
        if let Validation::Valid { github_crons, .. } = &task.validation {
            github_schedule
                .get_or_create(&task_labels)
                .set(i64::from(!github_crons.is_empty()));
        }
        if let Some(at) = task.next_due {
            next_due.get_or_create(&task_labels).set(at.as_second());
        }
        if let Some(current) = &task.state.current {
            current_due
                .get_or_create(&task_labels)
                .set(current.due.as_second());
            phase
                .get_or_create(&valued(task, phase_name(&current.phase)))
                .set(1);
            attempts
                .get_or_create(&task_labels)
                .set(i64::from(current.attempts));
            waiting_on_dependency
                .get_or_create(&task_labels)
                .set(i64::from(task.waiting_on_dependency));
        }
        if let Some(at) = task.state.last_started_at {
            last_started.get_or_create(&task_labels).set(at.as_second());
        }
        if let Some(at) = task.state.last_finished_at {
            last_finished
                .get_or_create(&task_labels)
                .set(at.as_second());
        }
        if let Some(outcome) = task.state.last_outcome {
            for candidate in Outcome::ALL {
                last_outcome
                    .get_or_create(&valued(task, candidate.as_str()))
                    .set(i64::from(candidate == outcome));
            }
        }
        if let Some(seconds) = task.state.last_lateness_seconds {
            last_lateness.get_or_create(&task_labels).set(seconds);
        }
        if let Some(count) = task.state.last_attempts {
            last_attempts
                .get_or_create(&task_labels)
                .set(i64::from(count));
        }
        if let Some(seconds) = task.state.last_github_lag_seconds {
            github_lag.get_or_create(&task_labels).set(seconds);
        }
    }

    registry
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    reason = "panicking is how a test reports failure"
)]
mod tests {
    use std::collections::BTreeMap;

    use jiff::Timestamp;
    use prometheus_client::encoding::text::encode;

    use super::*;
    use crate::scheduler::state::{Current, TaskState};

    fn render_text(snapshot: &Snapshot) -> String {
        let mut out = String::new();
        encode(&mut out, &render(snapshot)).expect("encode");
        out
    }

    #[test]
    fn an_idle_valid_task_and_a_tracked_one_render_their_series() {
        let now: Timestamp = "2026-12-06T05:01:00Z".parse().expect("ts");
        let mut current = Current::new("2026-12-06T05:00:00Z".parse().expect("ts"), false);
        current.attempts = 2;
        current.phase = Phase::Tracking {
            run_id: 1,
            attempt: 2,
            since: now,
            observed: false,
            poll_failing_since: None,
        };
        let snapshot = Snapshot {
            mode: "live",
            generated_at: now,
            last_tick: Some(now),
            max_in_flight_per_owner: 5,
            in_flight: BTreeMap::from([("sdr-enthusiasts".to_owned(), 1)]),
            tasks: vec![TaskSnapshot {
                job: "weekly".to_owned(),
                owner: "sdr-enthusiasts".to_owned(),
                repo: "docker-tar1090".to_owned(),
                workflow: "update-flakes.yaml".to_owned(),
                cron: "0 5 * * 0".to_owned(),
                validation: Validation::Valid {
                    git_ref: "main".to_owned(),
                    github_crons: vec!["0 5 * * 0".to_owned()],
                },
                next_due: Some("2026-12-13T05:00:00Z".parse().expect("ts")),
                waiting_on_dependency: false,
                state: TaskState {
                    current: Some(current),
                    last_outcome: Some(Outcome::Success),
                    ..TaskState::default()
                },
            }],
        };

        let text = render_text(&snapshot);
        assert!(
            text.contains(r#"github_scheduler_mode{mode="live"} 1"#),
            "{text}"
        );
        assert!(text.contains(r#"github_scheduler_in_flight{org="sdr-enthusiasts"} 1"#));
        assert!(text.contains(r#"value="valid"} 1"#));
        assert!(text.contains(r#"github_scheduler_phase{scheduler_job="weekly",org="sdr-enthusiasts",repo="docker-tar1090",workflow="update-flakes.yaml",value="tracking"} 1"#));
        assert!(text.contains(r#"github_scheduler_current_attempts{scheduler_job="weekly",org="sdr-enthusiasts",repo="docker-tar1090",workflow="update-flakes.yaml"} 2"#));
        assert!(text.contains(r#"github_scheduler_github_schedule_present{scheduler_job="weekly",org="sdr-enthusiasts",repo="docker-tar1090",workflow="update-flakes.yaml"} 1"#));
        // Every outcome is published, so the one that is no longer current
        // reads 0 rather than vanishing.
        assert!(text.contains(r#"value="success"} 1"#));
        assert!(text.contains(r#"value="gave_up"} 0"#));
    }
}
