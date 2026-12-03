//! Dispatching scheduled workflows instead of relying on GitHub's `schedule:`.
//!
//! GitHub's cron trigger is best-effort, and in practice it is often hours
//! late or never fires at all: during the 2026-12-02 incident, daily jobs ran
//! 16-22 hours late and hourly ones went 12 hours without a run. This module
//! fires the same workflows through `workflow_dispatch` on a schedule the
//! exporter keeps itself, and adds what GitHub's trigger never had:
//!
//! * **Catch-up.** An occurrence missed while the exporter was down is fired
//!   when it comes back, if it is still worth firing.
//! * **Ordering.** A job can run `after` others, and waits until their runs
//!   have finished *and* their update pull requests have merged, so a
//!   downstream flake update picks up the upstream one in the same cycle.
//! * **Spreading.** At most `max_in_flight_per_owner` dispatched runs are in
//!   flight per owner, so fifty repositories due at 05:00 do not all queue
//!   against the same concurrency limit at once.
//! * **Retries for GitHub's failures only.** A run that never started, sat in
//!   the queue, or lost its runner is retried; a run whose own code failed is
//!   reported, not hidden.
//! * **A dry run** that makes every decision, dispatches nothing, and watches
//!   GitHub's own scheduled runs in its place, so the two can be compared
//!   before any `schedule:` block is removed.
//!
//! [`engine`] is the state machine, written against the [`api::SchedulerApi`]
//! trait; [`github`] implements that trait over REST; [`state`] persists what
//! must survive a restart; [`config`] and [`cron`] define and parse jobs;
//! [`metrics`] renders the engine's snapshot; [`service`] runs the engine on
//! its own task and hands the HTTP server a handle to it.

pub mod api;
pub mod config;
pub mod cron;
pub mod engine;
pub mod github;
pub mod metrics;
pub mod service;
pub mod state;

pub use config::{JobConfig, Mode, SchedulerConfig};
pub use engine::Engine;
pub use github::GitHubApi;
pub use service::{SchedulerHandle, spawn};
pub use state::Store;
