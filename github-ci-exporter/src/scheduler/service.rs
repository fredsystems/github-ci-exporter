//! Runs the [`Engine`] on its own task and exposes it to the HTTP server.
//!
//! The engine is owned by one task and never shared: the server talks to it
//! through a channel ([`SchedulerHandle::fire`]) and reads the snapshot the
//! loop publishes after every tick. A slow tick -- many runs to poll -- can
//! therefore delay a fire request, but can never block `/metrics`.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use jiff::Timestamp;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tracing::{info, warn};

use super::{
    api::SchedulerApi,
    engine::{Engine, FireError, IndexedRepo, Snapshot},
    state::TaskKey,
};
use crate::{lifecycle::Shutdown, metrics::Publisher};

/// How long the fire endpoint waits for the engine to accept a request. A
/// tick in progress has to finish first.
const FIRE_REPLY_TIMEOUT: Duration = Duration::from_secs(60);

type FireRequest = (TaskKey, oneshot::Sender<Result<(), FireError>>);

/// The server's view of a running scheduler.
#[derive(Debug, Clone)]
pub struct SchedulerHandle {
    snapshot: Arc<Mutex<Option<Arc<Snapshot>>>>,
    fires: mpsc::Sender<FireRequest>,
}

/// Why a fire request was not accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FireRejection {
    #[error(transparent)]
    Engine(#[from] FireError),
    #[error("the scheduler did not answer in time")]
    Timeout,
    #[error("the scheduler is not running")]
    Stopped,
}

impl SchedulerHandle {
    /// The snapshot from the most recent tick, if one has completed.
    #[must_use]
    pub fn snapshot(&self) -> Option<Arc<Snapshot>> {
        self.snapshot.lock().ok().and_then(|s| s.clone())
    }

    /// Asks the engine to fire `key` now.
    ///
    /// # Errors
    /// [`FireRejection`] if the engine refused it, did not answer, or is gone.
    pub async fn fire(&self, key: TaskKey) -> Result<(), FireRejection> {
        let (reply, answer) = oneshot::channel();
        // One deadline over both halves: a full channel during a slow tick
        // must time out like a slow reply, not hold the request open.
        let exchange = async {
            self.fires
                .send((key, reply))
                .await
                .map_err(|_| FireRejection::Stopped)?;
            answer.await.map_err(|_| FireRejection::Stopped)
        };
        match tokio::time::timeout(FIRE_REPLY_TIMEOUT, exchange).await {
            Ok(Ok(result)) => result.map_err(FireRejection::from),
            Ok(Err(rejection)) => Err(rejection),
            Err(_) => Err(FireRejection::Timeout),
        }
    }
}

/// Spawns the scheduler loop and returns the handle to it, and the task
/// itself so shutdown can wait for it.
///
/// The loop stops when `shutdown` is requested. Task validation in progress
/// is abandoned; a scheduling pass in progress finishes first, and none
/// starts after.
pub fn spawn<A: SchedulerApi + 'static>(
    engine: Engine<A>,
    publisher: Publisher,
    tick: Duration,
    shutdown: Shutdown,
) -> (SchedulerHandle, JoinHandle<()>) {
    let snapshot = Arc::new(Mutex::new(None));
    let (fires, requests) = mpsc::channel(16);
    let task = tokio::spawn(run(
        engine,
        publisher,
        requests,
        Arc::clone(&snapshot),
        tick,
        shutdown,
    ));
    (SchedulerHandle { snapshot, fires }, task)
}

async fn run<A: SchedulerApi>(
    mut engine: Engine<A>,
    publisher: Publisher,
    mut requests: mpsc::Receiver<FireRequest>,
    snapshot: Arc<Mutex<Option<Arc<Snapshot>>>>,
    tick: Duration,
    shutdown: Shutdown,
) {
    let mut ticker = tokio::time::interval(tick);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        // Requests ahead of the ticker: a pass that overruns the tick leaves
        // the ticker ready every time, and would starve them into timeouts.
        // Every iteration ends in a pass, so the ticker cannot be starved.
        tokio::select! {
            biased;
            () = shutdown.requested() => {
                info!("workflow scheduler stopped");
                return;
            }
            request = requests.recv() => {
                let Some((key, reply)) = request else {
                    // Every handle is gone, so the server has stopped.
                    return;
                };
                // The requester already got a timeout. Queuing it now would
                // dispatch for real behind an answer of "unavailable".
                if reply.is_closed() {
                    warn!(job = key.job, repo = key.repo, "dropping a fire request that timed out before it was read");
                } else {
                    let result = engine.request_fire(&key);
                    if reply.send(result).is_err() && result.is_ok() {
                        warn!(job = key.job, repo = key.repo, "fire requester went away before the reply; withdrawing it");
                        engine.withdraw_fire(&key);
                    }
                }
                // Accepted or not, tick now: an accepted fire should
                // dispatch immediately rather than at the next minute.
            }
            _ = ticker.tick() => {}
        }

        let now = Timestamp::now();
        let index = indexed_repos(&publisher);
        // Validation only reads from GitHub and keeps its results in memory,
        // so it is dropped outright on shutdown. It is the slow part: every
        // task after a restart, and every task again each hour.
        tokio::select! {
            biased;
            () = shutdown.requested() => {
                info!("workflow scheduler stopped during task validation");
                return;
            }
            () = engine.refresh_tasks(now, index.as_deref()) => {}
        }
        engine.tick(now).await;

        let current = Arc::new(engine.snapshot(now));
        publisher.publish_scheduler(super::metrics::render(&current));
        if let Ok(mut slot) = snapshot.lock() {
            *slot = Some(current);
        }
    }
}

/// The collector's discovery result, once it has completed a sweep.
fn indexed_repos(publisher: &Publisher) -> Option<Vec<IndexedRepo>> {
    let index = publisher.repo_index();
    index.generated_at?;
    Some(
        index
            .repos
            .iter()
            .map(|entry| IndexedRepo {
                owner: entry.owner.clone(),
                name: entry.name.clone(),
                archived: entry.archived,
            })
            .collect(),
    )
}
