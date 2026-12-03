//! Process lifecycle: one shutdown signal shared by every long-running part
//! of the exporter, and a bounded wait for each of them to stop.
//!
//! The exporter must exit promptly when asked. systemd kills it after 90
//! seconds, and a reboot waits that long first. Nothing in flight is worth
//! the wait: a collection cycle publishes only when it completes, every state
//! file is replaced by rename, and the scheduler writes its intent to disk
//! before each request. So shutdown abandons a collection cycle mid-sweep,
//! lets a scheduler tick that has already started finish, and gives every
//! task a fixed deadline before it is dropped regardless.

use std::{future::Future, sync::Arc, time::Duration};

use tokio::{sync::watch, task::JoinHandle};
use tracing::info;

/// Creates a linked trigger and signal, with shutdown not yet requested.
#[must_use]
pub fn channel() -> (ShutdownTrigger, Shutdown) {
    let (sender, receiver) = watch::channel(false);
    (ShutdownTrigger(Arc::new(sender)), Shutdown(receiver))
}

/// Requests shutdown. Every clone requests the same one.
#[derive(Debug, Clone)]
pub struct ShutdownTrigger(Arc<watch::Sender<bool>>);

impl ShutdownTrigger {
    /// Requests shutdown. Requesting it again has no further effect.
    pub fn trigger(&self) {
        self.0.send_replace(true);
    }

    /// A guard that requests shutdown when dropped, so a task holding it
    /// takes the process down however it ends -- returning or unwinding.
    #[must_use = "the guard requests shutdown as soon as it is dropped"]
    pub const fn on_drop(self) -> TriggerOnDrop {
        TriggerOnDrop(self)
    }
}

/// Requests shutdown when dropped. See [`ShutdownTrigger::on_drop`].
#[derive(Debug)]
pub struct TriggerOnDrop(ShutdownTrigger);

impl Drop for TriggerOnDrop {
    fn drop(&mut self) {
        self.0.trigger();
    }
}

/// Observes a shutdown request.
#[derive(Debug, Clone)]
pub struct Shutdown(watch::Receiver<bool>);

impl Shutdown {
    /// Completes once shutdown has been requested, immediately if it already
    /// has been.
    ///
    /// Every trigger being dropped is not a request: it means nothing is left
    /// that could ask, so this never completes. A signal handler that failed
    /// to install must not stop the process.
    pub async fn requested(&self) {
        let mut receiver = self.0.clone();
        if receiver.wait_for(|requested| *requested).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// One unit of periodic work, such as a collection cycle.
pub trait Cycle {
    /// Runs the work once. It may be dropped at any await point.
    fn run(&mut self) -> impl Future<Output = ()>;
}

/// Runs `cycle` every `interval`, starting immediately, until shutdown is
/// requested. A cycle in progress at that moment is abandoned rather than
/// awaited.
pub async fn poll_until_shutdown(interval: Duration, shutdown: &Shutdown, cycle: &mut impl Cycle) {
    let mut ticker = tokio::time::interval(interval);
    // A cycle that overruns the interval must not queue up a backlog of
    // immediately-firing ticks.
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            biased;
            () = shutdown.requested() => return,
            _ = ticker.tick() => {}
        }
        tokio::select! {
            biased;
            () = shutdown.requested() => {
                info!("abandoning the collection cycle in progress for shutdown");
                return;
            }
            () = cycle.run() => {}
        }
    }
}

/// How a task ended when waited for with [`drain`].
#[derive(Debug)]
pub enum Drained<T> {
    /// It returned this value.
    Finished(T),
    /// It panicked or was already aborted.
    Failed(tokio::task::JoinError),
    /// It had not finished by the deadline and has been aborted.
    TimedOut,
}

/// Waits up to `deadline` for `task` to finish, and aborts it if it has not.
pub async fn drain<T>(mut task: JoinHandle<T>, deadline: Duration) -> Drained<T> {
    match tokio::time::timeout(deadline, &mut task).await {
        Ok(Ok(value)) => Drained::Finished(value),
        Ok(Err(error)) => Drained::Failed(error),
        Err(_) => {
            task.abort();
            Drained::TimedOut
        }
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
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;

    const INTERVAL: Duration = Duration::from_secs(300);

    /// Counts its runs. A hanging one never returns, like a sweep stuck on a
    /// slow GitHub.
    #[derive(Debug, Default)]
    struct Counting {
        runs: Arc<AtomicUsize>,
        hang: bool,
    }

    impl Cycle for Counting {
        async fn run(&mut self) {
            self.runs.fetch_add(1, Ordering::SeqCst);
            if self.hang {
                std::future::pending::<()>().await;
            }
        }
    }

    async fn settle() {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_cycle_in_progress_is_abandoned_on_shutdown() {
        let (trigger, shutdown) = channel();
        let runs = Arc::new(AtomicUsize::new(0));
        let mut cycle = Counting {
            runs: Arc::clone(&runs),
            hang: true,
        };
        let poll = tokio::spawn(async move {
            poll_until_shutdown(INTERVAL, &shutdown, &mut cycle).await;
        });
        settle().await;
        assert_eq!(
            runs.load(Ordering::SeqCst),
            1,
            "the first cycle starts at once"
        );

        trigger.trigger();
        tokio::time::timeout(Duration::from_secs(1), poll)
            .await
            .expect("shutdown must not wait for a cycle in progress to finish")
            .expect("the poll loop panicked");
    }

    #[tokio::test(start_paused = true)]
    async fn cycles_repeat_on_the_interval_until_shutdown() {
        let (trigger, shutdown) = channel();
        let runs = Arc::new(AtomicUsize::new(0));
        let mut cycle = Counting {
            runs: Arc::clone(&runs),
            hang: false,
        };
        let poll = tokio::spawn(async move {
            poll_until_shutdown(INTERVAL, &shutdown, &mut cycle).await;
        });
        settle().await;
        for _ in 0..3 {
            tokio::time::advance(INTERVAL).await;
            settle().await;
        }
        assert_eq!(
            runs.load(Ordering::SeqCst),
            4,
            "one at once, then one per interval"
        );

        trigger.trigger();
        tokio::time::timeout(Duration::from_secs(1), poll)
            .await
            .expect("an idle poll loop must stop on shutdown")
            .expect("the poll loop panicked");
        assert_eq!(runs.load(Ordering::SeqCst), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_requested_before_the_first_tick_runs_no_cycle() {
        let (trigger, shutdown) = channel();
        trigger.trigger();
        let runs = Arc::new(AtomicUsize::new(0));
        let mut cycle = Counting {
            runs: Arc::clone(&runs),
            hang: false,
        };
        poll_until_shutdown(INTERVAL, &shutdown, &mut cycle).await;
        assert_eq!(runs.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn every_clone_of_the_signal_sees_one_request() {
        let (trigger, shutdown) = channel();
        let other = shutdown.clone();
        trigger.clone().trigger();
        tokio::time::timeout(Duration::from_secs(1), async {
            shutdown.requested().await;
            other.requested().await;
        })
        .await
        .expect("a request made before waiting must still be seen");
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_every_trigger_is_not_a_shutdown_request() {
        let (trigger, shutdown) = channel();
        drop(trigger);
        assert!(
            tokio::time::timeout(Duration::from_secs(3600), shutdown.requested())
                .await
                .is_err(),
            "losing the signal handler must not stop the exporter"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_holding_the_guard_requests_shutdown_even_when_it_panics() {
        let (trigger, shutdown) = channel();
        let task = tokio::spawn(async move {
            let _guard = trigger.on_drop();
            panic!("the server fell over");
        });
        assert!(task.await.is_err(), "the task should have panicked");
        tokio::time::timeout(Duration::from_secs(1), shutdown.requested())
            .await
            .expect("a panicking task must still bring the rest of the process down");
    }

    #[tokio::test(start_paused = true)]
    async fn the_guard_does_not_request_shutdown_while_held() {
        let (trigger, shutdown) = channel();
        let guard = trigger.on_drop();
        assert!(
            tokio::time::timeout(Duration::from_secs(3600), shutdown.requested())
                .await
                .is_err()
        );
        drop(guard);
        tokio::time::timeout(Duration::from_secs(1), shutdown.requested())
            .await
            .expect("dropping the guard requests shutdown");
    }

    #[tokio::test(start_paused = true)]
    async fn drain_returns_what_a_finished_task_returned() {
        let task = tokio::spawn(async { 7 });
        match drain(task, Duration::from_secs(5)).await {
            Drained::Finished(value) => assert_eq!(value, 7),
            other => panic!("expected Finished, got {other:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn drain_aborts_a_task_that_misses_the_deadline() {
        struct SetOnDrop(Arc<AtomicBool>);
        impl Drop for SetOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let guard = SetOnDrop(Arc::clone(&dropped));
        let task = tokio::spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });
        assert!(matches!(
            drain(task, Duration::from_secs(5)).await,
            Drained::TimedOut
        ));
        settle().await;
        assert!(
            dropped.load(Ordering::SeqCst),
            "a task past its deadline must be aborted, not left running"
        );
    }
}
