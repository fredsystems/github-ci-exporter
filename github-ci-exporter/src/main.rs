//! Entry point: CLI parsing, tracing setup, and the poll loop.

use std::{collections::HashMap, path::PathBuf, time::Duration};

use clap::Parser;
use github_ci_exporter::{
    collector::{self, CycleOutcome, WorkflowCache},
    config::Config,
    flake::NixosClient,
    github::Client,
    lifecycle::{self, Cycle, Drained, Shutdown},
    metrics::{Metrics, Publisher},
    scheduler::{self, Engine, GitHubApi, SchedulerHandle, Store},
    server,
};
use tokio::{signal, task::JoinHandle};
use tracing::{error, info, warn};
use tracing_subscriber::{EnvFilter, fmt, prelude::*};

#[derive(Debug, Parser)]
#[command(name = "github-ci-exporter", version, about)]
struct Cli {
    /// Path to a TOML configuration file.
    #[arg(short, long, env = "GHCI_CONFIG")]
    config: Option<PathBuf>,

    /// Emit logs as JSON.
    #[arg(long, env = "GHCI_LOG_JSON")]
    log_json: bool,

    /// Validate configuration and credentials, then exit.
    #[arg(long)]
    check: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    let filter = EnvFilter::try_from_env("GHCI_LOG")
        .unwrap_or_else(|_| EnvFilter::new("github_ci_exporter=info,warn"));
    let registry = tracing_subscriber::registry().with(filter);
    if cli.log_json {
        registry.with(fmt::layer().json()).init();
    } else {
        registry.with(fmt::layer()).init();
    }

    let config = Config::load(cli.config.as_deref())?;
    let token = config.resolve_token()?;

    let cache_path = config.state_dir.join("etags.json");
    let client = Client::new(&token, &config.github_api_url, &config.github_graphql_url)?
        .with_cache_file(&cache_path);
    let nixos_client = NixosClient::new(&config.nixos_prometheus_url)?;

    if cli.check {
        if config.scheduler.is_enabled() {
            config.resolve_scheduler_tokens()?;
        }
        info!(
            orgs = ?config.orgs,
            interval = ?config.interval,
            listen = %config.listen,
            scheduler = config.scheduler.mode.as_str(),
            scheduler_jobs = config.scheduler.jobs.len(),
            "configuration valid"
        );
        return Ok(());
    }

    // Seeds the served set so `/metrics` answers before the first cycle
    // completes. Each cycle publishes a wholly new set in its place.
    let (metrics, prom_registry) = Metrics::new();
    let publisher = Publisher::new(metrics, prom_registry);

    // One signal stops everything: SIGTERM/SIGINT, or the server failing.
    let (trigger, shutdown) = lifecycle::channel();
    tokio::spawn({
        let trigger = trigger.clone();
        async move {
            termination_signal().await;
            info!("shutdown signal received");
            trigger.trigger();
        }
    });

    let (scheduler, scheduler_task) = start_scheduler(&config, &publisher, &shutdown)?.unzip();

    // The server runs beside the poll loop so metrics keep being served
    // while a slow collection cycle is in flight.
    let server = tokio::spawn({
        let listen = config.listen;
        let publisher = publisher.clone();
        let shutdown = shutdown.clone();
        async move {
            let result = server::serve(listen, publisher, scheduler, async move {
                shutdown.requested().await;
            })
            .await;
            // A server that failed to bind or died must take the process
            // down with it, not leave an exporter nobody can scrape.
            trigger.trigger();
            result
        }
    });

    let mut collection = Collection {
        client: &client,
        nixos_client: &nixos_client,
        config: &config,
        publisher: &publisher,
        cache: WorkflowCache::default(),
    };
    lifecycle::poll_until_shutdown(config.interval, &shutdown, &mut collection).await;

    let scheduler_stopped = async {
        if let Some(task) = scheduler_task {
            match lifecycle::drain(task, STOP_DEADLINE).await {
                Drained::Finished(()) => {}
                Drained::Failed(error) => error!(%error, "scheduler task failed"),
                Drained::TimedOut => warn!(
                    deadline = ?STOP_DEADLINE,
                    "scheduler tick still running at the deadline; abandoned it"
                ),
            }
        }
    };
    let server_stopped = async {
        match lifecycle::drain(server, STOP_DEADLINE).await {
            Drained::Finished(Ok(())) => info!("server stopped"),
            Drained::Finished(Err(error)) => error!(%error, "server failed"),
            Drained::Failed(error) => error!(%error, "server task failed"),
            Drained::TimedOut => warn!(
                deadline = ?STOP_DEADLINE,
                "requests still in flight at the deadline; closed them"
            ),
        }
    };
    tokio::join!(scheduler_stopped, server_stopped);

    if let Err(error) = client.persist_cache() {
        warn!(%error, "failed to persist etag cache on shutdown");
    }

    Ok(())
}

/// How long shutdown waits, concurrently, for in-flight HTTP requests and
/// for a scheduler tick in progress. Abandoning a tick is safe -- the engine
/// writes its intent before every request -- so this only spares a restart
/// from redoing a little work.
const STOP_DEADLINE: Duration = Duration::from_secs(5);

/// Completes on SIGINT or, on Unix, SIGTERM.
async fn termination_signal() {
    let ctrl_c = async {
        signal::ctrl_c().await.ok();
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) = signal::unix::signal(signal::unix::SignalKind::terminate()) {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}

/// One collection cycle, as the poll loop runs it.
struct Collection<'a> {
    client: &'a Client,
    nixos_client: &'a NixosClient,
    config: &'a Config,
    publisher: &'a Publisher,
    cache: WorkflowCache,
}

impl Cycle for Collection<'_> {
    async fn run(&mut self) {
        match collector::collect(
            self.client,
            self.nixos_client,
            self.config,
            self.publisher,
            &mut self.cache,
        )
        .await
        {
            Ok(CycleOutcome::Complete) => info!("collection cycle complete"),
            Ok(CycleOutcome::BypassedLowBudget) => {
                warn!("collection cycle bypassed to protect the API budget");
            }
            Err(error) => {
                error!(%error, "collection cycle failed");
                collector::record_failure(self.publisher);
            }
        }
    }
}

/// Starts the dispatch scheduler on its own task, if it is enabled.
///
/// Each owner gets its own client and token. The scheduler's clients are
/// separate from the collector's so the write-capable tokens are never used
/// for the collector's reads.
///
/// They do not get a budget of their own, though: GitHub's REST allowance is
/// per user, so every token belonging to one account -- these, the
/// collector's, and the operator's own `gh` -- draws on the same 5000/hour.
/// Each client tracks that shared figure from its own response headers, so
/// the reserve is best-effort: a client only learns what the others spent at
/// its next request.
fn start_scheduler(
    config: &Config,
    publisher: &Publisher,
    shutdown: &Shutdown,
) -> anyhow::Result<Option<(SchedulerHandle, JoinHandle<()>)>> {
    if !config.scheduler.is_enabled() {
        return Ok(None);
    }
    let mut clients = HashMap::new();
    for (owner, token) in config.resolve_scheduler_tokens()? {
        let client = Client::new(&token, &config.github_api_url, &config.github_graphql_url)?;
        clients.insert(owner, client);
    }
    let store = Store::load(&config.state_dir.join("scheduler.json"));
    let engine = Engine::new(config.scheduler.clone(), GitHubApi::new(clients), store);
    info!(
        mode = config.scheduler.mode.as_str(),
        jobs = config.scheduler.jobs.len(),
        "starting workflow scheduler"
    );
    Ok(Some(scheduler::spawn(
        engine,
        publisher.clone(),
        config.scheduler.tick,
        shutdown.clone(),
    )))
}
