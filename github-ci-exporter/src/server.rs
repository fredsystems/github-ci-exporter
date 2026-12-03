//! The exporter's HTTP endpoints: `/metrics`, `/repos.json`, `/health`, and,
//! when the scheduler is enabled, `/scheduler.json` and
//! `POST /scheduler/fire/{job}/{owner}/{repo}`.

use axum::{
    Router,
    extract::{Path, State},
    http::{StatusCode, header},
    response::IntoResponse,
    routing::{get, post},
};
use tracing::{error, info};

use crate::{
    metrics::Publisher,
    scheduler::{SchedulerHandle, engine::FireError, service::FireRejection, state::TaskKey},
};

#[derive(Debug, Clone)]
struct AppState {
    publisher: Publisher,
    scheduler: Option<SchedulerHandle>,
    /// Whether the fire endpoint may dispatch -- see [`FireAccess`].
    fire: FireAccess,
}

/// Whether `POST /scheduler/fire/...` is served.
///
/// The endpoint makes the exporter dispatch workflows with its write tokens
/// and carries no credential of its own, so it is only served on a loopback
/// listener, where reaching it already means being on the host. On any other
/// address it answers `403`, whatever the scheduler mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FireAccess {
    Allowed,
    Refused,
}

impl FireAccess {
    #[must_use]
    pub const fn for_listener(listen: std::net::SocketAddr) -> Self {
        if listen.ip().is_loopback() {
            Self::Allowed
        } else {
            Self::Refused
        }
    }
}

/// Builds the exporter's HTTP router without the scheduler endpoints.
pub fn router(publisher: Publisher) -> Router {
    router_with_scheduler(publisher, None, FireAccess::Refused)
}

/// Builds the exporter's HTTP router. The scheduler endpoints answer `503`
/// when `scheduler` is `None`.
pub fn router_with_scheduler(
    publisher: Publisher,
    scheduler: Option<SchedulerHandle>,
    fire: FireAccess,
) -> Router {
    Router::new()
        .route("/metrics", get(metrics_handler))
        .route("/repos.json", get(repos_handler))
        .route("/scheduler.json", get(scheduler_handler))
        .route("/scheduler/fire/{job}/{owner}/{repo}", post(fire_handler))
        .route("/health", get(health_handler))
        .route("/", get(index_handler))
        .with_state(AppState {
            publisher,
            scheduler,
            fire,
        })
}

const JSON: (header::HeaderName, &str) = (header::CONTENT_TYPE, "application/json; charset=utf-8");

fn json_message(
    status: StatusCode,
    message: &str,
) -> (StatusCode, [(header::HeaderName, &'static str); 1], String) {
    (
        status,
        [JSON],
        serde_json::json!({ "message": message }).to_string(),
    )
}

async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
        )],
        state.publisher.render(),
    )
}

/// Serves the repository index as JSON.
///
/// A whole-snapshot endpoint rather than a `?q=` search endpoint. The consumer
/// is a type-ahead box, so a search endpoint would mean a request per
/// keystroke to filter a list that fits in a few kilobytes -- strictly more
/// latency and more failure modes than shipping it once and matching locally.
/// Clients fetch this on load and filter in memory.
///
/// `axum::Json` is deliberately not used: it would require enabling axum's
/// `json` feature for a response this handler can build with the
/// already-present `serde_json` and one header, matching `metrics_handler`.
async fn repos_handler(State(state): State<AppState>) -> impl IntoResponse {
    let index = state.publisher.repo_index();
    // `as_ref` rather than `&index`: serde only implements `Serialize` for
    // `Arc<T>` behind its `rc` feature, and enabling that repo-wide to avoid
    // one deref would be the wrong trade.
    match serde_json::to_string(index.as_ref()) {
        Ok(body) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/json; charset=utf-8"),
                // The index only changes once per collection cycle, but a
                // stale jump list is more confusing than a cheap revalidation
                // on a LAN, so caching is left to the client's reload.
                (header::CACHE_CONTROL, "no-cache"),
            ],
            body,
        ),
        Err(error) => {
            // Unreachable for these types, but the policy is no panics in
            // production: a broken index must not take the whole server down,
            // and `/metrics` in particular must keep answering.
            error!(%error, "failed to serialise repository index");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                [
                    (header::CONTENT_TYPE, "application/json; charset=utf-8"),
                    (header::CACHE_CONTROL, "no-cache"),
                ],
                String::from(r#"{"error":"failed to serialise repository index"}"#),
            )
        }
    }
}

/// Serves the scheduler's latest snapshot: every task, its validation, what
/// it is doing, and how its last occurrence went.
async fn scheduler_handler(State(state): State<AppState>) -> impl IntoResponse {
    let Some(scheduler) = state.scheduler else {
        return json_message(StatusCode::SERVICE_UNAVAILABLE, "scheduler is off");
    };
    let Some(snapshot) = scheduler.snapshot() else {
        return json_message(
            StatusCode::SERVICE_UNAVAILABLE,
            "scheduler has not completed a tick yet",
        );
    };
    match serde_json::to_string(snapshot.as_ref()) {
        Ok(body) => (StatusCode::OK, [JSON], body),
        Err(error) => {
            error!(%error, "failed to serialise scheduler snapshot");
            json_message(
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to serialise snapshot",
            )
        }
    }
}

/// Fires one task now, dispatching for real even in dry run.
///
/// Refused on a non-loopback listener -- see [`FireAccess`].
async fn fire_handler(
    State(state): State<AppState>,
    Path((job, owner, repo)): Path<(String, String, String)>,
) -> impl IntoResponse {
    let Some(scheduler) = state.scheduler else {
        return json_message(StatusCode::SERVICE_UNAVAILABLE, "scheduler is off");
    };
    if state.fire == FireAccess::Refused {
        return json_message(
            StatusCode::FORBIDDEN,
            "the fire endpoint is only served on a loopback listener",
        );
    }
    let key = TaskKey::new(&job, &format!("{owner}/{repo}"));
    match scheduler.fire(key).await {
        Ok(()) => {
            info!(job, owner, repo, "manual fire accepted");
            json_message(StatusCode::ACCEPTED, "queued")
        }
        Err(rejection) => {
            let status = match rejection {
                FireRejection::Engine(FireError::UnknownTask) => StatusCode::NOT_FOUND,
                FireRejection::Engine(FireError::NotValid(_)) => StatusCode::UNPROCESSABLE_ENTITY,
                FireRejection::Engine(FireError::Busy) => StatusCode::CONFLICT,
                FireRejection::Timeout | FireRejection::Stopped => StatusCode::SERVICE_UNAVAILABLE,
            };
            json_message(status, &rejection.to_string())
        }
    }
}

/// Liveness only. Readiness is expressed through
/// `github_exporter_scrape_success`, because an exporter that is up but
/// failing to collect must still serve metrics saying so.
async fn health_handler() -> impl IntoResponse {
    "ok"
}

async fn index_handler() -> impl IntoResponse {
    axum::response::Html(
        "<html><head><title>github-ci-exporter</title></head>\
         <body><h1>github-ci-exporter</h1>\
         <p><a href=\"/metrics\">/metrics</a></p>\
         <p><a href=\"/repos.json\">/repos.json</a></p>\
         <p><a href=\"/scheduler.json\">/scheduler.json</a></p></body></html>",
    )
}

/// Serves the exporter until `shutdown` resolves.
///
/// # Errors
/// Returns an error if the listener cannot bind or the server fails.
pub async fn serve(
    listen: std::net::SocketAddr,
    publisher: Publisher,
    scheduler: Option<SchedulerHandle>,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(listen).await?;
    info!(%listen, "serving metrics");
    axum::serve(
        listener,
        router_with_scheduler(publisher, scheduler, FireAccess::for_listener(listen)),
    )
    .with_graceful_shutdown(shutdown)
    .await?;
    Ok(())
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    reason = "panicking is how a test reports failure"
)]
mod tests {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use tower::ServiceExt as _;

    use super::*;
    use crate::{
        metrics::Metrics,
        model::{RepoIndex, RepoIndexEntry},
    };

    #[tokio::test]
    async fn metrics_endpoint_serves_openmetrics() {
        let (metrics, registry) = Metrics::new();
        metrics.scrape_success.set(1);
        let app = router(Publisher::new(metrics, registry));

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        assert!(
            content_type.contains("openmetrics-text"),
            "got {content_type}"
        );

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("github_exporter_scrape_success 1"));
    }

    #[tokio::test]
    async fn repos_endpoint_serves_the_published_index() {
        let (metrics, registry) = Metrics::new();
        let publisher = Publisher::new(metrics, registry);
        publisher.publish_repo_index(RepoIndex {
            generated_at: Some(jiff::Timestamp::now()),
            repos: vec![
                RepoIndexEntry {
                    owner: "fredsystems".to_owned(),
                    name: "nixos".to_owned(),
                    description: Some("the fleet".to_owned()),
                    archived: false,
                    pushed_at: None,
                },
                RepoIndexEntry {
                    owner: "fredclausen".to_owned(),
                    name: "old-thing".to_owned(),
                    description: None,
                    archived: true,
                    pushed_at: None,
                },
            ],
        });

        let response = router(publisher)
            .oneshot(
                Request::builder()
                    .uri("/repos.json")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        assert!(
            content_type.contains("application/json"),
            "got {content_type}"
        );

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let parsed: serde_json::Value = serde_json::from_slice(&body).expect("valid json");

        let repos = parsed["repos"].as_array().expect("repos array");
        assert_eq!(repos.len(), 2);
        assert_eq!(repos[0]["owner"], "fredsystems");
        assert_eq!(repos[0]["description"], "the fleet");
        assert_eq!(repos[1]["archived"], true);
        // A description-less repository omits the key rather than sending
        // `null`, so the client has exactly one absent-check to write.
        assert!(
            repos[1].get("description").is_none(),
            "an absent description must not serialise as null"
        );
        assert!(parsed["generated_at"].is_string());
    }

    #[tokio::test]
    async fn repos_endpoint_is_valid_before_the_first_sweep() {
        // Nginx proxies this, and the page fetches it on load; an exporter
        // that has just restarted must answer with a parseable empty index
        // rather than a 404 or a half-written body.
        let (metrics, registry) = Metrics::new();

        let response = router(Publisher::new(metrics, registry))
            .oneshot(
                Request::builder()
                    .uri("/repos.json")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let parsed: serde_json::Value = serde_json::from_slice(&body).expect("valid json");

        assert_eq!(parsed["repos"], serde_json::json!([]));
        assert!(parsed["generated_at"].is_null());
    }

    #[tokio::test]
    async fn health_endpoint_responds() {
        let (metrics, registry) = Metrics::new();
        let app = router(Publisher::new(metrics, registry));

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
    }

    /// A GitHub that is always briefly unreachable, so every task stays
    /// `pending`: enough to exercise the endpoints' plumbing without
    /// re-testing the engine.
    ///
    /// `slow` makes each repository lookup take that long, and so each pass
    /// over a pending task.
    #[derive(Debug, Default)]
    struct Unreachable {
        slow: std::time::Duration,
    }

    #[allow(
        clippy::unused_async_trait_impl,
        reason = "the fake answers synchronously; the trait is async for the real client"
    )]
    impl crate::scheduler::api::SchedulerApi for Unreachable {
        async fn repo_info(
            &self,
            _: &str,
        ) -> Result<crate::scheduler::api::RepoInfo, crate::scheduler::api::ApiError> {
            tokio::time::sleep(self.slow).await;
            Err(crate::scheduler::api::ApiError::Transient(
                "down".to_owned(),
            ))
        }
        async fn workflow_info(
            &self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<Option<crate::scheduler::api::WorkflowInfo>, crate::scheduler::api::ApiError>
        {
            Err(crate::scheduler::api::ApiError::Transient(
                "down".to_owned(),
            ))
        }
        async fn recent_runs(
            &self,
            _: &str,
            _: &str,
        ) -> Result<Vec<crate::scheduler::api::RunInfo>, crate::scheduler::api::ApiError> {
            Ok(Vec::new())
        }
        async fn run(
            &self,
            _: &str,
            _: u64,
        ) -> Result<crate::scheduler::api::RunInfo, crate::scheduler::api::ApiError> {
            Err(crate::scheduler::api::ApiError::Transient(
                "down".to_owned(),
            ))
        }
        async fn failure_is_infrastructure(
            &self,
            _: &str,
            _: u64,
        ) -> Result<bool, crate::scheduler::api::ApiError> {
            Ok(false)
        }
        async fn dispatch(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &std::collections::BTreeMap<String, String>,
        ) -> crate::scheduler::api::DispatchOutcome {
            crate::scheduler::api::DispatchOutcome::Ambiguous("down".to_owned())
        }
        async fn rerun_failed_jobs(
            &self,
            _: &str,
            _: u64,
        ) -> Result<(), crate::scheduler::api::ApiError> {
            Ok(())
        }
        async fn cancel(&self, _: &str, _: u64) -> Result<(), crate::scheduler::api::ApiError> {
            Ok(())
        }
        async fn open_pulls(
            &self,
            _: &str,
        ) -> Result<crate::scheduler::api::OpenPulls, crate::scheduler::api::ApiError> {
            Ok(crate::scheduler::api::OpenPulls::default())
        }
    }

    async fn scheduler_app() -> Router {
        scheduler_app_with(FireAccess::Allowed).await
    }

    fn scheduler_engine(api: Unreachable) -> crate::scheduler::Engine<Unreachable> {
        let config = crate::scheduler::SchedulerConfig {
            mode: crate::scheduler::Mode::DryRun,
            token_files: std::collections::BTreeMap::from([(
                "fredsystems".to_owned(),
                std::path::PathBuf::from("/t"),
            )]),
            jobs: vec![crate::scheduler::JobConfig {
                name: "weekly".to_owned(),
                repos: vec!["fredsystems/nixos".to_owned()],
                exclude: Vec::new(),
                workflow: "update-flakes.yaml".to_owned(),
                cron: "0 5 * * 0".to_owned(),
                inputs: std::collections::BTreeMap::new(),
                git_ref: None,
                after: Vec::new(),
                max_wait: None,
                settle_pr_prefix: "update-".to_owned(),
                adopt_scheduled_runs: false,
            }],
            ..crate::scheduler::SchedulerConfig::default()
        };
        crate::scheduler::Engine::new(config, api, crate::scheduler::Store::in_memory())
    }

    async fn scheduler_app_with(fire: FireAccess) -> Router {
        let (metrics, registry) = Metrics::new();
        let publisher = Publisher::new(metrics, registry);
        // The trigger is dropped, so this scheduler never shuts down.
        let (_, shutdown) = crate::lifecycle::channel();
        let (handle, _task) = crate::scheduler::spawn(
            scheduler_engine(Unreachable::default()),
            publisher.clone(),
            std::time::Duration::from_secs(3600),
            shutdown,
        );
        // The first tick runs immediately; wait for its snapshot.
        for _ in 0..200 {
            if handle.snapshot().is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(handle.snapshot().is_some(), "first tick never completed");
        router_with_scheduler(publisher, Some(handle), fire)
    }

    #[tokio::test]
    async fn the_scheduler_stops_on_shutdown_while_the_server_still_holds_its_handle() {
        let (metrics, registry) = Metrics::new();
        let publisher = Publisher::new(metrics, registry);
        let (trigger, shutdown) = crate::lifecycle::channel();
        let (handle, task) = crate::scheduler::spawn(
            scheduler_engine(Unreachable::default()),
            publisher,
            std::time::Duration::from_secs(3600),
            shutdown,
        );
        for _ in 0..200 {
            if handle.snapshot().is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(handle.snapshot().is_some(), "first tick never completed");

        trigger.trigger();
        tokio::time::timeout(std::time::Duration::from_secs(5), task)
            .await
            .expect("the scheduler must not wait out its hour-long tick interval")
            .expect("the scheduler task panicked");
        drop(handle);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_abandons_task_validation_in_progress() {
        let (metrics, registry) = Metrics::new();
        let publisher = Publisher::new(metrics, registry);
        let (trigger, shutdown) = crate::lifecycle::channel();
        // Validation is a repository lookup per task, one after another; on
        // a restart that is every task, and can run for most of a minute.
        let (handle, task) = crate::scheduler::spawn(
            scheduler_engine(Unreachable {
                slow: std::time::Duration::from_secs(3600),
            }),
            publisher,
            std::time::Duration::from_secs(60),
            shutdown,
        );
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert!(
            handle.snapshot().is_none(),
            "the first pass should still be validating"
        );

        trigger.trigger();
        tokio::time::timeout(std::time::Duration::from_secs(1), task)
            .await
            .expect("read-only validation must not hold up shutdown")
            .expect("the scheduler task panicked");
    }

    #[tokio::test(start_paused = true)]
    async fn a_fire_request_is_answered_even_when_every_pass_overruns_the_tick() {
        let (metrics, registry) = Metrics::new();
        let publisher = Publisher::new(metrics, registry);
        let (_trigger, shutdown) = crate::lifecycle::channel();
        // Each pass takes twice the tick, so the ticker is overdue -- ready --
        // every time the loop comes back to wait.
        let (handle, _task) = crate::scheduler::spawn(
            scheduler_engine(Unreachable {
                slow: std::time::Duration::from_secs(2),
            }),
            publisher,
            std::time::Duration::from_secs(1),
            shutdown,
        );

        let answer = handle
            .fire(crate::scheduler::state::TaskKey::new(
                "weekly",
                "fredsystems/nixos",
            ))
            .await;
        assert!(
            !matches!(
                answer,
                Err(crate::scheduler::service::FireRejection::Timeout)
            ),
            "a queued fire request must be read between passes, not starved by the ticker"
        );
    }

    async fn send(app: Router, method: &str, uri: &str) -> (StatusCode, serde_json::Value) {
        let response = app
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, serde_json::from_slice(&body).expect("json body"))
    }

    #[tokio::test]
    async fn scheduler_endpoints_answer_503_when_it_is_off() {
        let (metrics, registry) = Metrics::new();
        let app = router(Publisher::new(metrics, registry));
        let (status, _) = send(app.clone(), "GET", "/scheduler.json").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let (status, _) = send(app, "POST", "/scheduler/fire/weekly/fredsystems/nixos").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn scheduler_json_lists_every_task() {
        let (status, body) = send(scheduler_app().await, "GET", "/scheduler.json").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["mode"], "dry-run");
        assert_eq!(body["tasks"][0]["job"], "weekly");
        assert_eq!(body["tasks"][0]["repo"], "nixos");
        assert_eq!(body["tasks"][0]["validation"]["status"], "pending");
    }

    #[tokio::test]
    async fn firing_maps_engine_refusals_to_http_statuses() {
        let app = scheduler_app().await;
        let (status, _) = send(
            app.clone(),
            "POST",
            "/scheduler/fire/nope/fredsystems/nixos",
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, body) = send(app, "POST", "/scheduler/fire/weekly/fredsystems/nixos").await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(
            body["message"]
                .as_str()
                .is_some_and(|m| m.contains("pending")),
            "{body}"
        );
    }

    #[tokio::test]
    async fn firing_is_refused_on_a_non_loopback_listener() {
        let app = scheduler_app_with(FireAccess::Refused).await;
        let (status, _) = send(app, "POST", "/scheduler/fire/weekly/fredsystems/nixos").await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }

    #[test]
    fn only_a_loopback_listener_may_fire() {
        for (listen, expected) in [
            ("127.0.0.1:9418", FireAccess::Allowed),
            ("[::1]:9418", FireAccess::Allowed),
            ("0.0.0.0:9418", FireAccess::Refused),
            ("192.168.31.20:9418", FireAccess::Refused),
        ] {
            assert_eq!(
                FireAccess::for_listener(listen.parse().expect("address")),
                expected,
                "{listen}"
            );
        }
    }

    #[tokio::test]
    async fn scheduler_metrics_are_served_alongside_the_rest() {
        let (metrics, registry) = Metrics::new();
        let publisher = Publisher::new(metrics, registry);
        let snapshot = crate::scheduler::engine::Snapshot {
            mode: "dry-run",
            generated_at: jiff::Timestamp::UNIX_EPOCH,
            last_tick: None,
            max_in_flight_per_owner: 5,
            in_flight: std::collections::BTreeMap::new(),
            tasks: Vec::new(),
        };
        publisher.publish_scheduler(crate::scheduler::metrics::render(&snapshot));
        let rendered = publisher.render();
        assert!(rendered.contains(r#"github_scheduler_mode{mode="dry-run"} 1"#));
        assert_eq!(rendered.matches("# EOF").count(), 1);
    }
}
