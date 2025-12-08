use std::{collections::HashMap, sync::Arc};
use tokio::sync::{Mutex, RwLock, mpsc};

use axum::{
    Router,
    body::Body,
    http::{Request, Response, StatusCode},
    middleware::Next,
    response::IntoResponse,
    routing::get,
};
use tokio::net::TcpListener;
use tracing::{Level, info};
use tracing_subscriber::FmtSubscriber;

use crate::tasks::{AppState, Job, JobResult, deadlock, fixed, get_result, read_handler, spawn_task, start_job, write_handler};

pub mod tasks;

#[tokio::main]
async fn main() -> eyre::Result<()> {
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .with_env_filter("info")
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("setting tracing subscriber failed");

    let (tx, rx) = mpsc::channel::<Job>(100);

    let state = AppState {
        data: Arc::new(RwLock::new("initial".into())),
        lock_a: Arc::new(RwLock::new(0)),
        lock_b: Arc::new(RwLock::new(0)),
        counter: Arc::new(RwLock::new(0)),
        tx,
        results: Arc::new(RwLock::new(HashMap::new())),
    };
    start_worker_pool(100, rx, &state.results);

    let app = Router::new()
        .route("/health", get(health_check))
        .route("/spawn_bg_task", get(spawn_task))
        .route("/write", get(write_handler))
        .route("/read", get(read_handler))
        .route("/deadlock", get(deadlock))
        .route("/deadlock_fix", get(fixed))
        .route("/start_job", get(start_job))     // Task 4
        .route("/job/:id", get(get_result)) 
        .with_state(state)
        .fallback(fallback)
        .layer(axum::middleware::from_fn(tracing_middleware));

    let addr = format!("{}:{}", "0.0.0.0", 8080);
    let listener = TcpListener::bind(&addr).await?;
    info!("Starting server at http://{}", addr);

    axum::serve(listener, app).await?;

    Ok(())
}

async fn health_check() -> &'static str {
    "200 - OK"
}

async fn fallback() -> impl IntoResponse {
    (StatusCode::NOT_FOUND, "404 - Not Found")
}

async fn tracing_middleware(req: Request<Body>, next: Next) -> Response<Body> {
    info!(method = %req.method(), path = %req.uri(), "Incoming request");

    let res = next.run(req).await;

    match res.status() {
        status => info!(status = %status, "Response status"),
    }

    res
}


fn start_worker_pool(
    workers: usize,
    rx: mpsc::Receiver<Job>,
    results: &Arc<RwLock<HashMap<u64, JobResult>>>
) {
    let shared_rx = Arc::new(Mutex::new(rx));

    for id in 0..workers {
        let rx = Arc::clone(&shared_rx);
        let results = Arc::clone(&results);

        tokio::spawn(async move {
            loop {
                let job = {
                    let mut guard = rx.lock().await;
                    guard.recv().await
                };

                let Some(job) = job else {
                    tracing::info!("worker {id} exiting");
                    return;
                };

                tracing::info!("Worker {id} got job {}", job.id);

                tokio::time::sleep(std::time::Duration::from_secs(2)).await;

                let result = JobResult {
                    job_id: job.id,
                    output: format!("processed: {}", job.payload),
                };

                results.write().await.insert(job.id, result);

                tracing::info!("Worker {id} finished job {}", job.id);
            }
        });
    }
}