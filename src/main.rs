use std::sync::Arc;
use tokio::sync::RwLock;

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

use crate::tasks::{AppState, deadlock, fixed, read_handler, spawn_task, write_handler};

pub mod tasks;

#[tokio::main]
async fn main() -> eyre::Result<()> {
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .with_env_filter("info")
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("setting tracing subscriber failed");
    let state = AppState {
        data: Arc::new(RwLock::new("initial".into())),
        lock_a: Arc::new(RwLock::new(0)),
        lock_b: Arc::new(RwLock::new(0)),
    };

    let app = Router::new()
        .route("/health", get(health_check))
        .route("/spawn_bg_task", get(spawn_task))
        .route("/write", get(write_handler))
        .route("/read", get(read_handler))
        .route("/deadlock", get(deadlock))
        .route("/deadlock_fix", get(fixed))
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


