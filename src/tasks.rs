use axum::response::IntoResponse;

use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{sleep, Duration};
use tokio::time::timeout;

#[derive(Clone)]
pub struct AppState {
    pub(crate) data: Arc<RwLock<String>>,
}

// 1. Spawn background task.

pub async fn spawn_task() -> impl IntoResponse {
    tracing::info!("Handler start");

    tokio::spawn(async {
        tracing::info!("Background task started");
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        tracing::info!("Background task finished");
    });

    "Task spawned"
}

// 2. RwLock - block reading while writing.

pub async fn write_handler(state: axum::extract::State<AppState>) -> impl IntoResponse {
    let mut guard = state.data.write().await;
    *guard = "updated by writer".into();
    sleep(Duration::from_secs(3)).await;

    "write done"
}

pub async fn read_handler(state: axum::extract::State<AppState>) -> impl IntoResponse {
    match timeout(Duration::from_secs(1), state.data.read()).await {
        Ok(guard) => format!("read: {}", guard),
        Err(_) => "ERROR: read timed out waiting for writer".into(),
    }
}
