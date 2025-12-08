use axum::response::IntoResponse;

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{RwLock, mpsc};
use tokio::time::{sleep, Duration};
use tokio::time::timeout;
use axum::extract::{Path, State};

#[derive(Clone)]
pub struct AppState {
    // Task 1–2 state
    pub data: Arc<RwLock<String>>,

    // Task 3 state (deadlock)
    pub lock_a: Arc<RwLock<u64>>,
    pub lock_b: Arc<RwLock<u64>>,

    // Task 4 - for job id gen
    pub counter: Arc<RwLock<u64>>,
    pub tx: mpsc::Sender<Job>,
    pub results: Arc<RwLock<HashMap<u64, JobResult>>>,
}

#[derive(Debug, Clone)]
pub struct Job {
    pub id: u64,
    pub payload: String,
}

#[derive(Debug, Clone)]
pub struct JobResult {
    pub job_id: u64,
    pub output: String,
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

pub async fn deadlock(State(state): State<AppState>) -> impl IntoResponse {
    let s1 = state.clone();
    let s2 = state.clone();

    let t1 = tokio::spawn(async move {
        let mut a = s1.lock_a.write().await;
        println!("Task1: acquired lock_a");
        sleep(Duration::from_millis(100)).await;

        println!("Task1: waiting for lock_b...");
        let mut b = s1.lock_b.write().await;
        *a += 1;
        *b += 1;
    });

    let t2 = tokio::spawn(async move {
        let mut b = s2.lock_b.write().await;
        println!("Task2: acquired lock_b");
        sleep(Duration::from_millis(100)).await;

        println!("Task2: waiting for lock_a...");
        let mut a = s2.lock_a.write().await;
        *a += 10;
        *b += 10;
    });

    let _ = tokio::join!(t1, t2);

    "Deadlock triggered"
}

pub async fn fixed(State(state): State<AppState>) -> impl IntoResponse {
    let s1 = state.clone();
    let s2 = state.clone();

    let t1 = tokio::spawn(async move {
        let mut a = s1.lock_a.write().await;
        tracing::info!("Task1: acquired lock_a");
        tokio::time::sleep(Duration::from_millis(100)).await;

        tracing::info!("Task1: waiting for lock_b...");
        let mut b = s1.lock_b.write().await;
        *a += 1;
        *b += 1;
    });

    let t2 = tokio::spawn(async move {
        let mut a = s2.lock_a.write().await;
        tracing::info!("Task2: acquired lock_a");
        tokio::time::sleep(Duration::from_millis(100)).await;

        tracing::info!("Task2: waiting for lock_b...");
        let mut b = s2.lock_b.write().await;
        *a += 10;
        *b += 10;
    });

    let _ = tokio::join!(t1, t2);

    "fixed"
}

pub async fn start_job(
    State(state): State<AppState>
) -> impl IntoResponse {

    let job = Job {
        id: rand::random::<u64>(),
        payload: "heavy calc".into(),
    };

    let id = job.id;
    state.tx.send(job).await.unwrap();

    format!("job {id} queued")
}

pub async fn get_result(
    Path(id): Path<u64>,
    State(state): State<AppState>
) -> impl IntoResponse {

    let results = state.results.read().await;

    if let Some(result) = results.get(&id) {
        return format!("completed: {}", result.output);
    }

    "processing…".to_string()
}