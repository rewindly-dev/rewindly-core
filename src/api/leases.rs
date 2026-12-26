//! A pool owns a private SessionManager. Legacy port-based routes cannot
//! address these sessions. Only the proxy listener changes between borrowers.
use super::{handlers, ApiError, AppState, StartTestRequest};
use crate::{
    engine::DatabaseType,
    pk_cache::ExceptTableConfig,
    proxy,
    session::{CreateSessionParams, SessionManager},
};
use axum::{
    body::Bytes,
    extract::{Extension, Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use serde::Deserialize;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Notify},
    task::JoinHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const TTL: Duration = Duration::from_secs(60);
type Registry = Arc<Mutex<HashMap<String, Pool>>>;

pub(super) fn routes() -> Router<Arc<AppState>> {
    routes_with_registry(Registry::default())
}

fn routes_with_registry(registry: Registry) -> Router<Arc<AppState>> {
    Router::new()
        .route("/pools/{name}/acquire", post(acquire))
        .route("/pools/{name}/destroy", post(destroy))
        .route("/pools/{name}/{id}/{action}", post(operate))
        .layer(Extension(registry))
}

#[derive(Deserialize, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
struct Spec {
    size: u16,
    engine: String,
    upstream: String,
    database: String,
    user: String,
    password: String,
    #[serde(default)]
    search_path: Option<String>,
    #[serde(default)]
    except_tables: HashMap<String, ExceptTableConfig>,
    #[serde(default)]
    version: String,
}

impl Spec {
    fn validate(&self, db_type: DatabaseType) -> Result<(), ApiError> {
        let engine = match db_type {
            DatabaseType::MySQL => "mysql",
            DatabaseType::PostgreSQL => "postgres",
        };

        if self.size == 0
            || self.database.is_empty()
            || self.engine != engine
            || self.upstream.is_empty()
        {
            return Err(bad("Invalid pool size, database, upstream or engine"));
        }

        Ok(())
    }
}

struct Pool {
    spec: Spec,
    state: Arc<AppState>,
    slots: Vec<Arc<Mutex<Slot>>>,
    closing: bool,
    available: Arc<Notify>,
}

#[derive(Default)]
struct Slot {
    lease: Option<Lease>,
    failed: bool,
}

#[derive(PartialEq)]
enum Phase {
    Setup,
    Ready,
    Testing,
    Restoring,
}

struct Lease {
    token: Uuid,
    expires: Instant,
    phase: Phase,
    cancel: CancellationToken,
    task: JoinHandle<anyhow::Result<()>>,
}

impl Slot {
    async fn apply(
        &mut self,
        state: Arc<AppState>,
        id: u16,
        token: Uuid,
        action: &str,
        body: Bytes,
    ) -> Result<Response, ApiError> {
        let lease = self
            .lease
            .as_mut()
            .filter(|l| l.token == token && l.expires > Instant::now())
            .ok_or_else(stale)?;

        let mut response = StatusCode::NO_CONTENT.into_response();
        match action {
            "renew" => {}
            "discard" => self.finish(false).await?,
            "setup" if lease.phase == Phase::Setup => {
                handlers::setup_session(State(state), Path(id), Bytes::new()).await?;
                lease.phase = Phase::Ready;
            }
            "start" if lease.phase == Phase::Ready => {
                let test: StartTestRequest =
                    serde_json::from_slice(&body).map_err(|_| bad("Expected test name"))?;
                let _ = handlers::start_test(State(state), Path(id), Json(test)).await?;
                lease.phase = Phase::Testing;
            }
            "end" if lease.phase == Phase::Testing => {
                let result = handlers::end_test(State(state), Path(id)).await?;
                lease.phase = Phase::Restoring;
                response = result.into_response();
            }
            "release" if lease.phase == Phase::Restoring => self.finish(true).await?,
            _ => return Err(ApiError::conflict("Invalid worker lifecycle transition")),
        }

        Ok(response)
    }

    // Fail closed on cancellation, failed restoration or a dead client.
    // Only a completed drain after successful cleanup permits reuse.
    async fn finish(&mut self, clean: bool) -> Result<(), ApiError> {
        self.failed = true;
        let lease = self.lease.take().expect("validated lease");

        lease.cancel.cancel();
        lease
            .task
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            .map_err(|e| ApiError::internal(e.to_string()))?;

        self.failed = !clean;
        Ok(())
    }
}

fn bad(message: &str) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, message)
}

fn stale() -> ApiError {
    ApiError::precondition_failed("Missing or expired worker lease")
}

async fn acquire(
    State(app): State<Arc<AppState>>,
    Extension(reg): Extension<Registry>,
    Path(name): Path<String>,
    Json(spec): Json<Spec>,
) -> Result<Response, ApiError> {
    register_pool(&reg, &name, &app, &spec).await?;
    let (state, (id, slot, mut guard)) = reserve_worker(&reg, &name, &spec).await?;

    let (listener, port) = bind_worker_listener().await?;
    let database = format!("{}_{}", spec.database, id);
    let (upstream, phase) = prepare_worker_session(&state, id, &database, spec)?;
    let fresh = phase == Phase::Setup;

    let lease = start_worker_proxy(&state, id, listener, upstream, phase);
    let token = lease.token;
    let expiry = expire(slot, token, lease.cancel.clone(), lease.expires);
    guard.lease = Some(lease);
    drop(guard);
    tokio::spawn(expiry);

    Ok(Json(serde_json::json!({
        "id": id, "port": port, "token": token.to_string(),
        "database": database, "setup": fresh
    }))
    .into_response())
}

async fn bind_worker_listener() -> Result<(TcpListener, u16), ApiError> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let port = listener
        .local_addr()
        .map_err(|e| ApiError::internal(e.to_string()))?
        .port();
    Ok((listener, port))
}

fn prepare_worker_session(
    state: &AppState,
    id: u16,
    database: &str,
    spec: Spec,
) -> Result<(String, Phase), ApiError> {
    if state.sessions.get_state(&id.to_string()).is_some() {
        return Ok((spec.upstream, Phase::Ready));
    }

    state.sessions.create_session(CreateSessionParams {
        port: id,
        upstream: spec.upstream.clone(),
        database: database.to_owned(),
        user: spec.user,
        password: spec.password,
        search_path: spec.search_path,
        except_tables: handlers::normalize_except_tables(state, Some(spec.except_tables)),
        passthrough: false,
    })?;

    Ok((spec.upstream, Phase::Setup))
}

fn start_worker_proxy(
    state: &AppState,
    id: u16,
    listener: TcpListener,
    upstream: String,
    phase: Phase,
) -> Lease {
    let cancel = CancellationToken::new();
    let token = Uuid::new_v4();
    let task = tokio::spawn(proxy::serve_session(proxy::ProxyConfig {
        listener,
        upstream_addr: upstream,
        sessions: state.sessions.clone(),
        protocol: state.protocol.clone(),
        port: id,
        cancel_token: cancel.clone(),
    }));

    Lease {
        token,
        expires: Instant::now() + TTL,
        phase,
        cancel,
        task,
    }
}

async fn register_pool(
    reg: &Registry,
    name: &str,
    app: &AppState,
    spec: &Spec,
) -> Result<(), ApiError> {
    spec.validate(app.db_type)?;

    let mut pools = reg.lock().await;
    if pools.iter().any(|(key, p)| {
        key != name && p.spec.upstream == spec.upstream && p.spec.database == spec.database
    }) {
        return Err(bad("Database prefix already reserved by another pool"));
    }

    let pool = pools
        .entry(name.to_owned())
        .or_insert_with(|| Pool::new(app, spec));
    if &pool.spec != spec || pool.closing {
        return Err(bad("Pool configuration mismatch or closing pool"));
    }

    Ok(())
}

async fn reserve_worker(
    reg: &Registry,
    name: &str,
    spec: &Spec,
) -> Result<(Arc<AppState>, Reservation), ApiError> {
    // Wait inside the daemon so waiting clients do not continually repost
    // credentials and table configuration. Bound idle HTTP requests.
    let deadline = Instant::now() + Duration::from_secs(1);

    loop {
        let mut pools = reg.lock().await;
        let pool = pools
            .get_mut(name)
            .filter(|p| !p.closing && &p.spec == spec)
            .ok_or_else(stale)?;
        if let Some(reservation) = pool.reserve()? {
            return Ok((pool.state.clone(), reservation));
        }

        let notified = pool.available.clone().notified_owned();
        drop(pools);

        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            return Err(ApiError::conflict("All workers busy"));
        }
    }
}

type Reservation = (u16, Arc<Mutex<Slot>>, tokio::sync::OwnedMutexGuard<Slot>);

impl Pool {
    fn new(app: &AppState, spec: &Spec) -> Self {
        Self {
            state: Arc::new(AppState {
                sessions: Arc::new(SessionManager::new()),
                protocol: app.protocol.clone(),
                executor: app.executor.clone(),
                db_type: app.db_type,
            }),
            slots: Vec::new(),
            closing: false,
            available: Arc::default(),
            spec: spec.clone(),
        }
    }

    fn has_busy_slots(&self) -> bool {
        // A locked slot may be mid-handoff even if its lease has already been taken.
        self.slots.iter().any(|slot| match slot.try_lock() {
            Ok(slot) => slot.lease.is_some(),
            Err(_) => true,
        })
    }

    fn reserve(&mut self) -> Result<Option<Reservation>, ApiError> {
        let mut failed = 0;
        for id in 0..self.spec.size {
            if self.slots.len() == id as usize {
                self.slots.push(Default::default())
            }

            let slot = self.slots[id as usize].clone();
            let Ok(guard) = slot.clone().try_lock_owned() else {
                continue;
            };

            if guard.failed {
                failed += 1
            } else if guard.lease.is_none() {
                return Ok(Some((id, slot, guard)));
            }
        }

        if failed == self.spec.size {
            return Err(ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "All workers quarantined",
            ));
        }

        Ok(None)
    }
}

async fn expire(
    slot: Arc<Mutex<Slot>>,
    token: Uuid,
    cancel: CancellationToken,
    mut deadline: Instant,
) {
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep_until(deadline) => {}
        }

        let mut slot = slot.lock().await;
        let Some(lease) = slot.lease.as_ref().filter(|l| l.token == token) else {
            return;
        };

        deadline = lease.expires;
        if deadline <= Instant::now() {
            tracing::warn!("Worker lease expired; quarantining database");
            let _ = slot.finish(false).await;
            return;
        }
    }
}

struct PoolWorker {
    state: Arc<AppState>,
    slot: Arc<Mutex<Slot>>,
    available: Arc<Notify>,
}

async fn find_worker(reg: &Registry, name: &str, id: u16) -> Result<PoolWorker, ApiError> {
    let pools = reg.lock().await;
    let pool = pools.get(name).ok_or_else(stale)?;
    let slot = pool.slots.get(id as usize).ok_or_else(stale)?;

    Ok(PoolWorker {
        state: pool.state.clone(),
        slot: slot.clone(),
        available: pool.available.clone(),
    })
}

async fn operate(
    Extension(reg): Extension<Registry>,
    Path((name, id, action)): Path<(String, u16, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ApiError> {
    let token = headers
        .get("rewindly-lease")
        .and_then(|v| Uuid::try_parse_ascii(v.as_bytes()).ok())
        .ok_or_else(stale)?;

    let worker = find_worker(&reg, &name, id).await?;
    let mut slot = worker.slot.lock().await;
    let response = slot.apply(worker.state, id, token, &action, body).await?;

    // Expiry and renewals wait on this lock during baseline capture and cleanup.
    // Give the borrower a full idle interval before releasing the lock.
    if let Some(lease) = &mut slot.lease {
        lease.expires = Instant::now() + TTL;
    } else {
        drop(slot);
        worker.available.notify_one();
    }

    Ok(response)
}

// Called once by the suite owner after all borrowers exit.
async fn destroy(
    Extension(reg): Extension<Registry>,
    Path(name): Path<String>,
    Json(spec): Json<Spec>,
) -> Result<StatusCode, ApiError> {
    let Some(state) = begin_pool_shutdown(&reg, &name, &spec).await? else {
        return Ok(StatusCode::NO_CONTENT);
    };

    // Finish cleanup even if the caller disconnects after we mark the pool closing.
    tokio::spawn(finish_pool_shutdown(reg, name, state, spec.size))
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    Ok(StatusCode::NO_CONTENT)
}

async fn begin_pool_shutdown(
    reg: &Registry,
    name: &str,
    spec: &Spec,
) -> Result<Option<Arc<AppState>>, ApiError> {
    let mut pools = reg.lock().await;
    let Some(pool) = pools.get_mut(name) else {
        return Ok(None);
    };

    if &pool.spec != spec {
        return Err(bad("Pool configuration mismatch"));
    }
    if pool.closing || pool.has_busy_slots() {
        return Err(ApiError::conflict("Pool still in use"));
    }

    pool.closing = true;
    Ok(Some(pool.state.clone()))
}

async fn finish_pool_shutdown(reg: Registry, name: String, state: Arc<AppState>, size: u16) {
    for id in 0..size {
        release_worker_connection(&state, id).await;
    }

    reg.lock().await.remove(&name);
}

async fn release_worker_connection(state: &AppState, id: u16) {
    let Some(session) = state.sessions.remove(&id.to_string()) else {
        return;
    };

    let url = state.connection_url(&session);
    state
        .executor
        .release_connection(&url, session.search_path.as_deref())
        .await;
}

#[cfg(test)]
mod tests;
