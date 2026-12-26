use super::*;
use crate::api::tests::lease_test_state;
use crate::session::SessionState;
use axum::body::{to_bytes, Body};
use axum::http::Request;
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tower::ServiceExt;

async fn registry_with_slot(slot: Arc<Mutex<Slot>>) -> Registry {
    let reg = Registry::default();
    let spec = serde_json::from_value(json!({
        "size":1, "engine":"mysql", "database":"demo", "upstream":"localhost:3306",
        "user":"test", "password":""
    }))
    .unwrap();

    register_pool(&reg, "demo", &lease_test_state(Duration::ZERO), &spec)
        .await
        .unwrap_or_else(|_| panic!("invalid test pool"));

    reg.lock().await.get_mut("demo").unwrap().slots.push(slot);
    reg
}

#[tokio::test]
async fn shutdown_rejects_a_locked_slot_even_before_the_lease_is_installed() {
    let slot = Arc::new(Mutex::new(Slot::default()));
    let reg = registry_with_slot(slot.clone()).await;
    let spec = reg.lock().await["demo"].spec.clone();

    let reservation = slot.lock().await;
    let close = begin_pool_shutdown(&reg, "demo", &spec);
    let result = tokio::time::timeout(Duration::from_secs(1), close)
        .await
        .expect("shutdown waited for the slot lock");
    assert!(result.is_err());

    drop(reservation);
    assert!(matches!(
        begin_pool_shutdown(&reg, "demo", &spec).await,
        Ok(Some(_))
    ));
    assert!(begin_pool_shutdown(&reg, "demo", &spec).await.is_err());
}

#[tokio::test]
async fn expiry_drains_the_listener_and_quarantines_the_slot() {
    let token = Uuid::new_v4();
    let cancel = CancellationToken::new();
    let stopped = cancel.clone();
    let expires = Instant::now();
    let slot = Arc::new(Mutex::new(Slot {
        lease: Some(Lease {
            token,
            expires,
            cancel: cancel.clone(),
            phase: Phase::Testing,
            task: tokio::spawn(async move {
                stopped.cancelled().await;
                Ok(())
            }),
        }),
        failed: false,
    }));
    tokio::time::timeout(
        Duration::from_secs(5),
        expire(slot.clone(), token, cancel.clone(), expires),
    )
    .await
    .expect("expired lease did not drain");
    let slot = slot.lock().await;
    assert!(cancel.is_cancelled() && slot.failed && slot.lease.is_none());
}

struct TestPool {
    router: Router,
    registry: Registry,
    upstream: TcpListener,
}

impl TestPool {
    async fn new(delay: Duration) -> Self {
        let registry = Registry::default();
        let router = routes_with_registry(registry.clone()).with_state(lease_test_state(delay));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self {
            router,
            registry,
            upstream,
        }
    }

    async fn post(&self, path: &str, token: &str, body: Value, status: StatusCode) -> Value {
        let request = Request::post(format!("/pools/demo/{path}"))
            .header("content-type", "application/json")
            .header("rewindly-lease", token)
            .body(Body::from(body.to_string()))
            .unwrap();

        let response = self.router.clone().oneshot(request).await.unwrap();
        let actual = response.status();
        let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        assert_eq!(actual, status, "{path}: {bytes:?}");

        if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        }
    }

    async fn acquire(&self) -> Value {
        let spec = json!({
            "size":1, "engine":"mysql", "database":"demo",
            "upstream":self.upstream.local_addr().unwrap().to_string(),
            "user":"test", "password":"", "except_tables":{"posts":{"cached":true}}
        });
        let lease = self.post("acquire", "", spec, StatusCode::OK).await;
        assert_eq!(lease["id"], 0);
        assert_eq!(lease["database"], "demo_0");
        lease
    }

    async fn action(&self, lease: &Value, action: &str, status: StatusCode) -> Value {
        self.post(
            &format!("0/{action}"),
            lease["token"].as_str().unwrap(),
            json!({"name":"write"}),
            status,
        )
        .await
    }

    async fn state(&self) -> Arc<AppState> {
        self.registry.lock().await["demo"].state.clone()
    }

    async fn connect(&self, lease: &Value) -> (TcpStream, TcpStream) {
        let port = u16::try_from(lease["port"].as_u64().unwrap()).unwrap();
        let client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        // Accepting upstream proves the proxy has registered the new connection.
        let (server, _) = tokio::time::timeout(Duration::from_secs(5), self.upstream.accept())
            .await
            .unwrap()
            .unwrap();
        (client, server)
    }

    async fn release(&self, lease: &Value) {
        let release = self.action(lease, "release", StatusCode::NO_CONTENT);
        tokio::time::timeout(Duration::from_secs(5), release)
            .await
            .expect("released lease did not drain");
    }

    async fn handoff(&self, first: &Value) -> Value {
        // Poll the second acquire before releasing the only slot.
        let waiting = self.acquire();
        tokio::pin!(waiting);
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("acquired a slot still held by the first borrower"),
            _ = std::future::ready(()) => {}
        }

        self.run_test(first).await;

        assert_eq!(
            self.state().await.sessions.get_state("0"),
            Some(SessionState::Pending)
        );
        waiting.await
    }

    async fn run_test(&self, lease: &Value) {
        self.action(lease, "start", StatusCode::NO_CONTENT).await;
        self.state()
            .await
            .sessions
            .record_modification("0", "`posts`", true, false);
        let end = self.action(lease, "end", StatusCode::OK).await;
        assert_eq!(
            end,
            json!({"restore_tables":["`posts`"],"restore_all_dependents":false})
        );
        self.release(lease).await;
    }
}

#[tokio::test(start_paused = true)]
async fn slow_lease_operations_get_a_full_ttl_after_success() {
    let pool = TestPool::new(TTL + Duration::from_secs(1)).await;
    let lease = pool.acquire().await;
    let state = pool.state().await;
    state.sessions.on_connected("0").unwrap();
    pool.action(&lease, "setup", StatusCode::NO_CONTENT).await;
    tokio::time::advance(TTL - Duration::from_secs(1)).await;
    pool.action(&lease, "start", StatusCode::NO_CONTENT).await;
    state.sessions.touch_table("0", "`posts`".into());
    pool.action(&lease, "end", StatusCode::OK).await;
    tokio::time::advance(TTL - Duration::from_secs(1)).await;
    state.sessions.on_disconnected("0");
    pool.release(&lease).await;
}

#[tokio::test]
async fn lease_reuse_requires_a_new_connection_and_preserves_the_baseline() {
    let pool = TestPool::new(Duration::ZERO).await;
    let first = pool.acquire().await;
    assert_eq!(first["setup"], true);
    let _first_connection = pool.connect(&first).await;
    pool.action(&first, "setup", StatusCode::NO_CONTENT).await;

    let state = pool.state().await;
    let baseline = state
        .sessions
        .get_session_info("0")
        .unwrap()
        .pk_cache
        .unwrap();
    assert!(baseline.contains_key("`posts`"));

    let next = pool.handoff(&first).await;
    assert_eq!(next["setup"], false);
    let reused = state
        .sessions
        .get_session_info("0")
        .unwrap()
        .pk_cache
        .unwrap();
    assert!(Arc::ptr_eq(&baseline, &reused));
    assert_ne!(first["token"], next["token"]);

    pool.action(&first, "renew", StatusCode::PRECONDITION_FAILED)
        .await;
    let error = pool
        .action(&next, "start", StatusCode::PRECONDITION_FAILED)
        .await;
    assert_eq!(error["error"], "No DB connection established for 0");

    let _next_connection = pool.connect(&next).await;
    pool.run_test(&next).await;
}

mod model;
