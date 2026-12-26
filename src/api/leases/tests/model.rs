//! Explore handoff at slot-lock boundaries. Each edge reconstructs one slot
//! and runs the real handler. Successful setup/start/end are collapsed into
//! entering Restoring, where a borrower can finally release the slot.
use super::*;
use stateright::{Checker, Model, Property};
use tokio::runtime::Builder;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Worker {
    Held(u8, u64), // token and seconds remaining
    Free(u8),      // last owner
    Quarantined,
    Violation,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Action {
    Tick,
    Reserve,
    Request(u8, &'static str),
    Timer(u8),
}

use Action::*;
use Worker::*;

struct Handoff;
const LIFE: u64 = TTL.as_secs();

impl Model for Handoff {
    type State = Worker;
    type Action = Action;

    fn init_states(&self) -> Vec<Worker> {
        vec![Held(1, LIFE)]
    }

    fn actions(&self, state: &Worker, actions: &mut Vec<Action>) {
        if *state == Violation {
            return;
        }
        actions.push(Reserve);
        if matches!(state, Held(_, 1..)) {
            actions.push(Tick);
        }
        let issued = match state {
            Held(id, _) | Free(id) => *id,
            _ => 2,
        };
        for token in 1..=issued {
            actions.push(Timer(token));
            for request in ["renew", "release", "discard"] {
                actions.push(Request(token, request));
            }
        }
    }

    fn next_state(&self, state: &Worker, action: Action) -> Option<Worker> {
        if let (Held(owner, remaining), Tick) = (*state, action) {
            // Only distinguish full, almost expired and exactly expired.
            return Some(Held(owner, u64::from(remaining > 1)));
        }
        let expected = state.expected(action);
        let runtime = Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let actual = runtime.block_on(state.exercise(action));
        Some(if actual == expected {
            actual
        } else {
            Violation
        })
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("handoff respects ownership and expiry", |_, s| {
                *s != Violation
            }),
            Property::sometimes("second borrower can release", |_, s| *s == Free(2)),
            Property::sometimes("quarantine is reachable", |_, s| *s == Quarantined),
        ]
    }
}

impl Worker {
    fn expected(self, action: Action) -> Self {
        match (self, action) {
            (Free(1), Reserve) => Held(2, LIFE),
            (Held(owner, 0), Timer(token)) if owner == token => Quarantined,
            (Held(owner, 1..), Request(token, request)) if owner == token => match request {
                "renew" => Held(owner, LIFE),
                "release" => Free(owner),
                "discard" => Quarantined,
                _ => unreachable!(),
            },
            _ => self,
        }
    }

    async fn exercise(self, action: Action) -> Self {
        let now = Instant::now();
        let slot = Arc::new(Mutex::new(self.slot()));
        let reg = registry_with_slot(slot.clone()).await;
        match action {
            Reserve => return self.reserve(reg.lock().await.get_mut("demo").unwrap()),
            Request(token, request) => {
                let valid = matches!(self, Held(owner, 1..) if owner == token);
                if accepted(reg, token, request).await != valid {
                    return Violation;
                }
            }
            Timer(token) => {
                // Only a current timer woken before the renewed deadline should sleep again.
                let timer = expire(slot.clone(), uuid(token), CancellationToken::new(), now);
                let sleeping = tokio::time::timeout(Duration::from_millis(1), timer)
                    .await
                    .is_err();
                if sleeping != matches!(self, Held(owner, 1..) if owner == token) {
                    return Violation;
                }
            }
            Tick => unreachable!(),
        }
        let guard = slot.lock().await;
        self.observe(&guard, now)
    }

    fn reserve(self, pool: &mut Pool) -> Self {
        match pool.reserve() {
            Ok(Some(_)) if self == Free(1) => Held(2, LIFE),
            Ok(Some(_)) if self == Free(2) => self, // stop after two leases
            Ok(None) if matches!(self, Held(..)) => self,
            Err(_) if self == Quarantined => self,
            _ => Violation,
        }
    }

    fn slot(self) -> Slot {
        let Held(owner, remaining) = self else {
            return Slot {
                failed: self == Quarantined,
                lease: None,
            };
        };
        let cancel = CancellationToken::new();
        let stopped = cancel.clone();
        let lease = Lease {
            token: uuid(owner),
            expires: Instant::now() + Duration::from_secs(remaining),
            phase: Phase::Restoring,
            cancel,
            task: tokio::spawn(async move {
                stopped.cancelled().await;
                Ok(())
            }),
        };
        Slot {
            lease: Some(lease),
            failed: false,
        }
    }

    fn observe(self, slot: &Slot, now: Instant) -> Self {
        match (&slot.lease, slot.failed, self) {
            (None, true, _) => Quarantined,
            (None, false, Held(owner, _) | Free(owner)) => Free(owner),
            (Some(l), false, Held(owner, _))
                if l.token == uuid(owner) && l.phase == Phase::Restoring =>
            {
                Held(owner, l.expires.saturating_duration_since(now).as_secs())
            }
            _ => Violation,
        }
    }
}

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

async fn accepted(reg: Registry, token: u8, request: &str) -> bool {
    let mut headers = HeaderMap::new();
    headers.insert("rewindly-lease", uuid(token).to_string().parse().unwrap());
    let result = operate(
        Extension(reg),
        Path(("demo".into(), 0, request.into())),
        headers,
        Bytes::new(),
    )
    .await;
    result.is_ok()
}

fn uuid(token: u8) -> Uuid {
    Uuid::from_u128(token.into())
}

#[test]
fn check_lease_handoff() {
    // A spinning expiry loop can prevent Tokio's paused clock from advancing.
    // Bound the whole search even when a single transition never returns.
    let (done, result) = std::sync::mpsc::channel();
    let search = std::thread::spawn(move || {
        let checker = Handoff.checker().spawn_bfs().join();
        let _ = done.send(checker);
    });
    let checker = result
        .recv_timeout(Duration::from_secs(10))
        .expect("lease handoff search did not finish within 10 seconds");
    search.join().unwrap();
    eprintln!(
        "{} generated, {} unique",
        checker.state_count(),
        checker.unique_state_count()
    );
    checker.assert_properties();
}
