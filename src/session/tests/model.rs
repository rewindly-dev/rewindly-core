//! Explore two independent sessions at SessionManager call boundaries.
//! A failed cleanup leaves its snapshot pending until a successful retry.
use super::*;
use stateright::{Checker, Model, Property};

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Phase {
    Ready,
    Testing,
    Dirty,
    PendingCleanup,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
    Start,
    Write,
    WriteAfterEnd,
    End,
    Succeed,
}

use Operation::*;
use Phase::*;

struct Isolation;

const KEYS: [&str; 2] = ["5100", "5101"];

impl Model for Isolation {
    type State = Option<[Phase; 2]>;
    type Action = (usize, Operation);

    fn init_states(&self) -> Vec<Self::State> {
        vec![Some([Ready; 2])]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        let Some(phases) = state else { return };
        for (id, phase) in phases.iter().enumerate() {
            actions.extend([(id, Start), (id, Write), (id, End)]);
            if *phase == PendingCleanup {
                actions.extend([(id, WriteAfterEnd), (id, Succeed)]);
            }
        }
    }

    fn next_state(&self, state: &Self::State, (id, op): Self::Action) -> Option<Self::State> {
        let mut expected = (*state)?;
        let manager = SessionManager::new();
        for (key, phase) in KEYS.into_iter().zip(expected) {
            phase.setup(&manager, key);
        }

        let (next, accepted) = expected[id].transition(op);
        expected[id] = next;
        let valid = apply(&manager, KEYS[id], op) == accepted
            && KEYS
                .into_iter()
                .zip(expected)
                .all(|(key, phase)| phase.matches(&manager, key));
        Some(valid.then_some(expected))
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("cleanup and restore metadata stay session-local", |_, s| {
                s.is_some()
            }),
            Property::sometimes("one session can retry while the other is dirty", |_, s| {
                *s == Some([PendingCleanup, Dirty])
            }),
        ]
    }
}

impl Phase {
    fn transition(self, op: Operation) -> (Self, bool) {
        match (self, op) {
            (Ready, Start) => (Testing, true),
            (Testing, Write) => (Dirty, true),
            (Testing, End) | (PendingCleanup, Succeed) => (Ready, true),
            (Dirty | PendingCleanup, End) => (PendingCleanup, true),
            (_, Write) | (PendingCleanup, WriteAfterEnd) => (self, true),
            _ => (self, false),
        }
    }

    fn setup(self, manager: &SessionManager, key: &str) {
        create_test_session(manager, key.parse().unwrap());
        manager.on_connected(key).unwrap();
        let prefix: &[Operation] = match self {
            Ready => &[],
            Testing => &[Start],
            Dirty => &[Start, Write],
            PendingCleanup => &[Start, Write, End],
        };
        for &operation in prefix {
            assert!(apply(manager, key, operation));
        }
    }

    fn matches(self, manager: &SessionManager, key: &str) -> bool {
        let info = manager.get_session_info(key).unwrap();
        let state = match self {
            Dirty | Testing => SessionState::Testing,
            PendingCleanup | Ready => SessionState::Connected,
        };
        let dirty = matches!(self, Dirty | PendingCleanup);
        let tables = if dirty { vec![key] } else { vec![] };
        info.state == state
            && info.touched_tables == tables
            && info.restore_tables == tables
            && info.restore_all_dependents == dirty
    }
}

fn apply(manager: &SessionManager, key: &str, op: Operation) -> bool {
    match op {
        Start => manager.start_test(key, key.into()).is_ok(),
        Write | WriteAfterEnd => {
            // Reusing the dirty table would hide a late write in the existing sets.
            let table = if op == WriteAfterEnd {
                "late_write"
            } else {
                key
            };
            manager.record_modification(key, table, true, true);
            true
        }
        End => {
            let snapshot = manager.get_session_info(key).unwrap();
            manager.end_test(key).is_ok_and(|(ordinary, cached)| {
                cached.is_empty() && ordinary == snapshot.touched_tables
            })
        }
        Succeed => {
            manager.cleanup_succeeded(key);
            true
        }
    }
}

#[test]
fn check_session_isolation() {
    let checker = Isolation.checker().spawn_bfs().join();
    eprintln!(
        "{} generated, {} unique",
        checker.state_count(),
        checker.unique_state_count()
    );
    checker.assert_properties();
}
