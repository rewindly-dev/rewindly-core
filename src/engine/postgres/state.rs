use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};

use crate::engine::{CloseTarget, ConnectionState, PreparedModification};

/// Maximum number of portals to track per connection.
/// When exceeded, oldest portals are evicted to prevent memory growth
/// from clients that create unique portal names without Close messages.
const MAX_PORTALS: usize = 1000;

/// A pending Parse request, used for error recovery.
#[derive(Debug)]
struct PendingParse {
    /// Statement name
    stmt_name: String,
    /// Previous statement to restore when Parse fails.
    previous: Option<PreparedModification>,
}

/// PostgreSQL connection state for tracking prepared statements.
///
/// PostgreSQL's extended query protocol allows pipelining: the client
/// may send Parse + Bind + Execute before receiving ParseComplete.
/// Therefore, we register statements immediately on Parse request,
/// and only use the pending queue for error cleanup.
#[derive(Debug, Default)]
pub struct PostgresConnectionState {
    /// Queue of pending Parse requests for error recovery.
    pending_parse: VecDeque<PendingParse>,

    /// Registered statements that can modify tracked tables.
    prepared_statements: HashMap<String, PreparedModification>,

    /// Portal mappings: portal_name -> statement_name
    portals: HashMap<String, String>,

    /// Portal insertion order for LRU eviction
    portal_order: VecDeque<String>,
}

impl PostgresConnectionState {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ConnectionState for PostgresConnectionState {
    fn on_prepare(&mut self, stmt_name: String, table: Option<String>) {
        self.on_prepare_with_restore(stmt_name, table, false, false);
    }

    fn on_prepare_with_restore(
        &mut self,
        stmt_name: String,
        table: Option<String>,
        requires_restore: bool,
        restore_all_dependents: bool,
    ) {
        // PostgreSQL: update mapping immediately to handle pipelining.
        // Save old mapping in case this Parse fails and we need to restore.
        let previous = if let Some(table) = table {
            self.prepared_statements.insert(
                stmt_name.clone(),
                PreparedModification {
                    table,
                    requires_restore,
                    restore_all_dependents,
                },
            )
        } else {
            self.prepared_statements.remove(&stmt_name)
        };
        self.pending_parse.push_back(PendingParse {
            stmt_name,
            previous,
        });
    }

    fn on_bind(&mut self, portal_name: &str, stmt_name: &str) {
        if self.prepared_statements.contains_key(stmt_name) {
            self.portals
                .insert(portal_name.to_owned(), stmt_name.to_owned());
            self.portal_order.push_back(portal_name.to_owned());
        } else {
            // Portals only matter for statements that can modify tracked tables.
            // Removing a reused portal also prevents a non-modifying Bind from
            // retaining an older modifying statement mapping.
            self.portals.remove(portal_name);
            return;
        }

        // Evict oldest portals if we exceed the limit
        // portal_order may contain duplicates/stale entries, so keep evicting
        // until portals.len() is under limit
        while self.portals.len() > MAX_PORTALS {
            if let Some(old_portal) = self.portal_order.pop_front() {
                self.portals.remove(&old_portal);
            } else {
                break;
            }
        }

        // Also cap portal_order size to prevent unbounded growth from stale entries
        while self.portal_order.len() > MAX_PORTALS * 2 {
            self.portal_order.pop_front();
        }
    }

    fn on_prepare_ok(&mut self, _stmt_id: Option<String>) {
        // ParseComplete: just pop from the pending queue (new mapping is confirmed)
        self.pending_parse.pop_front();
    }

    fn on_prepare_error(&mut self) {
        if let Some(pending) = self.pending_parse.pop_front() {
            if let Some(previous) = pending.previous {
                self.prepared_statements.insert(pending.stmt_name, previous);
            } else {
                self.prepared_statements.remove(&pending.stmt_name);
            }
        }
    }

    fn lookup_execute_modification(&self, id: &str) -> Option<Cow<'_, PreparedModification>> {
        let statement = self.portals.get(id)?;
        self.prepared_statements.get(statement).map(Cow::Borrowed)
    }

    fn lookup_execute_table(&self, id: &str) -> Option<String> {
        self.lookup_execute_modification(id)
            .map(|entry| entry.table.clone())
    }

    fn lookup_execute_requires_restore(&self, id: &str) -> bool {
        self.lookup_execute_modification(id)
            .is_some_and(|entry| entry.requires_restore)
    }

    fn lookup_execute_restore_all_dependents(&self, id: &str) -> bool {
        self.lookup_execute_modification(id)
            .is_some_and(|entry| entry.restore_all_dependents)
    }

    fn close(&mut self, target: CloseTarget) {
        match target {
            CloseTarget::Statement(id) => {
                // Remove statement and any portals pointing to it
                let removed_portals: Vec<String> = self
                    .portals
                    .iter()
                    .filter(|(_, stmt)| *stmt == &id)
                    .map(|(portal, _)| portal.clone())
                    .collect();
                for portal in &removed_portals {
                    self.portals.remove(portal);
                }
                // Note: portal_order is not cleaned (approximate LRU)
                self.prepared_statements.remove(&id);
            }
            CloseTarget::Portal(id) => {
                self.portals.remove(&id);
                // Note: portal_order is not cleaned (approximate LRU)
                // Stale entries are harmless - they just get skipped during eviction
            }
        }
    }

    fn has_pending_prepares(&self) -> bool {
        !self.pending_parse.is_empty()
    }

    fn has_modifying_statements(&self) -> bool {
        !self.prepared_statements.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pipeline_flow() {
        let mut state = PostgresConnectionState::new();

        // Parse request - registered immediately
        state.on_prepare("stmt1".to_string(), Some("users".to_string()));
        assert!(state.has_pending_prepares());

        // Bind (before ParseComplete arrives!)
        state.on_bind("portal1", "stmt1");

        // Execute (still before ParseComplete!)
        assert_eq!(
            state.lookup_execute_table("portal1"),
            Some("users".to_string())
        );

        // ParseComplete finally arrives
        state.on_prepare_ok(None);
        assert!(!state.has_pending_prepares());

        // Execute still works
        assert_eq!(
            state.lookup_execute_table("portal1"),
            Some("users".to_string())
        );
    }

    #[test]
    fn test_prepare_error() {
        let mut state = PostgresConnectionState::new();

        // Parse request
        state.on_prepare("stmt1".to_string(), Some("users".to_string()));
        assert!(state.has_pending_prepares());

        // Registered immediately
        assert_eq!(
            state
                .prepared_statements
                .get("stmt1")
                .map(|entry| entry.table.as_str()),
            Some("users")
        );

        // Error response - should remove
        state.on_prepare_error();
        assert!(!state.has_pending_prepares());
        assert!(!state.prepared_statements.contains_key("stmt1"));
    }

    #[test]
    fn test_unnamed_portal() {
        let mut state = PostgresConnectionState::new();

        // Unnamed statement
        state.on_prepare(String::new(), Some("users".to_string()));
        state.on_prepare_ok(None);

        // Unnamed portal bound to unnamed statement
        state.on_bind("", "");

        // Execute with empty portal name
        assert_eq!(state.lookup_execute_table(""), Some("users".to_string()));
    }

    #[test]
    fn test_non_modifying_bind_is_not_tracked_and_clears_reused_portal() {
        let mut state = PostgresConnectionState::new();

        state.on_prepare(String::new(), Some("users".to_string()));
        state.on_prepare_ok(None);
        state.on_bind("", "");
        assert_eq!(state.lookup_execute_table(""), Some("users".to_string()));
        let portal_order_len = state.portal_order.len();

        state.on_prepare(String::new(), None);
        state.on_bind("", "");

        assert!(state.portals.is_empty());
        assert_eq!(state.portal_order.len(), portal_order_len);
        assert_eq!(state.lookup_execute_table(""), None);
    }

    #[test]
    fn test_prepared_restore_flag_follows_portal() {
        let mut state = PostgresConnectionState::new();
        state.on_prepare_with_restore(
            "update_user".to_string(),
            Some("users".to_string()),
            true,
            false,
        );
        state.on_bind("portal", "update_user");

        assert_eq!(
            state.lookup_execute_table("portal"),
            Some("users".to_string())
        );
        assert!(state.lookup_execute_requires_restore("portal"));
    }

    #[test]
    fn test_prepared_dependent_restore_flag_follows_portal() {
        let mut state = PostgresConnectionState::new();
        state.on_prepare_with_restore(
            "truncate_users".to_string(),
            Some("users".to_string()),
            true,
            true,
        );
        state.on_bind("portal", "truncate_users");

        assert!(state.lookup_execute_restore_all_dependents("portal"));
    }

    #[test]
    fn test_close_statement() {
        let mut state = PostgresConnectionState::new();

        state.on_prepare("stmt1".to_string(), Some("users".to_string()));
        assert!(state.has_modifying_statements());
        state.on_prepare_ok(None);
        state.on_bind("portal1", "stmt1");

        // Close statement
        state.close(CloseTarget::Statement("stmt1".to_string()));
        assert!(!state.has_modifying_statements());

        // Statement and portal should be gone
        assert_eq!(state.lookup_execute_table("portal1"), None);
        assert_eq!(state.lookup_execute_table("stmt1"), None);
    }

    #[test]
    fn test_close_portal() {
        let mut state = PostgresConnectionState::new();

        state.on_prepare("stmt1".to_string(), Some("users".to_string()));
        state.on_prepare_ok(None);
        state.on_bind("portal1", "stmt1");

        // Close portal only
        state.close(CloseTarget::Portal("portal1".to_string()));

        // Portal gone; Execute cannot address a statement directly.
        assert_eq!(state.lookup_execute_table("portal1"), None);
        assert_eq!(state.lookup_execute_table("stmt1"), None);
    }

    #[test]
    fn test_reuse_statement_name_error_restores_old() {
        let mut state = PostgresConnectionState::new();

        // First prepare succeeds
        state.on_prepare("stmt1".to_string(), Some("users".to_string()));
        state.on_prepare_ok(None);
        assert_eq!(
            state
                .prepared_statements
                .get("stmt1")
                .map(|entry| entry.table.as_str()),
            Some("users")
        );

        // Reuse same name with different table
        state.on_prepare("stmt1".to_string(), Some("orders".to_string()));
        // Temporarily overwrites
        assert_eq!(
            state
                .prepared_statements
                .get("stmt1")
                .map(|entry| entry.table.as_str()),
            Some("orders")
        );

        // Parse fails - should restore old mapping
        state.on_prepare_error();
        assert_eq!(
            state
                .prepared_statements
                .get("stmt1")
                .map(|entry| entry.table.as_str()),
            Some("users")
        );

        // Execute still tracks original table
        state.on_bind("p1", "stmt1");
        assert_eq!(state.lookup_execute_table("p1"), Some("users".to_string()));
    }

    #[test]
    fn test_reuse_statement_name_success() {
        let mut state = PostgresConnectionState::new();

        // First prepare
        state.on_prepare("stmt1".to_string(), Some("users".to_string()));
        state.on_prepare_ok(None);

        // Reuse same name with different table (succeeds)
        state.on_prepare("stmt1".to_string(), Some("orders".to_string()));
        state.on_prepare_ok(None);

        // New mapping is active
        assert_eq!(
            state
                .prepared_statements
                .get("stmt1")
                .map(|entry| entry.table.as_str()),
            Some("orders")
        );
    }

    #[test]
    fn test_portal_order_tracking() {
        let mut state = PostgresConnectionState::new();

        state.on_prepare("stmt1".to_string(), Some("users".to_string()));
        state.on_prepare_ok(None);

        // Bind multiple portals
        state.on_bind("p1", "stmt1");
        state.on_bind("p2", "stmt1");
        state.on_bind("p3", "stmt1");

        assert_eq!(state.portals.len(), 3);
        assert_eq!(state.portal_order.len(), 3);

        // Re-binding same portal doesn't add to order again
        state.on_bind("p1", "stmt1");
        assert_eq!(state.portals.len(), 3);
        // But it does add to portal_order (approximate LRU)
        assert_eq!(state.portal_order.len(), 4);
    }

    #[test]
    fn test_portal_eviction_boundary() {
        let mut state = PostgresConnectionState::new();

        // Prepare two statements for different tables
        state.on_prepare("stmt_users".to_string(), Some("users".to_string()));
        state.on_prepare_ok(None);
        state.on_prepare("stmt_orders".to_string(), Some("orders".to_string()));
        state.on_prepare_ok(None);

        // Create MAX_PORTALS portals for stmt_users
        for i in 0..MAX_PORTALS {
            let portal = format!("old_p{}", i);
            state.on_bind(&portal, "stmt_users");
        }
        assert_eq!(state.portals.len(), MAX_PORTALS);

        // Create one more portal for stmt_orders - should evict oldest
        state.on_bind("new_portal", "stmt_orders");

        // Should still be at MAX_PORTALS (one evicted, one added)
        assert!(state.portals.len() <= MAX_PORTALS);

        // The new portal should work correctly
        assert_eq!(
            state.lookup_execute_table("new_portal"),
            Some("orders".to_string())
        );

        // Some old portals should still work (not all evicted)
        // The last few should still be there
        let last_portal = format!("old_p{}", MAX_PORTALS - 1);
        assert_eq!(
            state.lookup_execute_table(&last_portal),
            Some("users".to_string())
        );
    }

    #[test]
    fn test_pipeline_with_reuse_error() {
        let mut state = PostgresConnectionState::new();

        // First prepare succeeds
        state.on_prepare("stmt1".to_string(), Some("users".to_string()));
        state.on_prepare_ok(None);
        state.on_bind("p1", "stmt1");

        // Execute before reuse - should work
        assert_eq!(state.lookup_execute_table("p1"), Some("users".to_string()));

        // Pipeline: Parse (reuse) + Bind + Execute sent before ParseComplete
        state.on_prepare("stmt1".to_string(), Some("orders".to_string()));
        state.on_bind("p2", "stmt1");

        // Execute with new portal (before ParseComplete) - sees new mapping
        assert_eq!(state.lookup_execute_table("p2"), Some("orders".to_string()));

        // Parse fails - should restore old mapping
        state.on_prepare_error();

        // Old portal should now see restored "users" mapping
        assert_eq!(state.lookup_execute_table("p1"), Some("users".to_string()));

        // New portal also sees restored mapping (bound to stmt1)
        assert_eq!(state.lookup_execute_table("p2"), Some("users".to_string()));
    }

    #[test]
    fn test_non_modifying_prepare_not_tracked() {
        let mut state = PostgresConnectionState::new();

        // SELECT doesn't modify tables, so table is None
        state.on_prepare("stmt1".to_string(), None);
        assert!(!state.has_modifying_statements());
        assert!(state.has_pending_prepares());

        // Bind and execute before ParseComplete (pipelining)
        state.on_bind("p1", "stmt1");

        // Execute should NOT find any table (SELECT doesn't dirty tables)
        assert_eq!(state.lookup_execute_table("p1"), None);

        // ParseComplete
        state.on_prepare_ok(None);
        assert!(!state.has_pending_prepares());
    }

    #[test]
    fn replacing_modifying_statement_with_select_still_needs_backend_result() {
        let mut state = PostgresConnectionState::new();

        state.on_prepare("stmt1".to_string(), Some("users".to_string()));
        state.on_prepare_ok(None);
        assert!(state.has_modifying_statements());

        state.on_prepare("stmt1".to_string(), None);

        assert!(!state.has_modifying_statements());
        assert!(state.has_pending_prepares());

        state.on_prepare_error();
        assert!(state.has_modifying_statements());
        assert!(!state.has_pending_prepares());
    }

    #[test]
    fn test_interleaved_select_then_insert() {
        let mut state = PostgresConnectionState::new();

        // Pipeline: Parse SELECT, then Parse INSERT
        state.on_prepare("s1".to_string(), None); // SELECT
        state.on_prepare("s2".to_string(), Some("users".to_string())); // INSERT INTO users
        assert_eq!(state.pending_parse.len(), 2);

        // Bind both
        state.on_bind("p1", "s1");
        state.on_bind("p2", "s2");

        // Execute before ParseComplete - s1 should not track, s2 should
        assert_eq!(state.lookup_execute_table("p1"), None);
        assert_eq!(state.lookup_execute_table("p2"), Some("users".to_string()));

        // Both ParseComplete arrive
        state.on_prepare_ok(None); // for s1
        state.on_prepare_ok(None); // for s2
        assert!(!state.has_pending_prepares());

        // Same results after ParseComplete
        assert_eq!(state.lookup_execute_table("p1"), None);
        assert_eq!(state.lookup_execute_table("p2"), Some("users".to_string()));
    }

    #[test]
    fn test_interleaved_insert_then_select() {
        let mut state = PostgresConnectionState::new();

        // Pipeline: Parse INSERT, then Parse SELECT
        state.on_prepare("s1".to_string(), Some("orders".to_string())); // INSERT INTO orders
        state.on_prepare("s2".to_string(), None); // SELECT

        // Bind both
        state.on_bind("p1", "s1");
        state.on_bind("p2", "s2");

        // Both ParseComplete
        state.on_prepare_ok(None);
        state.on_prepare_ok(None);

        // s1 was INSERT, should track orders table
        assert_eq!(state.lookup_execute_table("p1"), Some("orders".to_string()));
        // s2 was SELECT, should NOT track table
        assert_eq!(state.lookup_execute_table("p2"), None);
    }

    #[test]
    fn test_parse_error_after_untracked_prepare() {
        let mut state = PostgresConnectionState::new();

        // Pipeline: Parse SELECT, then Parse INSERT (which will fail)
        state.on_prepare("s1".to_string(), None); // SELECT
        state.on_prepare("s2".to_string(), Some("users".to_string())); // INSERT

        // First ParseComplete OK (for SELECT)
        state.on_prepare_ok(None);

        // Second response ERROR (for INSERT)
        state.on_prepare_error();
        assert!(!state.has_pending_prepares());

        // s1 was SELECT, nothing registered
        assert!(!state.prepared_statements.contains_key("s1"));
        // INSERT failed, nothing registered
        assert!(!state.prepared_statements.contains_key("s2"));
    }

    #[test]
    fn test_reuse_modifying_name_with_select() {
        let mut state = PostgresConnectionState::new();

        // First: INSERT statement
        state.on_prepare("stmt".to_string(), Some("users".to_string()));
        state.on_prepare_ok(None);
        assert_eq!(
            state
                .prepared_statements
                .get("stmt")
                .map(|entry| entry.table.as_str()),
            Some("users")
        );

        // Reuse same name for SELECT (non-modifying)
        state.on_prepare("stmt".to_string(), None);
        // Should have removed the mapping
        assert!(!state.prepared_statements.contains_key("stmt"));

        // ParseComplete
        state.on_prepare_ok(None);

        // Still no mapping (SELECT doesn't track)
        assert!(!state.prepared_statements.contains_key("stmt"));
    }

    #[test]
    fn test_reuse_modifying_name_with_select_error_restores() {
        let mut state = PostgresConnectionState::new();

        // First: INSERT statement
        state.on_prepare("stmt".to_string(), Some("users".to_string()));
        state.on_prepare_ok(None);
        assert_eq!(
            state
                .prepared_statements
                .get("stmt")
                .map(|entry| entry.table.as_str()),
            Some("users")
        );

        // Try to reuse with SELECT (fails)
        state.on_prepare("stmt".to_string(), None);
        // Temporarily removed
        assert!(!state.prepared_statements.contains_key("stmt"));

        // Error - should restore old INSERT mapping
        state.on_prepare_error();
        assert_eq!(
            state
                .prepared_statements
                .get("stmt")
                .map(|entry| entry.table.as_str()),
            Some("users")
        );
    }
}
