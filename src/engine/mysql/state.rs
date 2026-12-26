use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};

use crate::engine::{CloseTarget, ConnectionState, PreparedModification};

/// MySQL connection state for tracking prepared statements.
///
/// MySQL's binary protocol assigns stmt_id in the server response,
/// so we queue pending prepares and register them when we receive
/// COM_STMT_PREPARE_OK with the stmt_id.
#[derive(Debug, Default)]
pub struct MySqlConnectionState {
    /// Pending prepares in response order. A read-only prepare has no modification.
    pending_prepares: VecDeque<Option<PreparedModification>>,

    /// Modifying statements keyed by their server-assigned statement IDs.
    prepared_statements: HashMap<u32, PreparedModification>,
}

impl MySqlConnectionState {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ConnectionState for MySqlConnectionState {
    fn on_prepare(&mut self, stmt_name: String, table: Option<String>) {
        self.on_prepare_with_restore(stmt_name, table, false, false);
    }

    fn on_prepare_with_restore(
        &mut self,
        _stmt_name: String,
        table: Option<String>,
        requires_restore: bool,
        restore_all_dependents: bool,
    ) {
        self.pending_prepares
            .push_back(table.map(|table| PreparedModification {
                additional_tables: Vec::new(),
                table,
                requires_restore,
                restore_all_dependents,
            }));
    }

    fn on_bind(&mut self, _portal_name: &str, _stmt_name: &str) {
        // MySQL doesn't have bind/portal concept
    }

    fn on_prepare_ok(&mut self, stmt_id: Option<String>) {
        self.on_prepare_response(stmt_id.and_then(|id| id.parse().ok()));
    }

    fn on_prepare_response(&mut self, stmt_id: Option<u32>) {
        let modification = self.pending_prepares.pop_front().flatten();
        if let (Some(id), Some(modification)) = (stmt_id, modification) {
            self.prepared_statements.insert(id, modification);
        }
    }

    fn on_prepare_error(&mut self) {
        // Discard the pending prepare
        self.pending_prepares.pop_front();
    }

    fn lookup_execute_modification(&self, id: &str) -> Option<Cow<'_, PreparedModification>> {
        self.lookup_execute_id(id.parse().ok()?)
    }

    fn lookup_execute_id(&self, id: u32) -> Option<Cow<'_, PreparedModification>> {
        self.prepared_statements.get(&id).map(Cow::Borrowed)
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
        if let CloseTarget::Statement(id) = target {
            if let Ok(id) = id.parse::<u32>() {
                self.prepared_statements.remove(&id);
            }
        }
    }

    fn has_modifying_statements(&self) -> bool {
        !self.prepared_statements.is_empty()
    }

    fn has_pending_prepares(&self) -> bool {
        !self.pending_prepares.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracks_active_modifying_statements() {
        let mut state = MySqlConnectionState::new();
        state.on_prepare(String::new(), None);
        state.on_prepare_ok(Some("1".into()));
        assert!(!state.has_modifying_statements());

        state.on_prepare(String::new(), Some("users".into()));
        assert!(!state.has_modifying_statements());
        state.on_prepare_error();
        assert!(!state.has_modifying_statements());

        state.on_prepare(String::new(), Some("users".into()));
        state.on_prepare_ok(Some("2".into()));
        assert!(state.has_modifying_statements());
        state.close(CloseTarget::Statement("2".into()));
        assert!(!state.has_modifying_statements());
    }

    #[test]
    fn execute_borrows_all_metadata_for_the_statement() {
        let mut state = MySqlConnectionState::new();
        state.on_prepare_with_restore(String::new(), Some("users".into()), true, true);
        state.on_prepare_ok(Some("12".into()));

        let Some(Cow::Borrowed(modification)) = state.lookup_execute_modification("12") else {
            panic!("expected borrowed statement metadata");
        };
        assert_eq!(modification.table, "users");
        assert!(modification.requires_restore);
        assert!(modification.restore_all_dependents);

        state.close(CloseTarget::Statement("12".into()));
        assert!(state.lookup_execute_modification("12").is_none());
    }

    #[test]
    fn test_prepare_flow() {
        let mut state = MySqlConnectionState::new();

        // Prepare request comes in
        state.on_prepare(String::new(), Some("users".to_string()));
        assert!(state.has_pending_prepares());

        // Response with stmt_id
        state.on_prepare_ok(Some("1".to_string()));
        assert!(!state.has_pending_prepares());

        // Execute should find the table
        assert_eq!(state.lookup_execute_table("1"), Some("users".to_string()));
    }

    #[test]
    fn test_prepare_error() {
        let mut state = MySqlConnectionState::new();

        state.on_prepare(String::new(), Some("users".to_string()));
        assert!(state.has_pending_prepares());

        // Error response
        state.on_prepare_error();
        assert!(!state.has_pending_prepares());

        // Nothing registered
        assert_eq!(state.lookup_execute_table("1"), None);
    }

    #[test]
    fn test_prepared_restore_flag_follows_statement_id() {
        let mut state = MySqlConnectionState::new();
        state.on_prepare_with_restore(String::new(), Some("users".to_string()), true, false);
        state.on_prepare_ok(Some("42".to_string()));

        assert_eq!(state.lookup_execute_table("42"), Some("users".to_string()));
        assert!(state.lookup_execute_requires_restore("42"));
    }

    #[test]
    fn test_prepared_dependent_restore_flag_follows_statement_id() {
        let mut state = MySqlConnectionState::new();
        state.on_prepare_with_restore(String::new(), Some("users".to_string()), true, true);
        state.on_prepare_ok(Some("43".to_string()));

        assert!(state.lookup_execute_restore_all_dependents("43"));
    }

    #[test]
    fn test_close_statement() {
        let mut state = MySqlConnectionState::new();

        state.on_prepare(String::new(), Some("users".to_string()));
        state.on_prepare_ok(Some("1".to_string()));

        // Close
        state.close(CloseTarget::Statement("1".to_string()));

        // Gone
        assert_eq!(state.lookup_execute_table("1"), None);
    }

    #[test]
    fn test_non_modifying_prepare_not_tracked() {
        let mut state = MySqlConnectionState::new();

        // SELECT doesn't modify tables, so table is None
        state.on_prepare(String::new(), None);
        assert!(state.has_pending_prepares());

        // Response with stmt_id
        state.on_prepare_ok(Some("1".to_string()));
        assert!(!state.has_pending_prepares());

        // Execute should NOT find any table (SELECT doesn't dirty tables)
        assert_eq!(state.lookup_execute_table("1"), None);
    }

    #[test]
    fn test_interleaved_select_then_insert() {
        let mut state = MySqlConnectionState::new();

        // Pipeline: PREPARE SELECT, then PREPARE INSERT
        state.on_prepare(String::new(), None); // SELECT
        state.on_prepare(String::new(), Some("users".to_string())); // INSERT INTO users
        assert_eq!(state.pending_prepares.len(), 2);

        // First response (for SELECT) - stmt_id=1
        state.on_prepare_ok(Some("1".to_string()));
        assert_eq!(state.pending_prepares.len(), 1);

        // Second response (for INSERT) - stmt_id=2
        state.on_prepare_ok(Some("2".to_string()));
        assert!(!state.has_pending_prepares());

        // stmt_id=1 was SELECT, should NOT track table
        assert_eq!(state.lookup_execute_table("1"), None);
        // stmt_id=2 was INSERT, should track users table
        assert_eq!(state.lookup_execute_table("2"), Some("users".to_string()));
    }

    #[test]
    fn test_interleaved_insert_then_select() {
        let mut state = MySqlConnectionState::new();

        // Pipeline: PREPARE INSERT, then PREPARE SELECT
        state.on_prepare(String::new(), Some("orders".to_string())); // INSERT INTO orders
        state.on_prepare(String::new(), None); // SELECT

        // First response (for INSERT) - stmt_id=1
        state.on_prepare_ok(Some("1".to_string()));
        // Second response (for SELECT) - stmt_id=2
        state.on_prepare_ok(Some("2".to_string()));

        // stmt_id=1 was INSERT, should track orders table
        assert_eq!(state.lookup_execute_table("1"), Some("orders".to_string()));
        // stmt_id=2 was SELECT, should NOT track table
        assert_eq!(state.lookup_execute_table("2"), None);
    }

    #[test]
    fn test_parse_error_after_untracked_prepare() {
        let mut state = MySqlConnectionState::new();

        // Pipeline: PREPARE SELECT, then PREPARE INSERT (which will fail)
        state.on_prepare(String::new(), None); // SELECT
        state.on_prepare(String::new(), Some("users".to_string())); // INSERT

        // First response OK (for SELECT) - stmt_id=1
        state.on_prepare_ok(Some("1".to_string()));

        // Second response ERROR (for INSERT)
        state.on_prepare_error();
        assert!(!state.has_pending_prepares());

        // stmt_id=1 was SELECT, nothing registered
        assert_eq!(state.lookup_execute_table("1"), None);
        // INSERT failed, nothing registered
        assert_eq!(state.prepared_statements.len(), 0);
    }
}
