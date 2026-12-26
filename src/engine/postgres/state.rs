use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};

use super::PostgresDialect;
use crate::engine::{CloseTarget, ConnectionState, PreparedModification, SqlDialect};
use crate::sql_parser::{SqlAction, TableModification};

/// Maximum number of portals to track per connection.
/// When exceeded, oldest portals are evicted to prevent memory growth
/// from clients that create unique portal names without Close messages.
const MAX_PORTALS: usize = 1000;

#[derive(Debug)]
enum Plan {
    Sql(SqlAction),
    Write(PreparedModification),
}

impl Plan {
    fn from_sql(tables: Vec<TableModification>) -> Option<Self> {
        let requires_restore = tables.iter().any(|m| m.requires_restore);
        let restore_all_dependents = tables.iter().any(|m| m.restore_all_dependents);
        let mut names = tables
            .iter()
            .map(|m| PostgresDialect.normalize_and_quote_table(&m.table));
        Some(Self::Write(PreparedModification {
            table: names.next()?,
            additional_tables: names.collect(),
            requires_restore,
            restore_all_dependents,
        }))
    }

    fn write(&self) -> Option<&PreparedModification> {
        match self {
            Self::Write(modification) => Some(modification),
            Self::Sql(_) => None,
        }
    }
}

#[derive(Debug)]
struct PendingCommand {
    group: u64,
    position: usize,
    action: SqlAction,
}

/// A pending Parse or Close request, used for error recovery.
#[derive(Debug)]
struct PendingChange {
    group: u64,
    /// A portal Close occupies a response slot without changing a statement.
    stmt_name: Option<String>,
    /// Previous statement to restore when Parse or Close fails.
    previous: Option<Plan>,
}

/// PostgreSQL connection state for tracking prepared statements.
///
/// PostgreSQL's extended query protocol allows pipelining: the client
/// may send Parse + Bind + Execute before receiving ParseComplete.
/// Therefore, we register statements immediately on Parse request,
/// and retain earlier plans until the server confirms each change.
#[derive(Debug, Default)]
pub struct PostgresConnectionState {
    sent: u64,
    completed: u64,
    // CommandComplete has no statement name. Correlate by position within
    // each simple query or extended-protocol Sync group.
    sent_commands: usize,
    completed_commands: usize,
    pending_commands: VecDeque<PendingCommand>,

    /// Queue of pending Parse and Close requests for error recovery.
    pending_changes: VecDeque<PendingChange>,

    /// Registered statements that can modify tracked tables.
    prepared_statements: HashMap<String, Plan>,

    /// Portal mappings: portal_name -> statement_name
    portals: HashMap<String, String>,

    /// Portal insertion order for LRU eviction
    portal_order: VecDeque<String>,
}

impl PostgresConnectionState {
    pub fn new() -> Self {
        Self::default()
    }

    // SQL PREPARE and wire Parse share one namespace. A later pipelined
    // Parse or Close may already have changed the frontend view. Its saved
    // predecessor is the plan visible at the current backend response.
    fn confirmed_plan(&self, name: &str) -> Option<&Plan> {
        match self
            .pending_changes
            .iter()
            .find(|p| p.stmt_name.as_deref() == Some(name))
        {
            Some(change) => change.previous.as_ref(),
            None => self.prepared_statements.get(name),
        }
    }

    fn set_confirmed_plan(&mut self, name: String, plan: Option<Plan>) {
        if let Some(change) = self
            .pending_changes
            .iter_mut()
            .find(|p| p.stmt_name.as_ref() == Some(&name))
        {
            change.previous = plan;
        } else if let Some(plan) = plan {
            self.prepared_statements.insert(name, plan);
        } else {
            self.prepared_statements.remove(&name);
        }
    }

    fn clear_confirmed_plans(&mut self) {
        let mut pending = HashSet::new();
        for change in &mut self.pending_changes {
            if let Some(name) = &change.stmt_name {
                if pending.insert(name) {
                    change.previous = None;
                }
            }
        }
        self.prepared_statements
            .retain(|name, _| pending.contains(name));
    }

    fn apply_command(&mut self, action: SqlAction) -> Option<PreparedModification> {
        match action {
            SqlAction::Clear => self.clear_confirmed_plans(),
            SqlAction::Deallocate(name) => self.set_confirmed_plan(name, None),
            SqlAction::Execute(name) => return self.confirmed_plan(&name)?.write().cloned(),
            SqlAction::Prepare(name, tables) => {
                self.set_confirmed_plan(name, Plan::from_sql(tables))
            }
        }
        None
    }

    fn register_plan(&mut self, stmt_name: String, plan: Option<Plan>) {
        let previous = match plan {
            Some(plan) => self.prepared_statements.insert(stmt_name.clone(), plan),
            None => self.prepared_statements.remove(&stmt_name),
        };
        self.pending_changes.push_back(PendingChange {
            group: self.sent,
            stmt_name: Some(stmt_name),
            previous,
        });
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
        self.on_prepare_tables(
            stmt_name,
            table.into_iter().collect(),
            requires_restore,
            restore_all_dependents,
        );
    }

    fn on_copy_end(&mut self, ignored_syncs: u64) {
        // Sync sent between Execute and CopyDone/CopyFail produces no
        // ReadyForQuery. The Sync following CopyDone starts counting again.
        self.sent = self.sent.saturating_sub(ignored_syncs).max(self.completed);
    }

    fn on_sql_query(&mut self, actions: Vec<(usize, SqlAction)>) {
        for (position, action) in actions {
            self.pending_commands.push_back(PendingCommand {
                group: self.sent,
                position,
                action,
            });
        }
        self.on_sync();
    }

    fn on_sql_parse(&mut self, name: String, action: SqlAction) {
        self.register_plan(name, Some(Plan::Sql(action)));
    }

    fn on_portal_execute(&mut self, portal: &str) {
        let position = self.sent_commands;
        self.sent_commands += 1;
        let plan = self
            .portals
            .get(portal)
            .and_then(|name| self.prepared_statements.get(name));
        if let Some(Plan::Sql(action)) = plan {
            self.pending_commands.push_back(PendingCommand {
                group: self.sent,
                position,
                action: action.clone(),
            });
        }
    }

    fn on_command_complete(&mut self) -> Option<PreparedModification> {
        let position = self.completed_commands;
        self.completed_commands += 1;
        self.pending_commands
            .pop_front_if(|cmd| cmd.group == self.completed && cmd.position == position)
            .and_then(|cmd| self.apply_command(cmd.action))
    }

    fn on_sync(&mut self) {
        self.sent_commands = 0;
        self.sent += 1;
    }

    fn on_ready(&mut self) {
        if self.completed < self.sent {
            // Also discard Parse messages sent after the error but before Sync.
            self.on_prepare_error();
            self.completed_commands = 0;
            self.completed += 1;
        }
    }

    fn on_prepare_tables(
        &mut self,
        stmt_name: String,
        mut tables: Vec<String>,
        requires_restore: bool,
        restore_all_dependents: bool,
    ) {
        let plan = tables.pop().map(|table| {
            Plan::Write(PreparedModification {
                additional_tables: tables,
                table,
                requires_restore,
                restore_all_dependents,
            })
        });
        self.register_plan(stmt_name, plan);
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
        // ParseComplete or CloseComplete: pop from the pending queue (new mapping is confirmed)
        self.pending_changes.pop_front();
    }

    fn on_prepare_error(&mut self) {
        while self
            .pending_commands
            .front()
            .is_some_and(|cmd| cmd.group == self.completed)
        {
            self.pending_commands.pop_front();
        }
        // ErrorResponse cancels every unconfirmed Parse up to the next Sync.
        // Keep the first prior mapping for each name and preserve later groups.
        let count = self
            .pending_changes
            .iter()
            .take_while(|p| p.group == self.completed)
            .count();
        if count == 0 {
            return;
        }
        let mut originals = HashMap::new();
        for pending in self.pending_changes.drain(..count) {
            if let Some(name) = pending.stmt_name {
                originals.entry(name).or_insert(pending.previous);
            }
        }
        for later in &mut self.pending_changes {
            if let Some(previous) = later
                .stmt_name
                .as_ref()
                .and_then(|name| originals.remove(name))
            {
                later.previous = previous;
            }
        }
        for (name, previous) in originals {
            if let Some(previous) = previous {
                self.prepared_statements.insert(name, previous);
            } else {
                self.prepared_statements.remove(&name);
            }
        }
    }

    fn lookup_execute_modification(&self, id: &str) -> Option<Cow<'_, PreparedModification>> {
        let statement = self.portals.get(id)?;
        self.prepared_statements
            .get(statement)?
            .write()
            .map(Cow::Borrowed)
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
                self.register_plan(id, None);
            }
            CloseTarget::Portal(id) => {
                self.portals.remove(&id);
                self.pending_changes.push_back(PendingChange {
                    group: self.sent,
                    stmt_name: None,
                    previous: None,
                });
                // Note: portal_order is not cleaned (approximate LRU)
                // Stale entries are harmless - they just get skipped during eviction
            }
        }
    }

    fn has_pending_prepares(&self) -> bool {
        self.sent != self.completed || self.sent_commands != 0 || !self.pending_changes.is_empty()
    }

    fn has_modifying_statements(&self) -> bool {
        !self.prepared_statements.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pipelined_sql_actions_follow_server_results() {
        let mut state = PostgresConnectionState::new();
        // Queue all groups before the first reply. The first PREPARE and
        // DEALLOCATE fail, while the retry and subsequent EXECUTE succeed.
        for sql in [
            "PREPARE x AS INSERT INTO missing VALUES (1)",
            "PREPARE x AS INSERT INTO items VALUES (1)",
            "DEALLOCATE x",
            "SELECT 1; EXECUTE x",
        ] {
            let mut actions = Vec::new();
            crate::sql_parser::parse_postgres(sql, &mut actions);
            state.on_sql_query(actions);
        }
        assert!(state.prepared_statements.is_empty());
        state.on_prepare_error();
        state.on_ready();
        assert!(state.on_command_complete().is_none());
        state.on_ready();
        state.on_prepare_error();
        state.on_ready();
        assert!(state.on_command_complete().is_none());
        let write = state.on_command_complete().unwrap();
        assert_eq!(write.table, r#""items""#);
        state.on_ready();
        assert!(state.pending_commands.is_empty());
        assert!(!state.has_pending_prepares());
    }

    #[test]
    fn sql_execute_sees_the_plan_before_a_pipelined_close_and_reuse() {
        let mut state = PostgresConnectionState::new();
        state.on_prepare_with_restore("s".into(), Some("original".into()), true, false);
        state.on_prepare_ok(None);
        state.on_sql_query(vec![(0, SqlAction::Execute("s".into()))]);
        state.close(CloseTarget::Portal("p".into()));
        state.close(CloseTarget::Statement("s".into()));
        state.on_prepare("s".into(), Some("next".into()));
        state.on_sync();

        let write = state.on_command_complete().unwrap();
        assert_eq!(write.table, "original");
        assert!(write.requires_restore);
        state.on_ready();
        state.on_prepare_ok(None); // CloseComplete for portal
        assert!(state.confirmed_plan("s").is_some());
        state.on_prepare_ok(None); // CloseComplete for statement
        assert!(state.confirmed_plan("s").is_none());
        state.on_prepare_ok(None); // ParseComplete
        state.on_ready();
        state.on_sql_query(vec![(0, SqlAction::Execute("s".into()))]);
        assert_eq!(state.on_command_complete().unwrap().table, "next");
    }

    #[test]
    fn sql_deallocation_does_not_erase_later_wire_registrations() {
        for action in [SqlAction::Deallocate("s".into()), SqlAction::Clear] {
            let mut state = PostgresConnectionState::new();
            state.on_prepare("s".into(), Some("original".into()));
            state.on_prepare_ok(None);
            state.on_sql_query(vec![(0, action)]);
            state.on_prepare("s".into(), Some("next".into()));
            state.on_sync();
            state.on_command_complete();
            state.on_ready();
            assert!(state.confirmed_plan("s").is_none());
            state.on_prepare_ok(None);
            state.on_ready();
            state.on_bind("p", "s");
            assert_eq!(state.lookup_execute_table("p").as_deref(), Some("next"));
        }
    }

    #[test]
    fn skipped_parses_stop_at_sync() {
        let mut state = PostgresConnectionState::new();
        state.on_prepare("bad".into(), None);
        state.on_prepare("skipped".into(), Some("x".into()));
        state.on_sync();
        state.on_prepare("good".into(), Some("y".into()));
        state.on_sync();
        state.on_prepare_error();
        state.on_ready();
        state.on_prepare_ok(None);
        state.on_ready();
        state.on_prepare_error();
        state.on_bind("p", "good");
        assert_eq!(state.lookup_execute_table("p").as_deref(), Some("y"));
        assert!(!state.prepared_statements.contains_key("skipped"));
        assert!(!state.has_pending_prepares());
    }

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
                .and_then(Plan::write)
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
                .and_then(Plan::write)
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
                .and_then(Plan::write)
                .map(|entry| entry.table.as_str()),
            Some("orders")
        );

        // Parse fails - should restore old mapping
        state.on_prepare_error();
        assert_eq!(
            state
                .prepared_statements
                .get("stmt1")
                .and_then(Plan::write)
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
                .and_then(Plan::write)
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
        assert_eq!(state.pending_changes.len(), 2);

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
                .and_then(Plan::write)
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
                .and_then(Plan::write)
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
                .and_then(Plan::write)
                .map(|entry| entry.table.as_str()),
            Some("users")
        );
    }
}
