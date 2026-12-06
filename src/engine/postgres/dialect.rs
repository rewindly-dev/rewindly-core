use crate::engine::SqlDialect;
use crate::sql_parser::{QuoteStyle, TableInfo};

pub struct PostgresDialect;

impl SqlDialect for PostgresDialect {
    fn quote_style(&self) -> QuoteStyle {
        QuoteStyle::DoubleQuote
    }

    fn quote_single_identifier(&self, identifier: &str) -> String {
        // PostgreSQL uses double quotes for identifiers
        // Escape double quotes by doubling them
        let escaped = identifier.replace('"', "\"\"");
        format!("\"{}\"", escaped)
    }

    fn normalize_and_quote_table(&self, info: &TableInfo) -> String {
        // PostgreSQL normalizes unquoted identifiers to lowercase
        // Quoted identifiers preserve their exact case
        info.parts
            .iter()
            .map(|part| {
                let normalized = if part.was_quoted {
                    part.name.clone()
                } else {
                    part.name.to_lowercase()
                };
                self.quote_single_identifier(&normalized)
            })
            .collect::<Vec<_>>()
            .join(".")
    }

    fn disable_fk_checks(&self) -> Option<&'static str> {
        // PostgreSQL uses per-table trigger disable instead of session-level setting
        // session_replication_role requires superuser privileges
        None
    }

    fn enable_fk_checks(&self) -> Option<&'static str> {
        None
    }

    fn disable_triggers_for_table(&self, quoted_table: &str) -> Option<String> {
        // Disabling internal foreign-key triggers additionally requires a superuser.
        Some(format!("ALTER TABLE {} DISABLE TRIGGER ALL", quoted_table))
    }

    fn enable_triggers_for_table(&self, quoted_table: &str) -> Option<String> {
        Some(format!("ALTER TABLE {} ENABLE TRIGGER ALL", quoted_table))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql_parser::TableNamePart;

    fn single_table(name: &str, quoted: bool) -> TableInfo {
        TableInfo {
            parts: vec![TableNamePart {
                name: name.to_string(),
                was_quoted: quoted,
            }],
        }
    }

    fn schema_table(
        schema: &str,
        schema_quoted: bool,
        table: &str,
        table_quoted: bool,
    ) -> TableInfo {
        TableInfo {
            parts: vec![
                TableNamePart {
                    name: schema.to_string(),
                    was_quoted: schema_quoted,
                },
                TableNamePart {
                    name: table.to_string(),
                    was_quoted: table_quoted,
                },
            ],
        }
    }

    #[test]
    fn test_quote_single_identifier() {
        let dialect = PostgresDialect;
        assert_eq!(dialect.quote_single_identifier("users"), "\"users\"");
        assert_eq!(
            dialect.quote_single_identifier("order_items"),
            "\"order_items\""
        );
    }

    #[test]
    fn test_quote_single_identifier_with_double_quote() {
        let dialect = PostgresDialect;
        // Double quotes in identifier are escaped by doubling
        assert_eq!(
            dialect.quote_single_identifier("weird\"name"),
            "\"weird\"\"name\""
        );
        assert_eq!(
            dialect.quote_single_identifier("a\"b\"c"),
            "\"a\"\"b\"\"c\""
        );
    }

    #[test]
    fn test_quote_single_identifier_with_dot() {
        let dialect = PostgresDialect;
        // Dot in identifier is preserved (single identifier, not split)
        assert_eq!(dialect.quote_single_identifier("foo.bar"), "\"foo.bar\"");
    }

    #[test]
    fn test_normalize_and_quote_simple() {
        let dialect = PostgresDialect;
        // Unquoted: lowercase and quote
        assert_eq!(
            dialect.normalize_and_quote_table(&single_table("Users", false)),
            "\"users\""
        );
        assert_eq!(
            dialect.normalize_and_quote_table(&single_table("USERS", false)),
            "\"users\""
        );
        // Quoted: preserve case and quote
        assert_eq!(
            dialect.normalize_and_quote_table(&single_table("Users", true)),
            "\"Users\""
        );
    }

    #[test]
    fn test_normalize_and_quote_with_schema() {
        let dialect = PostgresDialect;
        // Both unquoted
        assert_eq!(
            dialect.normalize_and_quote_table(&schema_table("Core", false, "Users", false)),
            "\"core\".\"users\""
        );
        // Both quoted
        assert_eq!(
            dialect.normalize_and_quote_table(&schema_table("Core", true, "Users", true)),
            "\"Core\".\"Users\""
        );
    }

    #[test]
    fn test_normalize_and_quote_partial_quoted() {
        let dialect = PostgresDialect;
        // Only schema quoted
        assert_eq!(
            dialect.normalize_and_quote_table(&schema_table("MySchema", true, "users", false)),
            "\"MySchema\".\"users\""
        );
        // Only table quoted
        assert_eq!(
            dialect.normalize_and_quote_table(&schema_table("myschema", false, "Users", true)),
            "\"myschema\".\"Users\""
        );
    }

    #[test]
    fn test_normalize_and_quote_dot_in_identifier() {
        let dialect = PostgresDialect;
        // Table name containing a dot (single part, quoted)
        assert_eq!(
            dialect.normalize_and_quote_table(&single_table("foo.bar", true)),
            "\"foo.bar\""
        );
        // Schema + table with dot in table name
        assert_eq!(
            dialect.normalize_and_quote_table(&schema_table("myschema", false, "table.name", true)),
            "\"myschema\".\"table.name\""
        );
    }

    #[test]
    fn test_disable_fk_checks() {
        let dialect = PostgresDialect;
        // PostgreSQL uses per-table approach, session-level is None
        assert_eq!(dialect.disable_fk_checks(), None);
    }

    #[test]
    fn test_enable_fk_checks() {
        let dialect = PostgresDialect;
        assert_eq!(dialect.enable_fk_checks(), None);
    }

    #[test]
    fn test_disable_triggers_for_table() {
        let dialect = PostgresDialect;
        // Already quoted table name is passed directly
        assert_eq!(
            dialect.disable_triggers_for_table("\"users\""),
            Some("ALTER TABLE \"users\" DISABLE TRIGGER ALL".to_string())
        );
        assert_eq!(
            dialect.disable_triggers_for_table("\"core\".\"users\""),
            Some("ALTER TABLE \"core\".\"users\" DISABLE TRIGGER ALL".to_string())
        );
    }

    #[test]
    fn test_enable_triggers_for_table() {
        let dialect = PostgresDialect;
        assert_eq!(
            dialect.enable_triggers_for_table("\"users\""),
            Some("ALTER TABLE \"users\" ENABLE TRIGGER ALL".to_string())
        );
    }

    #[test]
    fn test_delete_from_table() {
        let dialect = PostgresDialect;
        // Already quoted table name is passed directly
        assert_eq!(
            dialect.delete_from_table("\"users\""),
            "DELETE FROM \"users\""
        );
        assert_eq!(
            dialect.delete_from_table("\"core\".\"users\""),
            "DELETE FROM \"core\".\"users\""
        );
    }
}
