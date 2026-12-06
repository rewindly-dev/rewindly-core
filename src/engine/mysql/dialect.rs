use crate::engine::SqlDialect;
use crate::sql_parser::{QuoteStyle, TableInfo};

pub struct MySqlDialect;

impl SqlDialect for MySqlDialect {
    fn quote_style(&self) -> QuoteStyle {
        QuoteStyle::Backtick
    }

    fn quote_single_identifier(&self, identifier: &str) -> String {
        // MySQL uses backticks for identifiers
        // Escape backticks by doubling them
        let escaped = identifier.replace('`', "``");
        format!("`{}`", escaped)
    }

    fn normalize_and_quote_table(&self, info: &TableInfo) -> String {
        // MySQL is case-insensitive on most systems but preserves case
        // We just quote each part without case normalization
        info.parts
            .iter()
            .map(|part| self.quote_single_identifier(&part.name))
            .collect::<Vec<_>>()
            .join(".")
    }

    fn disable_fk_checks(&self) -> Option<&'static str> {
        Some("SET FOREIGN_KEY_CHECKS = 0")
    }

    fn enable_fk_checks(&self) -> Option<&'static str> {
        Some("SET FOREIGN_KEY_CHECKS = 1")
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
        let dialect = MySqlDialect;
        assert_eq!(dialect.quote_single_identifier("users"), "`users`");
        assert_eq!(
            dialect.quote_single_identifier("order_items"),
            "`order_items`"
        );
    }

    #[test]
    fn test_quote_single_identifier_with_backtick() {
        let dialect = MySqlDialect;
        // Backticks in identifier are escaped by doubling
        assert_eq!(
            dialect.quote_single_identifier("weird`name"),
            "`weird``name`"
        );
        assert_eq!(dialect.quote_single_identifier("a`b`c"), "`a``b``c`");
    }

    #[test]
    fn test_quote_single_identifier_with_dot() {
        let dialect = MySqlDialect;
        // Dot in identifier is preserved (single identifier, not split)
        assert_eq!(dialect.quote_single_identifier("foo.bar"), "`foo.bar`");
    }

    #[test]
    fn test_normalize_and_quote_simple() {
        let dialect = MySqlDialect;
        assert_eq!(
            dialect.normalize_and_quote_table(&single_table("users", false)),
            "`users`"
        );
        assert_eq!(
            dialect.normalize_and_quote_table(&single_table("Users", true)),
            "`Users`"
        );
    }

    #[test]
    fn test_normalize_and_quote_with_schema() {
        let dialect = MySqlDialect;
        assert_eq!(
            dialect.normalize_and_quote_table(&schema_table("mydb", false, "users", false)),
            "`mydb`.`users`"
        );
        assert_eq!(
            dialect.normalize_and_quote_table(&schema_table("MyDB", true, "Users", true)),
            "`MyDB`.`Users`"
        );
    }

    #[test]
    fn test_normalize_and_quote_dot_in_identifier() {
        let dialect = MySqlDialect;
        // Table name containing a dot (single part, quoted)
        assert_eq!(
            dialect.normalize_and_quote_table(&single_table("foo.bar", true)),
            "`foo.bar`"
        );
    }

    #[test]
    fn test_disable_fk_checks() {
        let dialect = MySqlDialect;
        assert_eq!(
            dialect.disable_fk_checks(),
            Some("SET FOREIGN_KEY_CHECKS = 0")
        );
    }

    #[test]
    fn test_enable_fk_checks() {
        let dialect = MySqlDialect;
        assert_eq!(
            dialect.enable_fk_checks(),
            Some("SET FOREIGN_KEY_CHECKS = 1")
        );
    }

    #[test]
    fn test_delete_from_table() {
        let dialect = MySqlDialect;
        // Already quoted table name is passed directly
        assert_eq!(dialect.delete_from_table("`users`"), "DELETE FROM `users`");
        assert_eq!(
            dialect.delete_from_table("`mydb`.`users`"),
            "DELETE FROM `mydb`.`users`"
        );
    }
}
