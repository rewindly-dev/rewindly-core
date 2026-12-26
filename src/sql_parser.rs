use sqlparser::ast::{FromTable, ObjectName, SetExpr, Statement, TableObject};
use sqlparser::dialect::{Dialect, GenericDialect, MySqlDialect};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};
use std::collections::HashMap;

/// A single part of a table name (schema or table)
#[derive(Debug, PartialEq, Clone)]
pub struct TableNamePart {
    pub name: String,
    pub was_quoted: bool,
}

/// Table information with per-part quote status
#[derive(Debug, PartialEq, Clone)]
pub struct TableInfo {
    pub parts: Vec<TableNamePart>,
}

impl TableInfo {
    /// Returns the full table name as a dot-separated string
    pub fn full_name(&self) -> String {
        self.parts
            .iter()
            .map(|p| p.name.as_str())
            .collect::<Vec<_>>()
            .join(".")
    }
}

/// Quote character used by each SQL dialect
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuoteStyle {
    /// PostgreSQL uses double quotes: "identifier"
    DoubleQuote,
    /// MySQL uses backticks: `identifier`
    Backtick,
}

impl QuoteStyle {
    /// Get the quote character for this style
    pub fn char(&self) -> char {
        match self {
            QuoteStyle::DoubleQuote => '"',
            QuoteStyle::Backtick => '`',
        }
    }

    /// Get the "wrong" quote character (the one NOT used by this dialect)
    pub fn wrong_char(&self) -> char {
        match self {
            QuoteStyle::DoubleQuote => '`',
            QuoteStyle::Backtick => '"',
        }
    }

    /// Check if the string contains the wrong quote character for this dialect.
    /// Returns true if the string appears to use the wrong quoting convention.
    pub fn has_wrong_quotes(&self, s: &str) -> bool {
        s.contains(self.wrong_char())
    }
}

/// Parse a raw table name string into TableInfo, handling quoted identifiers.
///
/// The `quote_style` parameter specifies which quote character to recognize:
/// - PostgreSQL: `QuoteStyle::DoubleQuote` recognizes `"identifier"`
/// - MySQL: `QuoteStyle::Backtick` recognizes `` `identifier` ``
///
/// This prevents cross-dialect confusion (e.g., backticks in PostgreSQL config
/// being incorrectly treated as quoted identifiers).
///
/// Supports:
/// - Unquoted: `schema.table` → [("schema", false), ("table", false)]
/// - Quoted: `"Schema"."Table"` or `` `schema`.`table` `` → preserved case, was_quoted=true
/// - Mixed: `schema."Table"` → [("schema", false), ("Table", true)]
/// - Dot in identifier: `"table.with.dot"` → [("table.with.dot", true)]
/// - Escaped quotes: `"table""name"` → [("table\"name", true)]
pub fn parse_raw_table_name(raw: &str, quote_style: QuoteStyle) -> TableInfo {
    let quote_char = quote_style.char();
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_quote = false;
    let mut current_was_quoted = false;
    let chars: Vec<char> = raw.chars().collect();
    let mut i = 0;

    while i < chars.len() {
        let c = chars[i];

        if !in_quote {
            if c == quote_char {
                in_quote = true;
                current_was_quoted = true;
            } else if c == '.' {
                // End of current part
                if !current.is_empty() || current_was_quoted {
                    parts.push(TableNamePart {
                        name: std::mem::take(&mut current),
                        was_quoted: current_was_quoted,
                    });
                    current_was_quoted = false;
                }
            } else if !c.is_whitespace() {
                current.push(c);
            }
        } else {
            // Inside quoted identifier
            if c == quote_char {
                // Check for escaped quote (doubled)
                if i + 1 < chars.len() && chars[i + 1] == quote_char {
                    current.push(c);
                    i += 1;
                } else {
                    // End of quoted identifier
                    in_quote = false;
                }
            } else {
                current.push(c);
            }
        }
        i += 1;
    }

    // Handle remaining part
    if !current.is_empty() || current_was_quoted {
        parts.push(TableNamePart {
            name: current,
            was_quoted: current_was_quoted,
        });
    }

    // If no parts found, treat the whole string as unquoted
    if parts.is_empty() && !raw.trim().is_empty() {
        parts.push(TableNamePart {
            name: raw.trim().to_string(),
            was_quoted: false,
        });
    }

    TableInfo { parts }
}

#[derive(Debug, PartialEq)]
pub enum SqlCommand {
    ModifyTable(TableModification),
    ModifyTables(Vec<TableModification>),
    Other,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TableModification {
    pub table: TableInfo,
    pub requires_restore: bool,
    /// The statement can modify rows in referencing tables regardless of the
    /// foreign key action (PostgreSQL TRUNCATE ... CASCADE).
    pub restore_all_dependents: bool,
}

/// Extract the table name and quote status from an ObjectName (handles schema.table format)
fn extract_table_info(name: &ObjectName) -> Option<TableInfo> {
    // ObjectName is a Vec of ObjectNamePart (e.g., [schema, table])
    if name.0.is_empty() {
        return None;
    }

    // All parts must be Ident; if any is not, return None for safety
    let parts: Option<Vec<TableNamePart>> = name
        .0
        .iter()
        .map(|part| {
            part.as_ident().map(|ident| TableNamePart {
                name: ident.value.clone(),
                was_quoted: ident.quote_style.is_some(),
            })
        })
        .collect();

    let parts = parts?;

    if parts.is_empty() {
        return None;
    }

    Some(TableInfo { parts })
}

pub fn parse_sql(sql: &str) -> SqlCommand {
    parse_for_connection(sql, false, &mut HashMap::new())
}

pub(crate) type SqlStatements = HashMap<String, Vec<TableModification>>;

pub(crate) fn parse_for_connection(
    sql: &str,
    mysql: bool,
    prepared: &mut SqlStatements,
) -> SqlCommand {
    parse_commands(sql, mysql, NamedStatements::Immediate(prepared))
}

// PostgreSQL applies named statements only when CommandComplete arrives.
pub(crate) fn parse_postgres(sql: &str, actions: &mut Vec<(usize, SqlAction)>) -> SqlCommand {
    parse_commands(sql, false, NamedStatements::Deferred(actions))
}

enum NamedStatements<'a> {
    Immediate(&'a mut SqlStatements),
    Deferred(&'a mut Vec<(usize, SqlAction)>),
}

impl NamedStatements<'_> {
    fn targets(&mut self, position: usize, stmt: &Statement) -> Vec<TableModification> {
        let Some(action) = sql_action(stmt) else {
            return targets(stmt);
        };
        match self {
            Self::Immediate(prepared) => action.apply(prepared),
            Self::Deferred(actions) => {
                actions.push((position, action));
                Vec::new()
            }
        }
    }
}

fn parse_commands(sql: &str, mysql: bool, mut named: NamedStatements<'_>) -> SqlCommand {
    // Most application traffic is SELECT/transaction control. Avoid invoking
    // sqlparser unless the SQL contains a token that can introduce a data
    // modification. Scanning every token (rather than only the first one)
    // keeps CTEs and multi-statement queries correct. False positives are
    // harmless: they fall through to the full parser.
    if !may_modify(sql) {
        return SqlCommand::Other;
    }

    let dialect: &dyn Dialect = if mysql {
        &MySqlDialect {}
    } else {
        &GenericDialect {}
    };
    if let Some(modification) = bulk_insert_target(sql, dialect) {
        return SqlCommand::ModifyTable(modification);
    }

    let modifications = match Parser::parse_sql(dialect, sql) {
        Ok(statements) => statements
            .iter()
            .enumerate()
            .flat_map(|(position, stmt)| named.targets(position, stmt))
            .collect::<Vec<_>>(),
        Err(_) if mysql => match named {
            NamedStatements::Immediate(prepared) => mysql_prepared_batch(sql, prepared),
            NamedStatements::Deferred(_) => return SqlCommand::Other,
        },
        Err(_) => return SqlCommand::Other,
    };

    match modifications.len() {
        0 => SqlCommand::Other,
        1 => SqlCommand::ModifyTable(modifications.into_iter().next().unwrap()),
        _ => SqlCommand::ModifyTables(modifications),
    }
}

fn bulk_insert_target(sql: &str, dialect: &dyn Dialect) -> Option<TableModification> {
    let prefix = simple_bulk_values_prefix(sql)?;
    let statements = Parser::parse_sql(dialect, prefix).ok()?;
    let [statement @ Statement::Insert(insert)] = statements.as_slice() else {
        return None;
    };
    let query = insert.source.as_ref()?;
    if insert.on.is_some()
        || query.with.is_some()
        || !matches!(query.body.as_ref(), SetExpr::Values(_))
    {
        return None;
    }
    extract_modified_table(statement)
}

// For a bare INSERT ... VALUES list, parse only the header and first tuple
// after verifying the remaining tuples. Keep SQL with expressions, escapes,
// conflict clauses or multiple statements on the general parser.
fn simple_bulk_values_prefix(sql: &str) -> Option<&str> {
    let sql = sql.trim_ascii();
    let bytes = sql.as_bytes();
    if bytes.len() < 128
        || !bytes[..6].eq_ignore_ascii_case(b"insert")
        || !bytes[6].is_ascii_whitespace()
    {
        return None;
    }

    let values = bytes.windows(6).enumerate().find_map(|(index, word)| {
        (word.eq_ignore_ascii_case(b"values")
            && index > 0
            && (bytes[index - 1].is_ascii_whitespace() || bytes[index - 1] == b')')
            && bytes
                .get(index + 6)
                .is_some_and(|byte| byte.is_ascii_whitespace() || *byte == b'('))
        .then_some(index + 6)
    })?;
    let first = literal_tuple(&sql[values..])?;
    let mut rest = first.trim_ascii_start().strip_prefix(',')?;
    loop {
        rest = literal_tuple(rest)?.trim_ascii_start();
        if let Some(next) = rest.strip_prefix(',') {
            rest = next;
        } else {
            return matches!(rest, "" | ";").then(|| &sql[..sql.len() - first.len()]);
        }
    }
}

fn literal_tuple(input: &str) -> Option<&str> {
    let mut rest = input.trim_ascii_start().strip_prefix('(')?;
    loop {
        rest = literal_value(rest.trim_ascii_start())?.trim_ascii_start();
        if let Some(next) = rest.strip_prefix(',') {
            rest = next;
        } else {
            return rest.strip_prefix(')');
        }
    }
}

fn literal_value(input: &str) -> Option<&str> {
    if let Some(mut quoted) = input.strip_prefix('\'') {
        loop {
            let end = quoted.find(['\'', '\\', '\0'])?;
            let remaining = quoted.get(end..)?.strip_prefix('\'')?;
            if let Some(escaped) = remaining.strip_prefix('\'') {
                quoted = escaped;
            } else {
                return Some(remaining);
            }
        }
    }

    let end = input.find(|ch: char| ch.is_ascii_whitespace() || matches!(ch, ',' | ')'))?;
    let token = &input[..end];
    let keyword = ["NULL", "TRUE", "FALSE", "DEFAULT"]
        .iter()
        .any(|word| token.eq_ignore_ascii_case(word));
    let number = token
        .bytes()
        .all(|byte| byte.is_ascii_digit() || b"+-.eE".contains(&byte))
        && token.parse::<f64>().is_ok();
    (keyword || number).then(|| &input[end..])
}

fn may_modify(sql: &str) -> bool {
    if is_single_select(sql) {
        return false;
    }

    let bytes = sql.as_bytes();
    let mut token_start = None;

    for (index, byte) in bytes.iter().copied().enumerate() {
        if byte.is_ascii_alphanumeric() || byte == b'_' {
            token_start.get_or_insert(index);
        } else if let Some(start) = token_start.take() {
            if is_modifying_keyword(&bytes[start..index]) {
                return true;
            }
        }
    }

    token_start
        .map(|start| is_modifying_keyword(&bytes[start..]))
        .unwrap_or(false)
}

// A plain SELECT cannot contain a top-level DML statement. This is only
// a fast rejection: ambiguous quoting, comments and additional statements
// stay on the conservative keyword scan.
fn is_single_select(sql: &str) -> bool {
    let sql = sql.trim_ascii();
    let bytes = sql.as_bytes();
    if bytes.len() <= 6
        || !bytes[..6].eq_ignore_ascii_case(b"select")
        || !(bytes[6].is_ascii_whitespace() || bytes[6] == b'(')
    {
        return false;
    }

    let mut rest = &bytes[6..];
    while let Some((&byte, remaining)) = rest.split_first() {
        match byte {
            b'\'' | b'"' | b'`' => {
                let Some(after_quote) = after_select_quote(remaining, byte) else {
                    return false;
                };
                rest = after_quote;
            }
            b';' => return remaining.iter().all(u8::is_ascii_whitespace),
            b'$' if remaining.first().is_some_and(u8::is_ascii_digit) => rest = remaining,
            b'$' | b'#' | b'\\' | 0 => return false,
            b'-' if remaining.starts_with(b"-") => return false,
            b'/' if remaining.starts_with(b"*") => return false,
            _ => rest = remaining,
        }
    }
    true
}

fn after_select_quote(mut rest: &[u8], quote: u8) -> Option<&[u8]> {
    loop {
        let index = rest
            .iter()
            .position(|&byte| byte == quote || byte == b'\\' || byte == 0)?;
        if rest[index] != quote {
            return None;
        }
        rest = &rest[index + 1..];
        if rest.first() == Some(&quote) {
            rest = &rest[1..];
        } else {
            return Some(rest);
        }
    }
}

fn is_modifying_keyword(token: &[u8]) -> bool {
    [
        b"insert".as_slice(),
        b"update",
        b"delete",
        b"truncate",
        b"replace",
        b"prepare",
        b"execute",
        b"deallocate",
        b"discard",
        b"merge",
        b"copy",
        b"load",
    ]
    .iter()
    .any(|keyword| token.eq_ignore_ascii_case(keyword))
}

// sqlparser supports PREPARE ... AS, but MySQL embeds SQL in a string.
// Split tokens so semicolons in strings and comments stay inside the statement.
fn mysql_prepared_batch(sql: &str, prepared: &mut SqlStatements) -> Vec<TableModification> {
    let Ok(mut tokens) = Tokenizer::new(&MySqlDialect {}, sql).tokenize() else {
        return Vec::new();
    };
    tokens.retain(|t| !matches!(t, Token::Whitespace(_)));
    let parts = tokens
        .split(|token| *token == Token::SemiColon)
        .filter(|part| !part.is_empty());
    if !parts
        .clone()
        .any(|part| mysql_prepare_source(part).is_some())
    {
        return Vec::new();
    }
    let mut modifications = Vec::new();
    for part in parts {
        if let Some((name, source)) = mysql_prepare_source(part) {
            mysql_prepare(name, source, prepared);
            continue;
        }
        let mut parser = Parser::new(&MySqlDialect {}).with_tokens(part.to_vec());
        if let Ok(statements) = parser.parse_statements() {
            for statement in statements {
                modifications.extend(match sql_action(&statement) {
                    Some(action) => action.apply(prepared),
                    None => targets(&statement),
                });
            }
        }
    }
    modifications
}

fn mysql_prepare_source(tokens: &[Token]) -> Option<(&str, &Token)> {
    let [Token::Word(command), Token::Word(name), Token::Word(from), source] = tokens else {
        return None;
    };
    if command.value.eq_ignore_ascii_case("prepare") && from.value.eq_ignore_ascii_case("from") {
        Some((&name.value, source))
    } else {
        None
    }
}

fn mysql_prepare(name: &str, source: &Token, prepared: &mut SqlStatements) {
    let key = name.to_lowercase();
    prepared.remove(&key);
    if let Token::SingleQuotedString(body) | Token::DoubleQuotedString(body) = source {
        if let Ok(stmts) = Parser::parse_sql(&MySqlDialect {}, body) {
            prepared.insert(key, stmts.iter().flat_map(targets).collect());
        }
    }
}

fn statement_name(name: &sqlparser::ast::Ident) -> String {
    if name.quote_style == Some('"') {
        name.value.clone()
    } else {
        name.value.to_lowercase()
    }
}

#[derive(Debug, Clone)]
pub enum SqlAction {
    Clear,
    Deallocate(String),
    Execute(String),
    Prepare(String, Vec<TableModification>),
}

impl SqlAction {
    pub(crate) fn apply(self, prepared: &mut SqlStatements) -> Vec<TableModification> {
        match self {
            Self::Clear => prepared.clear(),
            Self::Deallocate(name) => {
                prepared.remove(&name);
            }
            Self::Execute(name) => return prepared.get(&name).cloned().unwrap_or_default(),
            Self::Prepare(name, tables) => {
                prepared.insert(name, tables);
            }
        }
        Vec::new()
    }
}

fn sql_action(stmt: &Statement) -> Option<SqlAction> {
    match stmt {
        Statement::Prepare {
            name, statement, ..
        } => Some(SqlAction::Prepare(statement_name(name), targets(statement))),
        Statement::Discard {
            object_type: sqlparser::ast::DiscardObject::ALL,
        } => Some(SqlAction::Clear),
        Statement::Deallocate { name, .. }
            if name.quote_style.is_none() && name.value.eq_ignore_ascii_case("all") =>
        {
            Some(SqlAction::Clear)
        }
        Statement::Deallocate { name, .. } => Some(SqlAction::Deallocate(statement_name(name))),
        Statement::Execute {
            name: Some(name), ..
        } => Some(SqlAction::Execute(statement_name(
            name.0.first()?.as_ident()?,
        ))),
        _ => None,
    }
}

fn targets(stmt: &Statement) -> Vec<TableModification> {
    if let Statement::Truncate(truncate) = stmt {
        return truncate
            .table_names
            .iter()
            .filter_map(|target| extract_table_info(&target.name))
            .map(|table| TableModification {
                table,
                requires_restore: true,
                restore_all_dependents: matches!(
                    truncate.cascade,
                    Some(sqlparser::ast::CascadeOption::Cascade)
                ),
            })
            .collect();
    }
    extract_modified_table(stmt).into_iter().collect()
}

fn extract_modified_table(stmt: &Statement) -> Option<TableModification> {
    match stmt {
        Statement::Insert(insert) => match &insert.table {
            TableObject::TableName(name) => extract_table_info(name).map(|table| {
                TableModification {
                    table,
                    // UPSERT and REPLACE may mutate an existing fixture row.
                    requires_restore: insert.on.is_some() || insert.replace_into,
                    restore_all_dependents: false,
                }
            }),
            TableObject::TableFunction(_) | TableObject::TableQuery(_) => None,
        },

        Statement::Update(update) => {
            // table is a TableWithJoins, get the main table
            match &update.table.relation {
                sqlparser::ast::TableFactor::Table { name, .. } => {
                    extract_table_info(name).map(restorable)
                }
                _ => None,
            }
        }

        Statement::Delete(delete) => {
            // from is a FromTable enum
            match &delete.from {
                FromTable::WithFromKeyword(tables) => {
                    tables.first().and_then(|twj| match &twj.relation {
                        sqlparser::ast::TableFactor::Table { name, .. } => {
                            extract_table_info(name).map(restorable)
                        }
                        _ => None,
                    })
                }
                FromTable::WithoutKeyword(tables) => {
                    tables.first().and_then(|twj| match &twj.relation {
                        sqlparser::ast::TableFactor::Table { name, .. } => {
                            extract_table_info(name).map(restorable)
                        }
                        _ => None,
                    })
                }
            }
        }

        Statement::Merge(merge) => match &merge.table {
            sqlparser::ast::TableFactor::Table { name, .. } => {
                extract_table_info(name).map(restorable)
            }
            _ => None,
        },
        Statement::Copy {
            source: sqlparser::ast::CopySource::Table { table_name, .. },
            to: false,
            ..
        } => extract_table_info(table_name).map(|table| TableModification {
            table,
            requires_restore: false,
            restore_all_dependents: false,
        }),

        // Handle CTEs: WITH ... INSERT/UPDATE/DELETE
        // These may be parsed as a Query with a body containing the DML statement
        Statement::Query(query) => {
            // Check if the query body is an Insert/Update/Delete
            extract_from_set_expr(&query.body)
        }

        _ => None,
    }
}

fn restorable(table: TableInfo) -> TableModification {
    TableModification {
        table,
        requires_restore: true,
        restore_all_dependents: false,
    }
}

fn extract_from_set_expr(expr: &SetExpr) -> Option<TableModification> {
    match expr {
        SetExpr::Insert(stmt) => extract_modified_table(stmt),
        SetExpr::Update(stmt) => extract_modified_table(stmt),
        SetExpr::Delete(stmt) => extract_modified_table(stmt),
        // For other SetExpr variants (Select, Values, etc.), we don't track
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper to create a single-part table (no schema)
    fn table(name: &str, quoted: bool) -> SqlCommand {
        modification(name, quoted, false)
    }

    fn restore_table(name: &str, quoted: bool) -> SqlCommand {
        modification(name, quoted, true)
    }

    fn modification(name: &str, quoted: bool, requires_restore: bool) -> SqlCommand {
        SqlCommand::ModifyTable(TableModification {
            table: TableInfo {
                parts: vec![TableNamePart {
                    name: name.to_string(),
                    was_quoted: quoted,
                }],
            },
            requires_restore,
            restore_all_dependents: false,
        })
    }

    /// Helper to create a two-part table (schema.table)
    fn schema_table(
        schema: &str,
        schema_quoted: bool,
        table: &str,
        table_quoted: bool,
    ) -> SqlCommand {
        SqlCommand::ModifyTable(TableModification {
            table: TableInfo {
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
            },
            requires_restore: false,
            restore_all_dependents: false,
        })
    }

    #[test]
    fn bulk_values_prefix_excludes_conflicts_expressions_and_multiple_statements() {
        let values = ["(1, 'a''b; values', NULL, -2.5, DEFAULT)"; 20].join(",");
        let sql = format!("INSERT INTO \"App\".items VALUES {values};");
        let prefix = simple_bulk_values_prefix(&sql).unwrap();
        assert_eq!(
            prefix,
            "INSERT INTO \"App\".items VALUES (1, 'a''b; values', NULL, -2.5, DEFAULT)"
        );
        assert_eq!(parse_sql(&sql), parse_sql(prefix));

        for extra in [
            " ON CONFLICT DO NOTHING",
            "; DELETE FROM other",
            ", (now())",
            ", (E'escaped')",
            ", ('back\\slash')",
            ", (1, /* comment */ 2)",
        ] {
            let sql = format!("INSERT INTO items VALUES {values}{extra}");
            assert!(simple_bulk_values_prefix(&sql).is_none(), "{extra}");
        }
    }

    #[test]
    fn mysql_writes_use_mysql_quoting_and_comments() {
        for sql in [
            r"INSERT INTO items VALUES ('it\'s')",
            "INSERT INTO items SET id=?",
            "# note\n INSERT INTO items VALUES (1)",
        ] {
            assert_eq!(
                parse_for_connection(sql, true, &mut SqlStatements::new()),
                table("items", false),
                "{sql}"
            );
        }
    }

    #[test]
    fn sql_execute_respects_connection_and_deallocation() {
        let mut statements = SqlStatements::new();
        let prepare = "PREPARE ins(int) AS INSERT INTO items VALUES ($1)";
        assert_eq!(
            parse_for_connection(prepare, false, &mut statements),
            SqlCommand::Other
        );
        assert_eq!(parse_sql("EXECUTE ins(1)"), SqlCommand::Other);
        assert_eq!(
            parse_for_connection("EXECUTE INS(1)", false, &mut statements),
            table("items", false)
        );
        parse_for_connection("DEALLOCATE ins", false, &mut statements);
        assert_eq!(
            parse_for_connection("EXECUTE ins(1)", false, &mut statements),
            SqlCommand::Other
        );
    }

    #[test]
    fn sql_name_is_reusable_after_discard() {
        let mut statements = SqlStatements::new();
        let query = "PREPARE x AS INSERT INTO first_items VALUES (1)";
        parse_for_connection(query, false, &mut statements);
        assert_eq!(
            parse_for_connection("EXECUTE x", false, &mut statements),
            table("first_items", false)
        );
        parse_for_connection("DISCARD ALL", false, &mut statements);
        let replace = "PREPARE x AS DELETE FROM next_items; EXECUTE x";
        assert_eq!(
            parse_for_connection(replace, false, &mut statements),
            restore_table("next_items", false)
        );
    }

    #[test]
    fn mysql_prepared_batch_preserves_literals_and_execution_order() {
        let mut statements = SqlStatements::new();
        let sql="PREPARE x FROM 'INSERT INTO items VALUES (''a;b'')'; /* ; */ EXECUTE x; DEALLOCATE PREPARE x";
        assert_eq!(
            parse_for_connection(sql, true, &mut statements),
            table("items", false)
        );
        assert_eq!(
            parse_for_connection("EXECUTE x", true, &mut statements),
            SqlCommand::Other
        );
    }

    #[test]
    fn copy_direction_and_all_truncate_targets() {
        assert_eq!(parse_sql("COPY items FROM STDIN"), table("items", false));
        assert_eq!(parse_sql("COPY items TO STDOUT"), SqlCommand::Other);
        let SqlCommand::ModifyTables(mods) = parse_sql("TRUNCATE p, q CASCADE") else {
            panic!("missing targets")
        };
        assert_eq!(
            mods.iter().map(|m| m.table.full_name()).collect::<Vec<_>>(),
            ["p", "q"]
        );
        assert!(mods
            .iter()
            .all(|m| m.requires_restore && m.restore_all_dependents));
    }

    #[test]
    fn test_insert() {
        // Unquoted - preserves original case, was_quoted=false
        assert_eq!(
            parse_sql("INSERT INTO users (name) VALUES ('test')"),
            table("users", false)
        );
        // Backtick-quoted (MySQL style)
        assert_eq!(
            parse_sql("insert into `orders` values (1)"),
            table("orders", true)
        );
        // Schema-qualified unquoted
        assert_eq!(
            parse_sql("INSERT INTO mydb.users (name) VALUES ('test')"),
            schema_table("mydb", false, "users", false)
        );
        // Schema-qualified backtick-quoted
        assert_eq!(
            parse_sql("INSERT INTO `mydb`.`users` (name) VALUES ('test')"),
            schema_table("mydb", true, "users", true)
        );
        // Double-quoted (PostgreSQL style)
        assert_eq!(
            parse_sql(r#"INSERT INTO "mydb"."users" (name) VALUES ('test')"#),
            schema_table("mydb", true, "users", true)
        );
        assert_eq!(
            parse_sql(r#"INSERT INTO "MyDB"."Users" (name) VALUES ('test')"#),
            schema_table("MyDB", true, "Users", true)
        );
        // Unquoted with mixed case - preserves original case
        assert_eq!(
            parse_sql("INSERT INTO Users (name) VALUES ('test')"),
            table("Users", false)
        );
        assert_eq!(
            parse_sql("INSERT INTO USERS (name) VALUES ('test')"),
            table("USERS", false)
        );
        // Backtick-quoted preserves case
        assert_eq!(
            parse_sql("INSERT INTO `UserProfiles` (name) VALUES ('test')"),
            table("UserProfiles", true)
        );
        assert_eq!(
            parse_sql("REPLACE INTO users (id) VALUES (1)"),
            restore_table("users", false)
        );
    }

    #[test]
    fn test_partial_quoted_schema() {
        // Only schema quoted
        assert_eq!(
            parse_sql(r#"INSERT INTO "MySchema".users (name) VALUES ('test')"#),
            schema_table("MySchema", true, "users", false)
        );
        // Only table quoted
        assert_eq!(
            parse_sql(r#"INSERT INTO myschema."Users" (name) VALUES ('test')"#),
            schema_table("myschema", false, "Users", true)
        );
    }

    #[test]
    fn test_dot_in_identifier() {
        // Table name containing a dot (must be quoted)
        assert_eq!(
            parse_sql(r#"INSERT INTO "foo.bar" (name) VALUES ('test')"#),
            table("foo.bar", true)
        );
        // Schema + table with dot in table name
        assert_eq!(
            parse_sql(r#"INSERT INTO myschema."table.name" (name) VALUES ('test')"#),
            schema_table("myschema", false, "table.name", true)
        );
    }

    #[test]
    fn test_update() {
        assert_eq!(
            parse_sql("UPDATE users SET name = 'foo'"),
            restore_table("users", false)
        );
    }

    #[test]
    fn test_delete() {
        assert_eq!(
            parse_sql("DELETE FROM users WHERE id = 1"),
            restore_table("users", false)
        );
    }

    #[test]
    fn test_truncate() {
        assert_eq!(
            parse_sql("TRUNCATE TABLE users"),
            restore_table("users", false)
        );
        assert_eq!(parse_sql("TRUNCATE users"), restore_table("users", false));

        let SqlCommand::ModifyTable(modification) = parse_sql("TRUNCATE TABLE users CASCADE")
        else {
            panic!("expected table modification");
        };
        assert!(modification.requires_restore);
        assert!(modification.restore_all_dependents);
    }

    #[test]
    fn test_other() {
        assert_eq!(parse_sql("SELECT * FROM users"), SqlCommand::Other);
        assert_eq!(parse_sql("BEGIN"), SqlCommand::Other);
        assert_eq!(parse_sql("COMMIT"), SqlCommand::Other);
    }

    #[test]
    fn test_multi_statement_tracks_every_modified_table() {
        let SqlCommand::ModifyTables(modifications) = parse_sql(
            "INSERT INTO accounts (id) VALUES (1);\n\
             INSERT INTO profiles (id) VALUES (1);\n\
             SELECT * FROM ignored;\n\
             DELETE FROM events WHERE id = 1",
        ) else {
            panic!("expected multiple table modifications");
        };

        assert_eq!(modifications.len(), 3);
        assert_eq!(modifications[0].table.full_name(), "accounts");
        assert_eq!(modifications[1].table.full_name(), "profiles");
        assert_eq!(modifications[2].table.full_name(), "events");
    }

    #[test]
    fn test_modification_quick_reject() {
        assert!(!may_modify("SELECT id, updated_at FROM users"));
        assert!(!may_modify("BEGIN; SET LOCAL timezone = 'UTC'; COMMIT"));
        assert!(may_modify("SELECT 1; DELETE FROM users WHERE id = 1"));
        assert!(may_modify(
            "WITH stale AS (SELECT id FROM users) UPDATE users SET active = false"
        ));
        assert!(may_modify("/* leading comment */ TrUnCaTe users"));
        assert!(!may_modify("SELECT id FROM users FOR UPDATE"));
        assert!(!may_modify(
            "SELECT REPLACE(description, 'x', 'y') FROM users"
        ));
        assert!(!may_modify(
            "SELECT 'it''s a; delete', load, copy FROM users;"
        ));
        assert!(may_modify("SELECT 'still; safe'; DELETE FROM users"));
        assert!(!may_modify("SELECT id FROM users WHERE id = $1 FOR UPDATE"));
        assert!(may_modify("SELECT $1; DELETE FROM users"));
        assert!(may_modify("SELECT $$text; delete$$"));
        assert!(may_modify("SELECT $body$text; delete$body$"));
        assert!(may_modify("SELECT 1 /* update */"));
        assert_eq!(parse_sql("SELECT 'update'"), SqlCommand::Other);
    }

    #[test]
    fn test_hyphenated_table_names() {
        // Quoted hyphenated names
        assert_eq!(
            parse_sql("INSERT INTO `my-table` (name) VALUES ('test')"),
            table("my-table", true)
        );
        assert_eq!(
            parse_sql(r#"DELETE FROM "user-profiles" WHERE id = 1"#),
            restore_table("user-profiles", true)
        );
        // Schema-qualified with hyphens
        assert_eq!(
            parse_sql("INSERT INTO `my-schema`.`my-table` (name) VALUES ('test')"),
            schema_table("my-schema", true, "my-table", true)
        );
    }

    #[test]
    fn test_cte_insert() {
        // CTE with INSERT
        assert_eq!(
            parse_sql("WITH cte AS (SELECT * FROM src) INSERT INTO dst SELECT * FROM cte"),
            table("dst", false)
        );
    }

    #[test]
    fn test_cte_update() {
        assert_eq!(
            parse_sql("WITH cte AS (SELECT 1 as id) UPDATE users SET name = 'x' WHERE id IN (SELECT id FROM cte)"),
            restore_table("users", false)
        );
    }

    #[test]
    fn test_cte_delete() {
        assert_eq!(
            parse_sql("WITH old AS (SELECT id FROM users WHERE expired) DELETE FROM users WHERE id IN (SELECT id FROM old)"),
            restore_table("users", false)
        );
    }

    #[test]
    fn test_upsert_requires_restore() {
        assert_eq!(
            parse_sql("INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO NOTHING"),
            restore_table("users", false)
        );
        assert_eq!(
            parse_sql("INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE id = 1"),
            restore_table("users", false)
        );
    }

    // Tests for parse_raw_table_name

    fn raw_table(name: &str, quoted: bool) -> TableInfo {
        TableInfo {
            parts: vec![TableNamePart {
                name: name.to_string(),
                was_quoted: quoted,
            }],
        }
    }

    fn raw_schema_table(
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
    fn test_parse_raw_unquoted_postgres() {
        // Unquoted identifiers work the same for both dialects
        assert_eq!(
            parse_raw_table_name("users", QuoteStyle::DoubleQuote),
            raw_table("users", false)
        );
        assert_eq!(
            parse_raw_table_name("Users", QuoteStyle::DoubleQuote),
            raw_table("Users", false)
        );
        assert_eq!(
            parse_raw_table_name("schema.table", QuoteStyle::DoubleQuote),
            raw_schema_table("schema", false, "table", false)
        );
    }

    #[test]
    fn test_parse_raw_unquoted_mysql() {
        assert_eq!(
            parse_raw_table_name("users", QuoteStyle::Backtick),
            raw_table("users", false)
        );
        assert_eq!(
            parse_raw_table_name("schema.table", QuoteStyle::Backtick),
            raw_schema_table("schema", false, "table", false)
        );
    }

    #[test]
    fn test_parse_raw_double_quoted_postgres() {
        // PostgreSQL style - double quotes recognized
        assert_eq!(
            parse_raw_table_name(r#""users""#, QuoteStyle::DoubleQuote),
            raw_table("users", true)
        );
        assert_eq!(
            parse_raw_table_name(r#""Users""#, QuoteStyle::DoubleQuote),
            raw_table("Users", true)
        );
        assert_eq!(
            parse_raw_table_name(r#""schema"."table""#, QuoteStyle::DoubleQuote),
            raw_schema_table("schema", true, "table", true)
        );
    }

    #[test]
    fn test_parse_raw_backtick_quoted_mysql() {
        // MySQL style - backticks recognized
        assert_eq!(
            parse_raw_table_name("`users`", QuoteStyle::Backtick),
            raw_table("users", true)
        );
        assert_eq!(
            parse_raw_table_name("`Users`", QuoteStyle::Backtick),
            raw_table("Users", true)
        );
        assert_eq!(
            parse_raw_table_name("`schema`.`table`", QuoteStyle::Backtick),
            raw_schema_table("schema", true, "table", true)
        );
    }

    #[test]
    fn test_parse_raw_wrong_quote_style_ignored() {
        // PostgreSQL should NOT recognize backticks as quotes
        // Backticks become part of the identifier name
        assert_eq!(
            parse_raw_table_name("`users`", QuoteStyle::DoubleQuote),
            raw_table("`users`", false)
        );

        // MySQL should NOT recognize double quotes as quotes
        // Double quotes become part of the identifier name
        assert_eq!(
            parse_raw_table_name(r#""users""#, QuoteStyle::Backtick),
            raw_table(r#""users""#, false)
        );
    }

    #[test]
    fn test_quote_style_wrong_char() {
        // PostgreSQL uses double quotes, so wrong char is backtick
        assert_eq!(QuoteStyle::DoubleQuote.wrong_char(), '`');
        // MySQL uses backticks, so wrong char is double quote
        assert_eq!(QuoteStyle::Backtick.wrong_char(), '"');
    }

    #[test]
    fn test_quote_style_has_wrong_quotes() {
        // PostgreSQL: backticks are wrong
        assert!(QuoteStyle::DoubleQuote.has_wrong_quotes("`users`"));
        assert!(QuoteStyle::DoubleQuote.has_wrong_quotes("schema.`table`"));
        assert!(!QuoteStyle::DoubleQuote.has_wrong_quotes(r#""users""#));
        assert!(!QuoteStyle::DoubleQuote.has_wrong_quotes("users"));

        // MySQL: double quotes are wrong
        assert!(QuoteStyle::Backtick.has_wrong_quotes(r#""users""#));
        assert!(QuoteStyle::Backtick.has_wrong_quotes(r#"schema."table""#));
        assert!(!QuoteStyle::Backtick.has_wrong_quotes("`users`"));
        assert!(!QuoteStyle::Backtick.has_wrong_quotes("users"));
    }

    #[test]
    fn test_parse_raw_mixed_quoting_postgres() {
        // Schema unquoted, table quoted (PostgreSQL)
        assert_eq!(
            parse_raw_table_name(r#"schema."Table""#, QuoteStyle::DoubleQuote),
            raw_schema_table("schema", false, "Table", true)
        );
        // Schema quoted, table unquoted
        assert_eq!(
            parse_raw_table_name(r#""Schema".table"#, QuoteStyle::DoubleQuote),
            raw_schema_table("Schema", true, "table", false)
        );
    }

    #[test]
    fn test_parse_raw_dot_in_identifier_postgres() {
        // Dot inside quoted identifier - must not split
        assert_eq!(
            parse_raw_table_name(r#""table.with.dots""#, QuoteStyle::DoubleQuote),
            raw_table("table.with.dots", true)
        );
        // Schema + table with dot in table name
        assert_eq!(
            parse_raw_table_name(r#"myschema."table.name""#, QuoteStyle::DoubleQuote),
            raw_schema_table("myschema", false, "table.name", true)
        );
    }

    #[test]
    fn test_parse_raw_escaped_quotes_postgres() {
        // PostgreSQL escaped quote: "" inside double quotes
        assert_eq!(
            parse_raw_table_name(r#""table""name""#, QuoteStyle::DoubleQuote),
            raw_table(r#"table"name"#, true)
        );
    }

    #[test]
    fn test_parse_raw_escaped_quotes_mysql() {
        // MySQL escaped backtick: `` inside backticks
        assert_eq!(
            parse_raw_table_name("`table``name`", QuoteStyle::Backtick),
            raw_table("table`name", true)
        );
    }

    #[test]
    fn test_parse_raw_whitespace_handling() {
        // Whitespace outside quotes should be ignored
        assert_eq!(
            parse_raw_table_name("  users  ", QuoteStyle::DoubleQuote),
            raw_table("users", false)
        );
        // Whitespace inside quotes is preserved
        assert_eq!(
            parse_raw_table_name(r#""  users  ""#, QuoteStyle::DoubleQuote),
            raw_table("  users  ", true)
        );
    }

    #[test]
    fn test_parse_raw_full_name() {
        let info = parse_raw_table_name(r#""MySchema"."MyTable""#, QuoteStyle::DoubleQuote);
        assert_eq!(info.full_name(), "MySchema.MyTable");

        let info = parse_raw_table_name("schema.table", QuoteStyle::DoubleQuote);
        assert_eq!(info.full_name(), "schema.table");
    }

    #[test]
    fn test_parse_raw_empty_and_degenerate_names() {
        assert_eq!(
            parse_raw_table_name("", QuoteStyle::DoubleQuote),
            TableInfo { parts: vec![] }
        );
        assert_eq!(
            parse_raw_table_name("   ", QuoteStyle::DoubleQuote),
            TableInfo { parts: vec![] }
        );
        assert_eq!(
            parse_raw_table_name(".", QuoteStyle::DoubleQuote),
            raw_table(".", false)
        );
        assert_eq!(
            parse_raw_table_name(r#""""#, QuoteStyle::DoubleQuote),
            raw_table("", true)
        );
        assert_eq!(
            parse_raw_table_name(r#""unterminated"#, QuoteStyle::DoubleQuote),
            raw_table("unterminated", true)
        );
    }
}
