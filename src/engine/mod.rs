pub mod mysql;
pub mod postgres;

use std::borrow::Cow;
use std::io;
use std::ops::Range;

use async_trait::async_trait;
use tokio::io::{AsyncRead, AsyncReadExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

/// Buffered reader type for client protocol message reading
pub type BufferedReader = BufReader<OwnedReadHalf>;

/// Buffered reader type for upstream
pub type UpstreamReader = BufReader<OwnedReadHalf>;

use crate::pk_cache::{PkCache, PkColumnInfo, TableBaseline};
use crate::sql_parser::SqlAction;

/// Append exactly one payload, without zero-filling or consuming the next header.
pub(super) async fn read_wire_payload<R: AsyncRead + Unpin>(
    reader: &mut R,
    buffer: &mut Vec<u8>,
    length: usize,
) -> io::Result<()> {
    buffer.reserve(length);
    let mut payload = reader.take(length as u64);
    while payload.limit() > 0 {
        if payload.read_buf(buffer).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    Ok(())
}

/// What the client intends to do with this message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientIntent {
    /// PostgreSQL CopyDone or CopyFail.
    CopyEnd,
    /// PostgreSQL extended-query boundary.
    Sync,
    /// Execute a text query directly.
    Query { sql: MessageText },
    /// Prepare a statement for later execution.
    Prepare { name: MessageText, sql: MessageText },
    /// Bind parameters to a prepared statement, creating a portal.
    Bind {
        portal: MessageText,
        statement: MessageText,
    },
    /// Execute a prepared statement or portal.
    Execute { id: MessageText },
    /// MySQL binary protocol statement ID.
    ExecuteId(u32),
    /// Close a statement or portal.
    Close(CloseTarget),
    /// Other messages we don't need to track.
    Other,
}

/// Text carried by a protocol message.
///
/// Protocol parsers can retain a byte range into the message's raw buffer
/// instead of allocating and copying a `String` for every frame. `Owned` is
/// available for values decoded from binary fields, such as MySQL statement
/// IDs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageText {
    Raw(Range<usize>),
    Owned(String),
}

/// What the server is responding with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerIntent {
    /// PostgreSQL CommandComplete, EmptyQueryResponse or PortalSuspended.
    CommandComplete,
    /// PostgreSQL ReadyForQuery.
    Ready,
    /// Successful PostgreSQL Close response.
    CloseComplete,
    /// Successful prepare response.
    PrepareOk { stmt_id: Option<u32> },
    /// Error response.
    Error,
    /// Other messages we don't need to track.
    Other,
}

/// Target of a Close operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloseTarget {
    Statement(String),
    Portal(String),
}

/// A protocol message read from the wire.
pub struct Message<I> {
    /// Raw bytes (header + payload) for forwarding.
    raw: Vec<u8>,
    /// The intent parsed from this message.
    intent: I,
}

impl<I> Message<I> {
    pub fn new(raw: Vec<u8>, intent: I) -> Self {
        Self { raw, intent }
    }

    pub fn raw(&self) -> &[u8] {
        &self.raw
    }

    pub fn intent(&self) -> &I {
        &self.intent
    }

    pub fn text<'a>(&'a self, text: &'a MessageText) -> Option<&'a str> {
        match text {
            MessageText::Raw(range) => std::str::from_utf8(self.raw.get(range.clone())?).ok(),
            MessageText::Owned(value) => Some(value),
        }
    }

    pub fn into_raw(self) -> Vec<u8> {
        self.raw
    }

    pub fn into_intent(self) -> I {
        self.intent
    }
}

/// Message from client to server.
pub type ClientMessage = Message<ClientIntent>;
/// Message from server to client.
pub type ServerMessage = Message<ServerIntent>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatabaseType {
    MySQL,
    PostgreSQL,
}

impl DatabaseType {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::MySQL => "mysql",
            Self::PostgreSQL => "postgres",
        }
    }

    pub fn default_port(&self) -> u16 {
        match self {
            DatabaseType::MySQL => 3306,
            DatabaseType::PostgreSQL => 5432,
        }
    }

    pub fn default_listen_port(&self) -> u16 {
        match self {
            DatabaseType::MySQL => 13306,
            DatabaseType::PostgreSQL => 15432,
        }
    }

    pub fn default_upstream(&self) -> String {
        format!("127.0.0.1:{}", self.default_port())
    }

    pub fn connection_url(
        &self,
        user: &str,
        password: &str,
        upstream: &str,
        database: &str,
    ) -> String {
        let user = url_component(user);
        let password = url_component(password);
        let database = url_component(database);
        match self {
            DatabaseType::MySQL => {
                format!("mysql://{}:{}@{}/{}", user, password, upstream, database)
            }
            DatabaseType::PostgreSQL => format!(
                "postgresql://{}:{}@{}/{}",
                user, password, upstream, database
            ),
        }
    }
}

fn url_component(value: &str) -> String {
    use std::fmt::Write;
    let mut encoded = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            encoded.push(byte as char);
        } else {
            write!(encoded, "%{byte:02X}").unwrap();
        }
    }
    encoded
}

#[test]
fn credentials_round_trip_through_both_drivers() {
    let password = "p@ss/w#rd%:&+ あ";
    let url = |engine: DatabaseType| engine.connection_url("user", password, "localhost", "test");
    let mysql = mysql_async::Opts::from_url(&url(DatabaseType::MySQL)).unwrap();
    assert_eq!(mysql.pass(), Some(password));
    let pg = url(DatabaseType::PostgreSQL)
        .parse::<tokio_postgres::Config>()
        .unwrap();
    assert_eq!(pg.get_password(), Some(password.as_bytes()));
}

#[derive(Debug)]
pub enum ProtocolError {
    Io(io::Error),
    InvalidPacket(String),
    ConnectionClosed,
}

impl From<io::Error> for ProtocolError {
    fn from(e: io::Error) -> Self {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            ProtocolError::ConnectionClosed
        } else {
            ProtocolError::Io(e)
        }
    }
}

impl std::fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProtocolError::Io(e) => write!(f, "IO error: {}", e),
            ProtocolError::InvalidPacket(msg) => write!(f, "Invalid packet: {}", msg),
            ProtocolError::ConnectionClosed => write!(f, "Connection closed"),
        }
    }
}

impl std::error::Error for ProtocolError {}

pub type ProtocolResult<T> = Result<T, ProtocolError>;

/// Maximum allowed payload size (64 MB).
pub const MAX_PAYLOAD_SIZE: usize = 64 * 1024 * 1024;

/// Result of client handshake - may contain bytes that need to be forwarded.
pub struct HandshakeResult {
    /// Raw bytes that should be forwarded to upstream (e.g., startup message after SSL negotiation).
    pub forward_bytes: Option<Vec<u8>>,
}

impl HandshakeResult {
    pub fn empty() -> Self {
        Self {
            forward_bytes: None,
        }
    }

    pub fn with_forward(bytes: Vec<u8>) -> Self {
        Self {
            forward_bytes: Some(bytes),
        }
    }
}

#[doc(hidden)]
#[derive(Clone, Copy)]
pub enum BuiltInWireProtocol {
    MySql,
    Postgres,
}

#[async_trait]
pub trait WireProtocol: Send + Sync {
    #[doc(hidden)]
    fn built_in(&self) -> Option<BuiltInWireProtocol> {
        None
    }

    /// Handle protocol-specific handshake (e.g., SSL negotiation for PostgreSQL).
    /// This is called at the start of a client connection before entering the main loop.
    /// Default implementation does nothing.
    /// Returns any bytes that should be forwarded to upstream (e.g., startup message).
    async fn handle_client_handshake(
        &self,
        _client_read: &mut OwnedReadHalf,
        _client_write: &mut OwnedWriteHalf,
    ) -> ProtocolResult<HandshakeResult> {
        Ok(HandshakeResult::empty())
    }

    /// Read a client-to-server message from the wire.
    async fn read_client_message(
        &self,
        reader: &mut BufferedReader,
        session_key: &str,
    ) -> ProtocolResult<ClientMessage>;

    /// Read a message using storage returned by an earlier read when supported.
    async fn read_client_message_reusing(
        &self,
        reader: &mut BufferedReader,
        session_key: &str,
        _buffer: Vec<u8>,
    ) -> ProtocolResult<ClientMessage> {
        self.read_client_message(reader, session_key).await
    }

    /// Whether this client message may be held briefly and written together
    /// with an already-buffered following message. Protocols default to
    /// forwarding every message immediately.
    fn client_message_is_batchable(&self, _message: &ClientMessage) -> bool {
        false
    }

    /// Whether `buffer` contains one complete additional client message.
    /// This must not wait for more socket data: batching is only an
    /// optimization for messages that arrived in the same buffered read.
    fn has_complete_buffered_client_message(&self, _buffer: &[u8]) -> bool {
        false
    }

    /// Read a server-to-client message from the wire.
    async fn read_server_message(
        &self,
        reader: &mut UpstreamReader,
        session_key: &str,
    ) -> ProtocolResult<ServerMessage>;

    /// Read a message using storage returned by an earlier read when supported.
    async fn read_server_message_reusing(
        &self,
        reader: &mut UpstreamReader,
        session_key: &str,
        _buffer: Vec<u8>,
    ) -> ProtocolResult<ServerMessage> {
        self.read_server_message(reader, session_key).await
    }

    /// Whether `buffer` contains one complete additional server message.
    /// Implementations may use this to coalesce messages that already arrived
    /// together without delaying forwarding for more socket data.
    fn has_complete_buffered_server_message(&self, _buffer: &[u8]) -> bool {
        false
    }

    /// Create a new connection-local state for tracking prepared statements.
    fn create_connection_state(&self) -> Box<dyn ConnectionState>;

    /// Get the quote style used by this dialect.
    /// PostgreSQL uses double quotes, MySQL uses backticks.
    fn quote_style(&self) -> crate::sql_parser::QuoteStyle;

    /// Normalize a table name for storage, handling per-part quote status.
    fn normalize_table_name(&self, info: &crate::sql_parser::TableInfo) -> String;

    /// Normalize a raw table name string (e.g., "locales" or "schema.table").
    /// Used for normalizing except_tables keys to match touched_tables format.
    fn normalize_raw_table_name(&self, raw: &str) -> String {
        let info = crate::sql_parser::parse_raw_table_name(raw, self.quote_style());
        self.normalize_table_name(&info)
    }
}

#[async_trait]
pub trait QueryExecutor: Send + Sync {
    async fn table_aliases(
        &self,
        _url: &str,
        _tables: &[String],
        _path: Option<&str>,
    ) -> anyhow::Result<Vec<(String, String)>> {
        Ok(Vec::new())
    }

    /// Delete all rows from the specified tables.
    async fn cleanup_tables(
        &self,
        connection_url: &str,
        tables: &[String],
        search_path: Option<&str>,
    ) -> anyhow::Result<()>;

    /// List all tables in the database (excluding system tables).
    /// For PostgreSQL, respects search_path.
    async fn list_tables(
        &self,
        connection_url: &str,
        search_path: Option<&str>,
    ) -> anyhow::Result<Vec<String>>;

    /// Get primary key column information for a table.
    /// Returns empty Vec if table has no primary key.
    async fn get_pk_columns(
        &self,
        connection_url: &str,
        table: &str,
        search_path: Option<&str>,
    ) -> anyhow::Result<Vec<PkColumnInfo>>;

    /// Cache the baseline PK values for a table.
    /// Used to preserve seed data during cleanup.
    async fn cache_table_baseline(
        &self,
        connection_url: &str,
        table: &str,
        pk_columns: &[PkColumnInfo],
        search_path: Option<&str>,
    ) -> anyhow::Result<TableBaseline>;

    /// Cache baseline primary keys for multiple tables.
    ///
    /// Engines may override this to reduce database round trips. The default
    /// preserves the per-table behavior used by MySQL and third-party
    /// executors.
    async fn cache_tables_baseline(
        &self,
        connection_url: &str,
        tables: &[String],
        search_path: Option<&str>,
    ) -> anyhow::Result<PkCache> {
        let mut cache = PkCache::new();
        for table in tables {
            let pk_columns = self
                .get_pk_columns(connection_url, table, search_path)
                .await?;
            if pk_columns.is_empty() {
                continue;
            }
            let baseline = self
                .cache_table_baseline(connection_url, table, &pk_columns, search_path)
                .await?;
            cache.insert(table.clone(), baseline);
        }
        Ok(cache)
    }

    /// Clean up tables using PK cache (delete only rows not in baseline).
    /// Tables without PK cache entry will be skipped.
    async fn cleanup_with_pk_cache(
        &self,
        connection_url: &str,
        tables: &[String],
        pk_cache: &PkCache,
        search_path: Option<&str>,
    ) -> anyhow::Result<()>;

    /// Clean ordinary and baseline-preserving tables as one cleanup unit.
    ///
    /// Executors can override this to reuse a connection and batch both
    /// classes together. The default preserves the existing sequential
    /// behavior for engines without a combined implementation.
    async fn cleanup_tables_and_pk_cache(
        &self,
        connection_url: &str,
        tables: &[String],
        pk_tables: &[String],
        pk_cache: &PkCache,
        search_path: Option<&str>,
    ) -> anyhow::Result<()> {
        self.cleanup_tables(connection_url, tables, search_path)
            .await?;
        self.cleanup_with_pk_cache(connection_url, pk_tables, pk_cache, search_path)
            .await
    }

    /// Release connection state associated with a deleted session.
    async fn release_connection(&self, _connection_url: &str, _search_path: Option<&str>) {}
}

pub trait SqlDialect: Send + Sync {
    /// Get the quote style used by this dialect.
    /// PostgreSQL uses double quotes, MySQL uses backticks.
    fn quote_style(&self) -> crate::sql_parser::QuoteStyle;

    /// Quote a single identifier (no dots).
    fn quote_single_identifier(&self, identifier: &str) -> String;

    /// Normalize and quote a table name from TableInfo.
    /// Each part is normalized according to database rules (e.g., lowercase for unquoted in PostgreSQL).
    /// Returns a properly quoted string ready for SQL (e.g., "schema"."table").
    fn normalize_and_quote_table(&self, info: &crate::sql_parser::TableInfo) -> String;

    /// SQL to disable foreign key checks for the session, if supported.
    fn disable_fk_checks(&self) -> Option<&'static str>;

    /// SQL to enable foreign key checks for the session, if supported.
    fn enable_fk_checks(&self) -> Option<&'static str>;

    /// SQL to disable triggers for a specific table, if supported.
    /// The table parameter is already normalized and quoted.
    fn disable_triggers_for_table(&self, _quoted_table: &str) -> Option<String> {
        None
    }

    /// SQL to enable triggers for a specific table, if supported.
    /// The table parameter is already normalized and quoted.
    fn enable_triggers_for_table(&self, _quoted_table: &str) -> Option<String> {
        None
    }

    /// SQL to delete all rows from a table.
    /// The table parameter is already normalized and quoted.
    fn delete_from_table(&self, quoted_table: &str) -> String {
        format!("DELETE FROM {}", quoted_table)
    }
}

/// Data needed to track one modifying prepared statement.
#[derive(Debug, Clone)]
pub struct PreparedModification {
    pub additional_tables: Vec<String>,
    pub table: String,
    pub requires_restore: bool,
    pub restore_all_dependents: bool,
}

/// Connection-local state for tracking prepared statements.
pub trait ConnectionState: Send {
    fn on_sql_query(&mut self, _actions: Vec<(usize, SqlAction)>) {}
    fn on_sql_parse(&mut self, _name: String, _action: SqlAction) {}
    fn on_portal_execute(&mut self, _portal: &str) {}
    fn on_command_complete(&mut self) -> Option<PreparedModification> {
        None
    }

    fn on_copy_end(&mut self, _ignored_syncs: u64) {}
    fn on_sync(&mut self) {}
    fn on_ready(&mut self) {}
    fn on_prepare_tables(
        &mut self,
        name: String,
        mut tables: Vec<String>,
        restore: bool,
        cascade: bool,
    ) {
        self.on_prepare_with_restore(name, tables.pop(), restore, cascade);
    }

    /// Called when a prepare request is received from the client.
    /// `table` is Some if the statement modifies a table, None otherwise.
    fn on_prepare(&mut self, stmt_name: String, table: Option<String>);

    /// Called for a modifying prepare that may need fixture baseline restore.
    /// Implementations that do not distinguish modification types can keep the
    /// default behavior.
    fn on_prepare_with_restore(
        &mut self,
        stmt_name: String,
        table: Option<String>,
        _requires_restore: bool,
        _restore_all_dependents: bool,
    ) {
        self.on_prepare(stmt_name, table);
    }

    /// Called when a bind message is received (portal -> statement mapping).
    fn on_bind(&mut self, portal: &str, statement: &str);

    /// Called when a successful prepare response is received.
    fn on_prepare_ok(&mut self, stmt_id: Option<String>);

    fn on_prepare_response(&mut self, id: Option<u32>) {
        self.on_prepare_ok(id.map(|id| id.to_string()));
    }

    fn lookup_execute_id(&self, id: u32) -> Option<Cow<'_, PreparedModification>> {
        self.lookup_execute_modification(&id.to_string())
    }

    /// Called when an error response is received for a pending prepare.
    fn on_prepare_error(&mut self);

    /// Look up all tracking metadata together when the protocol stores it that way.
    fn lookup_execute_modification(&self, id: &str) -> Option<Cow<'_, PreparedModification>> {
        Some(Cow::Owned(PreparedModification {
            additional_tables: Vec::new(),
            table: self.lookup_execute_table(id)?,
            requires_restore: self.lookup_execute_requires_restore(id),
            restore_all_dependents: self.lookup_execute_restore_all_dependents(id),
        }))
    }

    /// Look up the table name for an execute request.
    fn lookup_execute_table(&self, id: &str) -> Option<String>;

    /// Whether executing this prepared statement may update/delete existing rows.
    fn lookup_execute_requires_restore(&self, _id: &str) -> bool {
        false
    }

    /// Whether this statement can mutate all referencing tables regardless of
    /// their configured FK action (TRUNCATE ... CASCADE).
    fn lookup_execute_restore_all_dependents(&self, _id: &str) -> bool {
        false
    }

    /// Close a statement or portal.
    fn close(&mut self, target: CloseTarget);

    /// Check if there are pending prepare requests waiting for response.
    fn has_pending_prepares(&self) -> bool;

    /// Whether any prepared statement can currently modify a tracked table.
    /// Protocols that cannot answer cheaply must retain the conservative true.
    fn has_modifying_statements(&self) -> bool {
        true
    }
}
