use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

/// Timeout for client handshake (SSL/GSSENC negotiation)
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

const IO_SIZE_BUCKET_LABELS: [&str; 6] =
    ["1-64B", "65-256B", "257B-1KiB", "1-4KiB", "4-8KiB", ">8KiB"];

fn io_size_bucket(size: usize) -> usize {
    match size {
        0..=64 => 0,
        65..=256 => 1,
        257..=1024 => 2,
        1025..=4096 => 3,
        4097..=8192 => 4,
        _ => 5,
    }
}

struct IoStats {
    poll_read: AtomicU64,
    read_ready: AtomicU64,
    read_pending: AtomicU64,
    read_eof: AtomicU64,
    read_bytes: AtomicU64,
    read_sizes: [AtomicU64; 6],
    poll_write: AtomicU64,
    write_ready: AtomicU64,
    write_pending: AtomicU64,
    write_partial: AtomicU64,
    write_requested_bytes: AtomicU64,
    write_bytes: AtomicU64,
    write_sizes: [AtomicU64; 6],
    poll_flush: AtomicU64,
    flush_pending: AtomicU64,
}

impl IoStats {
    fn new() -> Self {
        Self {
            poll_read: AtomicU64::new(0),
            read_ready: AtomicU64::new(0),
            read_pending: AtomicU64::new(0),
            read_eof: AtomicU64::new(0),
            read_bytes: AtomicU64::new(0),
            read_sizes: std::array::from_fn(|_| AtomicU64::new(0)),
            poll_write: AtomicU64::new(0),
            write_ready: AtomicU64::new(0),
            write_pending: AtomicU64::new(0),
            write_partial: AtomicU64::new(0),
            write_requested_bytes: AtomicU64::new(0),
            write_bytes: AtomicU64::new(0),
            write_sizes: std::array::from_fn(|_| AtomicU64::new(0)),
            poll_flush: AtomicU64::new(0),
            flush_pending: AtomicU64::new(0),
        }
    }

    fn format_sizes(sizes: &[AtomicU64; 6]) -> String {
        IO_SIZE_BUCKET_LABELS
            .iter()
            .zip(sizes)
            .map(|(label, count)| format!("{}={}", label, count.load(Ordering::Relaxed)))
            .collect::<Vec<_>>()
            .join(",")
    }
}

/// A reader wrapper that counts bytes and read operations (for benchmarking)
struct CountingReader<R> {
    inner: R,
    stats: Arc<IoStats>,
}

impl<R> CountingReader<R> {
    fn new(inner: R, stats: Arc<IoStats>) -> Self {
        Self { inner, stats }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for CountingReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.stats.poll_read.fetch_add(1, Ordering::Relaxed);
        let before = buf.filled().len();
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        match &result {
            Poll::Ready(Ok(())) => {
                self.stats.read_ready.fetch_add(1, Ordering::Relaxed);
                let n = buf.filled().len() - before;
                if n == 0 {
                    self.stats.read_eof.fetch_add(1, Ordering::Relaxed);
                } else {
                    self.stats.read_bytes.fetch_add(n as u64, Ordering::Relaxed);
                    self.stats.read_sizes[io_size_bucket(n)].fetch_add(1, Ordering::Relaxed);
                }
            }
            Poll::Pending => {
                self.stats.read_pending.fetch_add(1, Ordering::Relaxed);
            }
            Poll::Ready(Err(_)) => {}
        }
        result
    }
}

/// A writer wrapper that counts bytes and write operations (for benchmarking)
struct CountingWriter<W> {
    inner: W,
    stats: Arc<IoStats>,
}

impl<W> CountingWriter<W> {
    fn new(inner: W, stats: Arc<IoStats>) -> Self {
        Self { inner, stats }
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for CountingWriter<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.stats.poll_write.fetch_add(1, Ordering::Relaxed);
        self.stats
            .write_requested_bytes
            .fetch_add(buf.len() as u64, Ordering::Relaxed);
        let result = Pin::new(&mut self.inner).poll_write(cx, buf);
        match &result {
            Poll::Ready(Ok(n)) => {
                self.stats.write_ready.fetch_add(1, Ordering::Relaxed);
                self.stats
                    .write_bytes
                    .fetch_add(*n as u64, Ordering::Relaxed);
                if *n < buf.len() {
                    self.stats.write_partial.fetch_add(1, Ordering::Relaxed);
                }
                if *n > 0 {
                    self.stats.write_sizes[io_size_bucket(*n)].fetch_add(1, Ordering::Relaxed);
                }
            }
            Poll::Pending => {
                self.stats.write_pending.fetch_add(1, Ordering::Relaxed);
            }
            Poll::Ready(Err(_)) => {}
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.stats.poll_flush.fetch_add(1, Ordering::Relaxed);
        let result = Pin::new(&mut self.inner).poll_flush(cx);
        if result.is_pending() {
            self.stats.flush_pending.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

use crate::bench::{BenchGuard, MESSAGES_PROXIED, SQL_PARSED};
use crate::engine::{
    mysql::MySqlProtocol, postgres::PostgresProtocol, BufferedReader, BuiltInWireProtocol,
    ClientIntent, ClientMessage, ConnectionState, PreparedModification, ProtocolError,
    ProtocolResult, ServerIntent, ServerMessage, UpstreamReader, WireProtocol,
};
use crate::session::SharedSessionManager;
use crate::sql_parser::{
    parse_for_connection, parse_postgres, QuoteStyle, SqlAction, SqlCommand, SqlStatements,
};

struct SharedConnectionState {
    state: Mutex<Box<dyn ConnectionState>>,
    has_modifying_statements: AtomicBool,
    has_pending_prepares: AtomicBool,
}

type ConnectionStateHandle = Arc<SharedConnectionState>;

impl SharedConnectionState {
    fn new(state: Box<dyn ConnectionState>) -> Arc<Self> {
        let has_modifying_statements = state.has_modifying_statements();
        let has_pending_prepares = state.has_pending_prepares();
        Arc::new(Self {
            state: Mutex::new(state),
            has_modifying_statements: AtomicBool::new(has_modifying_statements),
            has_pending_prepares: AtomicBool::new(has_pending_prepares),
        })
    }
}

fn lock_connection_state(
    handle: &ConnectionStateHandle,
) -> MutexGuard<'_, Box<dyn ConnectionState>> {
    handle
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn refresh_connection_state_flags(handle: &ConnectionStateHandle, state: &dyn ConnectionState) {
    handle
        .has_modifying_statements
        .store(state.has_modifying_statements(), Ordering::Release);
    handle
        .has_pending_prepares
        .store(state.has_pending_prepares(), Ordering::Release);
}

/// Configuration for running a proxy task
pub struct ProxyConfig {
    pub listener: TcpListener,
    pub upstream_addr: String,
    pub sessions: SharedSessionManager,
    pub protocol: Arc<dyn WireProtocol>,
    pub port: u16,
    pub cancel_token: CancellationToken,
}

// Keep long-lived session workers bounded and leave room in Tokio's
// blocking pool for short-lived tasks. Excess sessions use the shared runtime.
static SESSION_WORKERS: Semaphore = Semaphore::const_new(32);

/// Keep a session's listener and all its connections on one I/O thread.
pub async fn run_proxy_task(config: ProxyConfig) -> anyhow::Result<()> {
    run_with_workers(config, &SESSION_WORKERS).await
}

async fn run_with_workers(config: ProxyConfig, workers: &'static Semaphore) -> anyhow::Result<()> {
    let Ok(permit) = workers.try_acquire() else {
        return serve_session(config).await;
    };

    // Dropping a JoinHandle cannot stop spawn_blocking. Signal the session
    // even when the control runtime aborts this task during daemon shutdown.
    let _cancel_on_drop = config.cancel_token.clone().drop_guard();
    let ProxyConfig {
        listener,
        upstream_addr,
        sessions,
        protocol,
        port,
        cancel_token,
    } = config;
    // Deregister from the control runtime before registering on the session's reactor.
    let listener = listener.into_std()?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let result = runtime.block_on(async move {
            serve_session(ProxyConfig {
                listener: TcpListener::from_std(listener)?,
                upstream_addr,
                sessions,
                protocol,
                port,
                cancel_token,
            })
            .await
        });
        // A cancelled DNS lookup can still be running in the blocking pool.
        runtime.shutdown_background();
        result
    })
    .await?
}

pub(crate) async fn serve_session(config: ProxyConfig) -> anyhow::Result<()> {
    let ProxyConfig {
        listener,
        upstream_addr,
        sessions,
        protocol,
        port,
        cancel_token,
    } = config;
    let session_key = port.to_string();
    info!("Proxy listening on port {}", port);

    let mut connections = JoinSet::new();

    let result = loop {
        tokio::select! {
            accept_result = listener.accept() => {
                let (client_stream, client_addr) = match accept_result {
                    Ok(pair) => pair,
                    Err(error) => {
                        cancel_token.cancel();
                        break Err(error.into());
                    }
                };

                debug!("Accepted connection from {} on port {}", client_addr, port);

                let connection = match sessions.track_connection(&session_key) {
                    Ok(connection) => connection,
                    Err(error) => {
                        error!("Failed to register connection: {}", error);
                        continue;
                    }
                };

                let upstream_addr = upstream_addr.clone();
                let sessions = Arc::clone(&sessions);
                let protocol = Arc::clone(&protocol);
                let cancel_token = cancel_token.clone();

                connections.spawn(async move {
                    let result = handle_connection(
                        client_stream,
                        &upstream_addr,
                        sessions,
                        protocol,
                        port,
                        cancel_token,
                    ).await;
                    drop(connection);
                    debug!("Connection closed on port {}", port);
                    result
                });
            }
            completed = connections.join_next(), if !connections.is_empty() => {
                match completed {
                    Some(Ok(Ok(()))) => {}
                    Some(Ok(Err(error))) => error!("Connection error on port {}: {}", port, error),
                    Some(Err(error)) => error!("Connection task failed on port {}: {}", port, error),
                    None => {}
                }
            }
            _ = cancel_token.cancelled() => {
                info!("Shutdown signal received for port {}", port);
                break Ok(());
            }
        }
    };

    drop(listener);

    // Every connection observes the shared cancellation token. Join them so
    // session connection counts are updated before the proxy task exits.
    while let Some(completed) = connections.join_next().await {
        match completed {
            Ok(Ok(())) => {}
            Ok(Err(error)) => error!("Connection error on port {}: {}", port, error),
            Err(error) => error!("Connection task failed on port {}: {}", port, error),
        }
    }

    result
}

async fn client_handshake(
    protocol: &dyn WireProtocol,
    client_read: &mut tokio::net::tcp::OwnedReadHalf,
    client_write: &mut tokio::net::tcp::OwnedWriteHalf,
    cancel_token: &CancellationToken,
    port: u16,
) -> anyhow::Result<Option<crate::engine::HandshakeResult>> {
    tokio::select! {
        result = tokio::time::timeout(
            HANDSHAKE_TIMEOUT,
            protocol.handle_client_handshake(client_read, client_write)
        ) => {
            match result {
                Ok(Ok(result)) => Ok(Some(result)),
                Ok(Err(e)) => Err(e.into()),
                Err(_) => {
                    warn!("Handshake timeout on port {}", port);
                    Err(anyhow::anyhow!("handshake timeout"))
                }
            }
        }
        _ = cancel_token.cancelled() => {
            info!("Handshake cancelled for port {}", port);
            Ok(None)
        }
    }
}

async fn handle_connection(
    client_stream: TcpStream,
    upstream_addr: &str,
    sessions: SharedSessionManager,
    protocol: Arc<dyn WireProtocol>,
    port: u16,
    cancel_token: CancellationToken,
) -> anyhow::Result<()> {
    let session_key = port.to_string();
    if let Err(e) = client_stream.set_nodelay(true) {
        warn!("Failed to set TCP_NODELAY on client stream: {}", e);
    }
    let (mut client_read, mut client_write) = client_stream.into_split();

    let Some(handshake_result) = client_handshake(
        protocol.as_ref(),
        &mut client_read,
        &mut client_write,
        &cancel_token,
        port,
    )
    .await?
    else {
        return Ok(());
    };

    // Now connect to upstream
    let upstream_stream = tokio::select! {
        stream = TcpStream::connect(upstream_addr) => stream?,
        _ = cancel_token.cancelled() => return Ok(()),
    };
    if let Err(e) = upstream_stream.set_nodelay(true) {
        warn!("Failed to set TCP_NODELAY on upstream stream: {}", e);
    }
    debug!("Connected to upstream {} for port {}", upstream_addr, port);

    let conn_state = SharedConnectionState::new(protocol.create_connection_state());

    let (upstream_read, mut upstream_write) = upstream_stream.into_split();

    // Forward any bytes from handshake to upstream (e.g., startup message)
    if let Some(forward_bytes) = handshake_result.forward_bytes {
        debug!(
            "Forwarding {} bytes from handshake to upstream",
            forward_bytes.len()
        );
        tokio::select! {
            result = upstream_write.write_all(&forward_bytes) => result?,
            _ = cancel_token.cancelled() => return Ok(()),
        }
    }

    // Passthrough mode: pure byte forwarding without protocol parsing
    if sessions.passthrough_enabled(&session_key) {
        eprintln!(
            "[rewindly] Passthrough mode enabled for port {} (SQL tracking disabled)",
            port
        );

        return handle_passthrough(
            client_read,
            client_write,
            upstream_read,
            upstream_write,
            cancel_token,
            port,
        )
        .await;
    }

    let Some(testing) = sessions.read_session(&session_key, |session| Arc::clone(&session.testing))
    else {
        return Ok(());
    };

    // Wrap read halves with BufReader to reduce syscall overhead
    let client_reader = BufReader::new(client_read);
    let upstream_reader = BufReader::with_capacity(64 * 1024, upstream_read);

    let client_to_upstream = {
        let conn_state = Arc::clone(&conn_state);
        let sessions = Arc::clone(&sessions);
        let protocol = Arc::clone(&protocol);
        let session_key = session_key.clone();
        async move {
            handle_client_to_upstream(
                client_reader,
                upstream_write,
                conn_state,
                sessions,
                protocol,
                &testing,
                &session_key,
            )
            .await
        }
    };

    let upstream_to_client = {
        let conn_state = Arc::clone(&conn_state);
        let session_key = session_key.clone();
        async move {
            handle_upstream_to_client(
                upstream_reader,
                client_write,
                sessions,
                conn_state,
                protocol,
                &session_key,
            )
            .await
        }
    };

    tokio::select! {
        result = client_to_upstream => result,
        result = upstream_to_client => result,
        _ = cancel_token.cancelled() => {
            info!("Connection cancelled for port {}", port);
            Ok(())
        }
    }
}

/// Pure byte forwarding for passthrough mode
async fn handle_passthrough(
    mut client_read: tokio::net::tcp::OwnedReadHalf,
    mut client_write: tokio::net::tcp::OwnedWriteHalf,
    mut upstream_read: tokio::net::tcp::OwnedReadHalf,
    mut upstream_write: tokio::net::tcp::OwnedWriteHalf,
    cancel_token: CancellationToken,
    port: u16,
) -> anyhow::Result<()> {
    // When benchmarking is enabled, track bytes, reads, and writes
    if crate::bench::is_enabled() {
        return handle_passthrough_with_stats(
            client_read,
            client_write,
            upstream_read,
            upstream_write,
            cancel_token,
            port,
        )
        .await;
    }

    // Default path: just copy bytes with tokio::io::copy
    let client_to_upstream = tokio::io::copy(&mut client_read, &mut upstream_write);
    let upstream_to_client = tokio::io::copy(&mut upstream_read, &mut client_write);

    tokio::select! {
        result = client_to_upstream => {
            debug!("Client to upstream copy finished on port {}", port);
            result?;
            Ok(())
        }
        result = upstream_to_client => {
            debug!("Upstream to client copy finished on port {}", port);
            result?;
            Ok(())
        }
        _ = cancel_token.cancelled() => {
            info!("Passthrough connection cancelled for port {}", port);
            Ok(())
        }
    }
}

/// Passthrough with stats tracking (only used when REWINDLY_BENCH=1)
async fn handle_passthrough_with_stats(
    client_read: tokio::net::tcp::OwnedReadHalf,
    client_write: tokio::net::tcp::OwnedWriteHalf,
    upstream_read: tokio::net::tcp::OwnedReadHalf,
    upstream_write: tokio::net::tcp::OwnedWriteHalf,
    cancel_token: CancellationToken,
    port: u16,
) -> anyhow::Result<()> {
    use std::time::Instant;

    let start = Instant::now();

    let client_to_upstream_stats = Arc::new(IoStats::new());
    let upstream_to_client_stats = Arc::new(IoStats::new());

    // Wrap with counting readers/writers
    let mut client_reader = CountingReader::new(client_read, Arc::clone(&client_to_upstream_stats));
    let mut upstream_writer =
        CountingWriter::new(upstream_write, Arc::clone(&client_to_upstream_stats));
    let mut upstream_reader =
        CountingReader::new(upstream_read, Arc::clone(&upstream_to_client_stats));
    let mut client_writer =
        CountingWriter::new(client_write, Arc::clone(&upstream_to_client_stats));

    let client_to_upstream = tokio::io::copy(&mut client_reader, &mut upstream_writer);
    let upstream_to_client = tokio::io::copy(&mut upstream_reader, &mut client_writer);

    let result = tokio::select! {
        result = client_to_upstream => {
            debug!("Client to upstream copy finished on port {}", port);
            result.map(|_| ())
        }
        result = upstream_to_client => {
            debug!("Upstream to client copy finished on port {}", port);
            result.map(|_| ())
        }
        _ = cancel_token.cancelled() => {
            info!("Passthrough connection cancelled for port {}", port);
            Ok(())
        }
    };

    let elapsed = start.elapsed();

    eprintln!(
        "[rewindly-bench] Passthrough port {} ({:.2?} elapsed):",
        port, elapsed
    );
    print_io_stats(port, "client_to_upstream", &client_to_upstream_stats);
    print_io_stats(port, "upstream_to_client", &upstream_to_client_stats);

    result.map_err(|e| e.into())
}

fn print_io_stats(port: u16, direction: &str, stats: &IoStats) {
    eprintln!(
        "[rewindly-bench-io] port={} direction={} read_polls={} read_ready={} read_pending={} read_eof={} read_bytes={} read_sizes={} write_polls={} write_ready={} write_pending={} write_partial={} write_requested_bytes={} write_bytes={} write_sizes={} flush_polls={} flush_pending={}",
        port,
        direction,
        stats.poll_read.load(Ordering::Relaxed),
        stats.read_ready.load(Ordering::Relaxed),
        stats.read_pending.load(Ordering::Relaxed),
        stats.read_eof.load(Ordering::Relaxed),
        stats.read_bytes.load(Ordering::Relaxed),
        IoStats::format_sizes(&stats.read_sizes),
        stats.poll_write.load(Ordering::Relaxed),
        stats.write_ready.load(Ordering::Relaxed),
        stats.write_pending.load(Ordering::Relaxed),
        stats.write_partial.load(Ordering::Relaxed),
        stats.write_requested_bytes.load(Ordering::Relaxed),
        stats.write_bytes.load(Ordering::Relaxed),
        IoStats::format_sizes(&stats.write_sizes),
        stats.poll_flush.load(Ordering::Relaxed),
        stats.flush_pending.load(Ordering::Relaxed),
    );
}

async fn read_client_frame(
    protocol: &dyn WireProtocol,
    built_in: Option<BuiltInWireProtocol>,
    reader: &mut BufferedReader,
    session_key: &str,
    buffer: Vec<u8>,
) -> ProtocolResult<ClientMessage> {
    match built_in {
        Some(BuiltInWireProtocol::MySql) => {
            MySqlProtocol::read_client_frame(reader, session_key, buffer).await
        }
        Some(BuiltInWireProtocol::Postgres) => {
            PostgresProtocol::read_client_frame(reader, session_key, buffer).await
        }
        None => {
            protocol
                .read_client_message_reusing(reader, session_key, buffer)
                .await
        }
    }
}

async fn read_server_frame(
    protocol: &dyn WireProtocol,
    built_in: Option<BuiltInWireProtocol>,
    reader: &mut UpstreamReader,
    session_key: &str,
    buffer: Vec<u8>,
) -> ProtocolResult<ServerMessage> {
    match built_in {
        Some(BuiltInWireProtocol::MySql) => {
            MySqlProtocol::read_server_frame(reader, session_key, buffer).await
        }
        Some(BuiltInWireProtocol::Postgres) => {
            PostgresProtocol::read_server_frame(reader, session_key, buffer).await
        }
        None => {
            protocol
                .read_server_message_reusing(reader, session_key, buffer)
                .await
        }
    }
}

async fn handle_client_to_upstream(
    mut client_read: BufferedReader,
    mut upstream_write: tokio::net::tcp::OwnedWriteHalf,
    conn_state: ConnectionStateHandle,
    sessions: SharedSessionManager,
    protocol: Arc<dyn WireProtocol>,
    testing: &AtomicBool,
    session_key: &str,
) -> anyhow::Result<()> {
    let built_in = protocol.built_in();
    let mut prepared = SqlStatements::new();
    let mut copy_syncs = 0;
    let mut batch = Vec::new();
    let mut frame = Vec::new();
    loop {
        batch.clear();

        loop {
            let message = {
                let _bench = BenchGuard::for_key(session_key, "proxy.read_client");
                match read_client_frame(
                    protocol.as_ref(),
                    built_in,
                    &mut client_read,
                    session_key,
                    std::mem::take(&mut frame),
                )
                .await
                {
                    Ok(msg) => msg,
                    Err(ProtocolError::ConnectionClosed) => {
                        debug!("Client disconnected on {}", session_key);
                        return Ok(());
                    }
                    Err(e) => {
                        error!("Failed to read client message on {}: {}", session_key, e);
                        return Err(e.into());
                    }
                }
            };

            if crate::bench::is_enabled() {
                MESSAGES_PROXIED.inc();
            }

            observe_copy_boundary(message.intent(), &mut copy_syncs, &conn_state);
            let track = match message.intent() {
                ClientIntent::ExecuteId(_) => testing.load(Ordering::Acquire),
                ClientIntent::CopyEnd | ClientIntent::Other => false,
                // A statement or portal can be prepared or bound before the test starts.
                _ => true,
            };
            if track {
                let _bench = BenchGuard::for_key(session_key, "proxy.process_intent");
                process_client_intent(
                    &mut prepared,
                    &message,
                    &sessions,
                    &conn_state,
                    protocol.as_ref(),
                    session_key,
                );
            }

            let may_batch = protocol.client_message_is_batchable(&message);
            frame = message.into_raw();
            if batch.is_empty() {
                std::mem::swap(&mut batch, &mut frame);
            } else {
                batch.extend_from_slice(&frame);
            }

            if !may_batch || !protocol.has_complete_buffered_client_message(client_read.buffer()) {
                break;
            }
        }

        // Forward to upstream
        {
            let _bench = BenchGuard::for_key(session_key, "proxy.write_upstream");
            if let Err(e) = upstream_write.write_all(&batch).await {
                error!("Failed to write to upstream on {}: {}", session_key, e);
                return Err(e.into());
            }
        }
        release_large_buffer(&mut batch);
        release_large_buffer(&mut frame);
    }
}

async fn handle_upstream_to_client(
    mut upstream_read: UpstreamReader,
    mut client_write: tokio::net::tcp::OwnedWriteHalf,
    sessions: SharedSessionManager,
    conn_state: ConnectionStateHandle,
    protocol: Arc<dyn WireProtocol>,
    session_key: &str,
) -> anyhow::Result<()> {
    let built_in = protocol.built_in();
    let mut greeting = matches!(built_in, Some(BuiltInWireProtocol::MySql));
    let mut batch = Vec::new();
    let mut frame = Vec::new();
    loop {
        batch.clear();

        loop {
            let message = match read_server_frame(
                protocol.as_ref(),
                built_in,
                &mut upstream_read,
                session_key,
                std::mem::take(&mut frame),
            )
            .await
            {
                Ok(msg) => msg,
                Err(ProtocolError::ConnectionClosed) => {
                    debug!("Upstream disconnected on {}", session_key);
                    return Ok(());
                }
                Err(e) => {
                    error!("Failed to read server message on {}: {}", session_key, e);
                    return Err(e.into());
                }
            };

            if let Some(change) =
                handle_prepare_response(message.intent(), &conn_state, session_key)
            {
                record_prepared_write(&sessions, session_key, &change);
            }

            frame = message.into_raw();
            if greeting {
                MySqlProtocol::filter_greeting(&mut frame);
                greeting = false;
            }
            if batch.is_empty() {
                std::mem::swap(&mut batch, &mut frame);
            } else {
                batch.extend_from_slice(&frame);
            }
            // Complete frames already in the reader can be forwarded together.
            // A pending Prepare requires the normal per-frame response parser.
            if let Some(kind) = built_in {
                if !conn_state.has_pending_prepares.load(Ordering::Acquire)
                    && !crate::bench::is_enabled()
                {
                    let buffered = upstream_read.buffer();
                    let mut end = 0;
                    while let Some(length) = buffered_server_frame_length(kind, &buffered[end..]) {
                        end += length;
                    }
                    batch.extend_from_slice(&buffered[..end]);
                    upstream_read.consume(end);
                    break;
                }
            }
            if !protocol.has_complete_buffered_server_message(upstream_read.buffer()) {
                break;
            }
        }

        // Forward to client
        {
            // read_server.header counts backend protocol messages. Pairing it
            // with this write count exposes the server -> client batching ratio
            // when REWINDLY_BENCH is enabled, without adding an always-on
            // atomic counter to the data plane.
            let _bench = BenchGuard::for_key(session_key, "proxy.write_client");
            if let Err(e) = client_write.write_all(&batch).await {
                error!("Failed to write to client on {}: {}", session_key, e);
                return Err(e.into());
            }
        }
        release_large_buffer(&mut batch);
        release_large_buffer(&mut frame);
    }
}

fn handle_prepare_response(
    intent: &ServerIntent,
    conn_state: &ConnectionStateHandle,
    session_key: &str,
) -> Option<PreparedModification> {
    if matches!(intent, ServerIntent::Other)
        || !conn_state.has_pending_prepares.load(Ordering::Acquire)
    {
        return None;
    }

    let mut state = lock_connection_state(conn_state);
    if !state.has_pending_prepares() {
        return None;
    }
    let mut write = None;
    match intent {
        ServerIntent::CommandComplete => write = state.on_command_complete(),
        ServerIntent::CloseComplete => state.on_prepare_ok(None),
        ServerIntent::PrepareOk { stmt_id } => {
            state.on_prepare_response(*stmt_id);
            debug!("Prepare OK received on {}", session_key);
        }
        ServerIntent::Error => {
            state.on_prepare_error();
            debug!("Prepare error received on {}", session_key);
        }
        ServerIntent::Ready => state.on_ready(),
        ServerIntent::Other => unreachable!(),
    }
    refresh_connection_state_flags(conn_state, state.as_ref());
    write
}

fn buffered_server_frame_length(protocol: BuiltInWireProtocol, buffer: &[u8]) -> Option<usize> {
    match protocol {
        BuiltInWireProtocol::MySql => MySqlProtocol::buffered_frame_length(buffer),
        BuiltInWireProtocol::Postgres => PostgresProtocol::buffered_frame_length(buffer),
    }
}

fn release_large_buffer(buffer: &mut Vec<u8>) {
    const MAX_RETAINED_CAPACITY: usize = 64 * 1024;
    if buffer.capacity() > MAX_RETAINED_CAPACITY {
        *buffer = Vec::new();
    }
}

// Client intent processing

// A client may pipeline Sync immediately after Execute, before the server
// announces COPY IN. Count these on the frontend, including outside tests.
// Only CopyDone/CopyFail confirms that they were sent during COPY.
fn observe_copy_boundary(
    intent: &ClientIntent,
    syncs: &mut u64,
    conn_state: &ConnectionStateHandle,
) {
    match intent {
        ClientIntent::Execute { .. } | ClientIntent::Query { .. } => *syncs = 0,
        ClientIntent::Sync => *syncs += 1,
        ClientIntent::CopyEnd if *syncs != 0 => {
            let mut state = lock_connection_state(conn_state);
            state.on_copy_end(std::mem::take(syncs));
            refresh_connection_state_flags(conn_state, state.as_ref());
        }
        _ => {}
    }
}

fn process_client_intent(
    prepared: &mut SqlStatements,
    message: &crate::engine::ClientMessage,
    sessions: &SharedSessionManager,
    conn_state: &ConnectionStateHandle,
    protocol: &dyn WireProtocol,
    session_key: &str,
) {
    match message.intent() {
        ClientIntent::Query { sql } => {
            if let Some(sql) = message.text(sql) {
                handle_query(sql, prepared, sessions, conn_state, protocol, session_key);
            }
        }
        ClientIntent::Prepare { name, sql } => {
            if let (Some(name), Some(sql)) = (message.text(name), message.text(sql)) {
                handle_prepare(name, sql, prepared, conn_state, protocol, session_key);
            }
        }
        ClientIntent::Bind { portal, statement } => {
            if let (Some(portal), Some(statement)) = (message.text(portal), message.text(statement))
            {
                handle_bind(portal, statement, conn_state, session_key);
            }
        }
        ClientIntent::Execute { id } => {
            if let Some(id) = message.text(id) {
                handle_execute(ClientStatement::Name(id), sessions, conn_state, session_key);
            }
        }
        ClientIntent::ExecuteId(id) => {
            handle_execute(ClientStatement::Id(*id), sessions, conn_state, session_key);
        }
        ClientIntent::Close(target) => {
            handle_close(target, conn_state, session_key);
        }
        ClientIntent::Sync => {
            let mut state = lock_connection_state(conn_state);
            state.on_sync();
            refresh_connection_state_flags(conn_state, state.as_ref());
        }
        ClientIntent::CopyEnd | ClientIntent::Other => {}
    }
}

fn handle_query(
    sql: &str,
    prepared: &mut SqlStatements,
    sessions: &SharedSessionManager,
    conn_state: &ConnectionStateHandle,
    protocol: &dyn WireProtocol,
    session_key: &str,
) {
    debug!("SQL on {}: {}", session_key, sql);
    let mut actions = Vec::new();
    let modifications = extract_modified_tables(sql, protocol, prepared, &mut actions);
    if matches!(protocol.built_in(), Some(BuiltInWireProtocol::Postgres)) {
        let mut state = lock_connection_state(conn_state);
        state.on_sql_query(actions);
        refresh_connection_state_flags(conn_state, state.as_ref());
    }
    for (table, requires_restore, restore_all_dependents) in modifications {
        debug!("Touched table on {}: {}", session_key, table);
        sessions.record_modification(session_key, table, requires_restore, restore_all_dependents);
    }
}

fn handle_prepare(
    name: &str,
    sql: &str,
    prepared: &mut SqlStatements,
    conn_state: &ConnectionStateHandle,
    protocol: &dyn WireProtocol,
    session_key: &str,
) {
    debug!("SQL (prepare) on {}: {}", session_key, sql);
    let mut actions = Vec::new();
    let modifications = extract_modified_tables(sql, protocol, prepared, &mut actions);
    let restore = modifications.iter().any(|m| m.1);
    let cascade = modifications.iter().any(|m| m.2);
    let tables = modifications.into_iter().map(|m| m.0).collect();
    let mut state = lock_connection_state(conn_state);
    if let Some((_, action)) = actions.pop() {
        state.on_sql_parse(name.to_owned(), action);
    } else {
        state.on_prepare_tables(name.to_owned(), tables, restore, cascade);
    }
    refresh_connection_state_flags(conn_state, state.as_ref());
}

fn handle_bind(
    portal: &str,
    statement: &str,
    conn_state: &ConnectionStateHandle,
    session_key: &str,
) {
    if !conn_state.has_modifying_statements.load(Ordering::Acquire) {
        return;
    }
    lock_connection_state(conn_state).on_bind(portal, statement);
    debug!(
        "Bound portal on {}: portal='{}' -> stmt='{}'",
        session_key, portal, statement
    );
}

enum ClientStatement<'a> {
    Name(&'a str),
    Id(u32),
}

fn handle_execute(
    id: ClientStatement<'_>,
    sessions: &SharedSessionManager,
    conn_state: &ConnectionStateHandle,
    session_key: &str,
) {
    if matches!(id, ClientStatement::Id(_))
        && !conn_state.has_modifying_statements.load(Ordering::Acquire)
    {
        return;
    }
    let mut state = lock_connection_state(conn_state);
    let modification = match id {
        ClientStatement::Name(name) => {
            state.on_portal_execute(name);
            refresh_connection_state_flags(conn_state, state.as_ref());
            state.lookup_execute_modification(name)
        }
        ClientStatement::Id(id) => state.lookup_execute_id(id),
    };
    if let Some(modification) = modification {
        debug!(
            "Touched table (via prepared stmt) on {}: {}",
            session_key, modification.table
        );
        record_prepared_write(sessions, session_key, &modification);
    }
}

fn record_prepared_write(
    sessions: &SharedSessionManager,
    session_key: &str,
    modification: &PreparedModification,
) {
    for table in modification
        .additional_tables
        .iter()
        .chain([&modification.table])
    {
        sessions.record_modification(
            session_key,
            table.as_str(),
            modification.requires_restore,
            modification.restore_all_dependents,
        );
    }
}

fn handle_close(
    target: &crate::engine::CloseTarget,
    conn_state: &ConnectionStateHandle,
    session_key: &str,
) {
    let mut state = lock_connection_state(conn_state);
    state.close(target.clone());
    refresh_connection_state_flags(conn_state, state.as_ref());
    debug!("Closed {:?} on {}", target, session_key);
}

fn extract_modified_tables(
    sql: &str,
    protocol: &dyn WireProtocol,
    prepared: &mut SqlStatements,
    actions: &mut Vec<(usize, SqlAction)>,
) -> Vec<(String, bool, bool)> {
    if crate::bench::is_enabled() {
        SQL_PARSED.inc();
    }
    let command = if matches!(protocol.built_in(), Some(BuiltInWireProtocol::Postgres)) {
        parse_postgres(sql, actions)
    } else {
        parse_for_connection(
            sql,
            protocol.quote_style() == QuoteStyle::Backtick,
            prepared,
        )
    };
    let modifications = match command {
        SqlCommand::ModifyTable(modification) => vec![modification],
        SqlCommand::ModifyTables(modifications) => modifications,
        SqlCommand::Other => return Vec::new(),
    };
    modifications
        .into_iter()
        .map(|modification| {
            (
                protocol.normalize_table_name(&modification.table),
                modification.requires_restore,
                modification.restore_all_dependents,
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::postgres::PostgresProtocol;
    use crate::session::{create_session_manager, CreateSessionParams};
    use tokio::time::timeout;

    async fn proxy_config() -> ProxyConfig {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let sessions = create_session_manager();
        let upstream_addr = "127.0.0.1:1".to_string();
        sessions
            .create_session(CreateSessionParams {
                port,
                upstream: upstream_addr.clone(),
                database: String::new(),
                user: String::new(),
                password: String::new(),
                search_path: None,
                except_tables: Default::default(),
                passthrough: false,
            })
            .unwrap();
        ProxyConfig {
            listener,
            upstream_addr,
            sessions,
            protocol: Arc::new(PostgresProtocol),
            port,
            cancel_token: CancellationToken::new(),
        }
    }

    async fn wait_for_connections(sessions: &SharedSessionManager, key: &str, count: usize) {
        timeout(Duration::from_secs(5), async {
            while sessions
                .get_session_info(key)
                .unwrap()
                .connected_connections
                != count
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn session_worker_drains_clients_and_releases_listener() {
        static WORKERS: Semaphore = Semaphore::const_new(1);
        let config = proxy_config().await;
        let addr = config.listener.local_addr().unwrap();
        let token = config.cancel_token.clone();
        let sessions = config.sessions.clone();
        let key = config.port.to_string();
        let task = tokio::spawn(run_with_workers(config, &WORKERS));
        let _first = TcpStream::connect(addr).await.unwrap();
        let _second = TcpStream::connect(addr).await.unwrap();
        wait_for_connections(&sessions, &key, 2).await;
        assert_eq!(WORKERS.available_permits(), 0);
        token.cancel();
        timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            sessions
                .get_session_info(&key)
                .unwrap()
                .connected_connections,
            0
        );
        assert_eq!(WORKERS.available_permits(), 1);
        let _rebound = TcpListener::bind(addr).await.unwrap();
    }

    #[tokio::test]
    async fn aborted_proxy_cancels_worker_during_handshake() {
        static WORKERS: Semaphore = Semaphore::const_new(1);
        let config = proxy_config().await;
        let addr = config.listener.local_addr().unwrap();
        let sessions = config.sessions.clone();
        let key = config.port.to_string();
        let task = tokio::spawn(run_with_workers(config, &WORKERS));
        let _client = TcpStream::connect(addr).await.unwrap();
        wait_for_connections(&sessions, &key, 1).await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let _permit = timeout(Duration::from_secs(5), WORKERS.acquire())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            sessions
                .get_session_info(&key)
                .unwrap()
                .connected_connections,
            0
        );
    }

    #[tokio::test]
    async fn dropping_connection_set_during_handshake_releases_count() {
        let config = proxy_config().await;
        let addr = config.listener.local_addr().unwrap();
        let sessions = config.sessions.clone();
        let key = config.port.to_string();
        // Exercise task destruction without giving the normal drain loop a turn.
        let task = tokio::spawn(serve_session(config));
        let _client = TcpStream::connect(addr).await.unwrap();
        wait_for_connections(&sessions, &key, 1).await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        wait_for_connections(&sessions, &key, 0).await;
    }

    async fn forward(from: &mut TcpStream, to: &mut TcpStream, bytes: &[u8]) {
        use tokio::io::AsyncReadExt;
        from.write_all(bytes).await.unwrap();
        let mut received = vec![0; bytes.len()];
        to.read_exact(&mut received).await.unwrap();
        assert_eq!(received, bytes);
    }

    fn mysql_packet(sequence: u8, payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![u8::try_from(payload.len()).unwrap(), 0, 0, sequence];
        frame.extend_from_slice(payload);
        frame
    }

    #[tokio::test]
    async fn mysql_tracks_only_successfully_prepared_open_statements() {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = proxy_config().await;
        config.protocol = Arc::new(MySqlProtocol);
        config.upstream_addr = upstream.local_addr().unwrap().to_string();
        let addr = config.listener.local_addr().unwrap();
        let sessions = config.sessions.clone();
        let key = config.port.to_string();
        let token = config.cancel_token.clone();
        let task = tokio::spawn(serve_session(config));
        timeout(Duration::from_secs(5), async {
            let mut client = TcpStream::connect(addr).await.unwrap();
            let (mut server, _) = upstream.accept().await.unwrap();
            forward(
                &mut client,
                &mut server,
                &mysql_packet(0, b"\x16DELETE FROM missing"),
            )
            .await;
            forward(
                &mut server,
                &mut client,
                &mysql_packet(1, b"\xff\x7a\x04#42S02missing"),
            )
            .await;
            forward(
                &mut client,
                &mut server,
                &mysql_packet(0, b"\x16UPDATE items SET id = 2"),
            )
            .await;
            let ok = mysql_packet(1, &[0, 42, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
            forward(&mut server, &mut client, &ok).await;

            sessions.set_setup_completed(&key);
            sessions.start_test(&key, "update".into()).unwrap();
            let execute = mysql_packet(0, &[0x17, 42, 0, 0, 0, 0, 1, 0, 0, 0]);
            forward(&mut client, &mut server, &execute).await;
            let info = sessions.get_session_info(&key).unwrap();
            assert_eq!(info.restore_tables, ["`items`"]);
            assert!(!info.restore_all_dependents);
            sessions.end_test(&key).unwrap();
            sessions.cleanup_succeeded(&key);

            forward(
                &mut client,
                &mut server,
                &mysql_packet(0, &[0x19, 42, 0, 0, 0]),
            )
            .await;
            sessions.start_test(&key, "closed".into()).unwrap();
            forward(&mut client, &mut server, &execute).await;
            assert_eq!(sessions.end_test(&key).unwrap(), (vec![], vec![]));
        })
        .await
        .unwrap();
        token.cancel();
        task.await.unwrap().unwrap();
    }

    fn postgres_frame(kind: u8, payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![kind];
        frame.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    async fn check_pipeline_recovery(
        client: &mut TcpStream,
        server: &mut TcpStream,
        sessions: &SharedSessionManager,
        key: &str,
    ) {
        let sync = postgres_frame(b'S', b"");
        let ready = postgres_frame(b'Z', b"I");
        let error = postgres_frame(b'E', b"Mfailed\0\0");
        let failed = [
            postgres_frame(b'P', b"bad\0invalid\0\0\0"),
            postgres_frame(b'P', b"ignored\0SELECT 1\0\0\0"),
            sync.clone(),
        ]
        .concat();
        forward(client, server, &failed).await;
        forward(server, client, &[error.clone(), ready.clone()].concat()).await;
        let prepare = postgres_frame(b'P', b"insert\0INSERT INTO items VALUES (2)\0\0\0");
        forward(client, server, &[prepare, sync.clone()].concat()).await;
        forward(
            server,
            client,
            &[postgres_frame(b'1', b""), ready.clone()].concat(),
        )
        .await;
        forward(client, server, &postgres_frame(b'Q', b"SELECT 1/0\0")).await;
        forward(server, client, &[error, ready].concat()).await;
        sessions.start_test(key, "recovery".into()).unwrap();
        let execute = [
            postgres_frame(b'B', b"p\0insert\0\0\0\0\0\0\0"),
            postgres_frame(b'E', b"p\0\0\0\0\0"),
            sync,
        ]
        .concat();
        forward(client, server, &execute).await;
        assert_eq!(
            sessions.end_test(key).unwrap(),
            (vec![r#""items""#.to_owned()], vec![])
        );
    }

    async fn check_postgres_pipeline(
        client: &mut TcpStream,
        server: &mut TcpStream,
        sessions: &SharedSessionManager,
        key: &str,
    ) {
        let pipeline = [
            postgres_frame(b'P', b"clear\0TRUNCATE items CASCADE\0\0\0"),
            postgres_frame(b'B', b"portal\0clear\0\0\0\0\0\0\0"),
            postgres_frame(b'E', b"portal\0\0\0\0\0"),
            postgres_frame(b'S', b""),
        ]
        .concat();
        sessions.start_test(key, "pipeline".into()).unwrap();
        forward(client, server, &pipeline).await;
        let info = sessions.get_session_info(key).unwrap();
        assert_eq!(info.restore_tables, [r#""items""#]);
        assert!(info.restore_all_dependents);
        let responses = [
            postgres_frame(b'1', b""),
            postgres_frame(b'2', b""),
            postgres_frame(b'C', b"TRUNCATE TABLE\0"),
            postgres_frame(b'Z', b"I"),
        ]
        .concat();
        forward(server, client, &responses).await;
        assert_eq!(
            sessions.end_test(key).unwrap(),
            (vec![r#""items""#.into()], vec![])
        );
    }

    #[tokio::test]
    async fn dedicated_worker_tracks_and_forwards_postgres_query() {
        use tokio::io::AsyncReadExt;
        static WORKERS: Semaphore = Semaphore::const_new(1);
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = proxy_config().await;
        config.upstream_addr = upstream.local_addr().unwrap().to_string();
        let addr = config.listener.local_addr().unwrap();
        let sessions = config.sessions.clone();
        let key = config.port.to_string();
        let token = config.cancel_token.clone();
        let task = tokio::spawn(run_with_workers(config, &WORKERS));
        timeout(Duration::from_secs(5), async {
            let mut client = TcpStream::connect(addr).await.unwrap();
            let startup = b"\0\0\0\x10\0\x03\0\0user\0x\0\0";
            client.write_all(startup).await.unwrap();
            let (mut server, _) = upstream.accept().await.unwrap();
            let mut header = [0; 16];
            server.read_exact(&mut header).await.unwrap();
            assert_eq!(&header, startup);
            assert_eq!(WORKERS.available_permits(), 0);

            sessions.set_setup_completed(&key);
            sessions.start_test(&key, "write".into()).unwrap();
            let sql = b"INSERT INTO items VALUES (1)\0";
            forward(&mut client, &mut server, &postgres_frame(b'Q', sql)).await;
            assert_eq!(
                sessions.end_test(&key).unwrap(),
                (vec![r#""items""#.to_owned()], vec![])
            );
            sessions.cleanup_succeeded(&key);
            forward(&mut server, &mut client, &postgres_frame(b'Z', b"I")).await;
            check_postgres_pipeline(&mut client, &mut server, &sessions, &key).await;
            sessions.cleanup_succeeded(&key);
            check_pipeline_recovery(&mut client, &mut server, &sessions, &key).await;
        })
        .await
        .unwrap();
        token.cancel();
        timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(WORKERS.available_permits(), 1);
    }

    #[tokio::test]
    async fn busy_workers_do_not_block_extra_sessions() {
        static WORKERS: Semaphore = Semaphore::const_new(0);
        let config = proxy_config().await;
        let addr = config.listener.local_addr().unwrap();
        let sessions = config.sessions.clone();
        let key = config.port.to_string();
        let token = config.cancel_token.clone();
        let task = tokio::spawn(run_with_workers(config, &WORKERS));
        let _client = TcpStream::connect(addr).await.unwrap();
        wait_for_connections(&sessions, &key, 1).await;
        token.cancel();
        timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[test]
    fn io_size_buckets_cover_boundaries() {
        assert_eq!(io_size_bucket(1), 0);
        assert_eq!(io_size_bucket(64), 0);
        assert_eq!(io_size_bucket(65), 1);
        assert_eq!(io_size_bucket(256), 1);
        assert_eq!(io_size_bucket(257), 2);
        assert_eq!(io_size_bucket(1024), 2);
        assert_eq!(io_size_bucket(1025), 3);
        assert_eq!(io_size_bucket(4096), 3);
        assert_eq!(io_size_bucket(4097), 4);
        assert_eq!(io_size_bucket(8192), 4);
        assert_eq!(io_size_bucket(8193), 5);
    }
}
