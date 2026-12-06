use async_trait::async_trait;
use tokio::io::{AsyncBufRead, AsyncReadExt, AsyncWriteExt};

use crate::bench::BenchGuard;
use crate::engine::{
    read_wire_payload, BufferedReader, BuiltInWireProtocol, ClientIntent, ClientMessage,
    CloseTarget, ConnectionState, HandshakeResult, MessageText, ProtocolError, ProtocolResult,
    ServerIntent, ServerMessage, UpstreamReader, WireProtocol, MAX_PAYLOAD_SIZE,
};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use super::PostgresConnectionState;

// PostgreSQL frontend message types
const MSG_QUERY: u8 = b'Q';
const MSG_PARSE: u8 = b'P';
const MSG_BIND: u8 = b'B';
const MSG_DESCRIBE: u8 = b'D';
const MSG_EXECUTE: u8 = b'E';
const MSG_CLOSE: u8 = b'C';

// PostgreSQL backend message types
const MSG_PARSE_COMPLETE: u8 = b'1';
const MSG_ERROR_RESPONSE: u8 = b'E';

// SSL request code (80877103 in decimal = 0x04D2162F)
const SSL_REQUEST_CODE: u32 = 80877103;
// GSSENC request code (80877104 in decimal = 0x04D21630)
const GSSENC_REQUEST_CODE: u32 = 80877104;

pub struct PostgresProtocol;

impl PostgresProtocol {
    pub(crate) async fn read_client_frame(
        reader: &mut BufferedReader,
        session_key: &str,
        buffer: Vec<u8>,
    ) -> ProtocolResult<ClientMessage> {
        let (raw, msg_type) = Self::read_packet(
            reader,
            session_key,
            "read_client.header",
            "read_client.payload",
            buffer,
        )
        .await?;
        let intent = {
            let _bench = BenchGuard::for_key(session_key, "read_client.parse");
            let payload = if msg_type.is_some() {
                &raw[5..]
            } else {
                &raw[4..]
            };
            let payload_offset = if msg_type.is_some() { 5 } else { 4 };
            Self::parse_client_intent(msg_type, payload, payload_offset)
        };
        Ok(ClientMessage::new(raw, intent))
    }

    pub(crate) async fn read_server_frame(
        reader: &mut UpstreamReader,
        session_key: &str,
        buffer: Vec<u8>,
    ) -> ProtocolResult<ServerMessage> {
        let (raw, msg_type) = Self::read_packet(
            reader,
            session_key,
            "read_server.header",
            "read_server.payload",
            buffer,
        )
        .await?;
        let intent = {
            let _bench = BenchGuard::for_key(session_key, "read_server.parse");
            let payload = if msg_type.is_some() {
                &raw[5..]
            } else {
                &raw[4..]
            };
            Self::parse_server_intent(msg_type, payload)
        };
        Ok(ServerMessage::new(raw, intent))
    }

    fn has_complete_regular_message(buffer: &[u8]) -> bool {
        Self::buffered_frame_length(buffer).is_some()
    }

    pub(crate) fn buffered_frame_length(buffer: &[u8]) -> Option<usize> {
        if buffer.len() < 5 || !Self::is_message_type(buffer[0]) {
            return None;
        }

        let payload_with_length =
            u32::from_be_bytes([buffer[1], buffer[2], buffer[3], buffer[4]]) as usize;
        ((4..=MAX_PAYLOAD_SIZE + 4).contains(&payload_with_length)
            && buffer.len() > payload_with_length)
            .then_some(payload_with_length + 1)
    }

    /// Check if this is an SSL or GSSENC request (length=8, code=80877103 or 80877104)
    /// Returns Some(true) for SSL, Some(false) for GSSENC, None otherwise
    fn check_encryption_request(header: &[u8; 5], remaining: &[u8]) -> Option<bool> {
        if header[0] != 0 || header[1] != 0 || header[2] != 0 || header[3] != 8 {
            return None;
        }
        if remaining.len() < 3 {
            return None;
        }
        let code = u32::from_be_bytes([header[4], remaining[0], remaining[1], remaining[2]]);
        match code {
            SSL_REQUEST_CODE => Some(true),
            GSSENC_REQUEST_CODE => Some(false),
            _ => None,
        }
    }

    /// Check if a byte is a valid PostgreSQL message type (ASCII letter or digit)
    fn is_message_type(b: u8) -> bool {
        b.is_ascii_alphabetic() || b == b'1' || b == b'2' || b == b'3'
    }

    /// Read a null-terminated string from buffer, returns (string, bytes_consumed)
    fn read_cstring(buf: &[u8]) -> Option<(&str, usize)> {
        let null_pos = buf.iter().position(|&b| b == 0)?;
        let s = std::str::from_utf8(&buf[..null_pos]).ok()?;
        Some((s, null_pos + 1))
    }

    async fn read_packet<R: AsyncBufRead + Unpin>(
        reader: &mut R,
        session_key: &str,
        header_operation: &'static str,
        payload_operation: &'static str,
        mut raw: Vec<u8>,
    ) -> ProtocolResult<(Vec<u8>, Option<u8>)> {
        raw.clear();
        // Read first 5 bytes to determine message format
        let mut header = [0u8; 5];
        {
            let _bench = BenchGuard::for_key(session_key, header_operation);
            reader.read_exact(&mut header).await?;
        }

        if Self::is_message_type(header[0]) {
            // Regular message: [type: 1][length: 4 BE]
            let msg_type = header[0];
            let length = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
            let payload_length = length.saturating_sub(4);

            if payload_length > MAX_PAYLOAD_SIZE {
                return Err(ProtocolError::InvalidPacket(format!(
                    "payload size {} exceeds maximum {}",
                    payload_length, MAX_PAYLOAD_SIZE
                )));
            }

            raw.extend_from_slice(&header);
            {
                let _bench = BenchGuard::for_key(session_key, payload_operation);
                read_wire_payload(reader, &mut raw, payload_length).await?;
            }

            Ok((raw, Some(msg_type)))
        } else {
            // Startup message: [length: 4 BE][data...]
            let length = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
            let remaining = length.saturating_sub(5);

            if remaining > MAX_PAYLOAD_SIZE {
                return Err(ProtocolError::InvalidPacket(format!(
                    "payload size {} exceeds maximum {}",
                    remaining, MAX_PAYLOAD_SIZE
                )));
            }

            raw.extend_from_slice(&header);
            {
                let _bench = BenchGuard::for_key(session_key, payload_operation);
                read_wire_payload(reader, &mut raw, remaining).await?;
            }

            Ok((raw, None))
        }
    }

    fn parse_client_intent(
        msg_type: Option<u8>,
        payload: &[u8],
        payload_offset: usize,
    ) -> ClientIntent {
        let Some(msg_type) = msg_type else {
            return ClientIntent::Other;
        };

        match msg_type {
            MSG_QUERY => {
                if let Some((sql, _)) = Self::read_cstring(payload) {
                    ClientIntent::Query {
                        sql: MessageText::Raw(payload_offset..payload_offset + sql.len()),
                    }
                } else {
                    ClientIntent::Other
                }
            }
            MSG_PARSE => {
                // Parse: [statement_name][null][query][null][param_count:2][...]
                let Some((name, name_len)) = Self::read_cstring(payload) else {
                    return ClientIntent::Other;
                };
                let Some((sql, _)) = Self::read_cstring(&payload[name_len..]) else {
                    return ClientIntent::Other;
                };
                if sql.is_empty() {
                    return ClientIntent::Other;
                }
                ClientIntent::Prepare {
                    name: MessageText::Raw(payload_offset..payload_offset + name.len()),
                    sql: MessageText::Raw(
                        payload_offset + name_len..payload_offset + name_len + sql.len(),
                    ),
                }
            }
            MSG_BIND => {
                // Bind: [portal_name][null][statement_name][null][...]
                let Some((portal, portal_len)) = Self::read_cstring(payload) else {
                    return ClientIntent::Other;
                };
                let Some((statement, _)) = Self::read_cstring(&payload[portal_len..]) else {
                    return ClientIntent::Other;
                };
                ClientIntent::Bind {
                    portal: MessageText::Raw(payload_offset..payload_offset + portal.len()),
                    statement: MessageText::Raw(
                        payload_offset + portal_len..payload_offset + portal_len + statement.len(),
                    ),
                }
            }
            MSG_EXECUTE => {
                // Execute: [portal_name][null][max_rows: 4]
                if let Some((portal, _)) = Self::read_cstring(payload) {
                    ClientIntent::Execute {
                        id: MessageText::Raw(payload_offset..payload_offset + portal.len()),
                    }
                } else {
                    ClientIntent::Other
                }
            }
            MSG_CLOSE => {
                // Close: ['S'|'P'][name][null]
                if payload.len() < 2 {
                    return ClientIntent::Other;
                }
                let close_type = payload[0];
                let Some((name, _)) = Self::read_cstring(&payload[1..]) else {
                    return ClientIntent::Other;
                };
                match close_type {
                    b'S' => ClientIntent::Close(CloseTarget::Statement(name.to_string())),
                    b'P' => ClientIntent::Close(CloseTarget::Portal(name.to_string())),
                    _ => ClientIntent::Other,
                }
            }
            _ => ClientIntent::Other,
        }
    }

    fn parse_server_intent(msg_type: Option<u8>, _payload: &[u8]) -> ServerIntent {
        let Some(msg_type) = msg_type else {
            return ServerIntent::Other;
        };

        match msg_type {
            MSG_PARSE_COMPLETE => ServerIntent::PrepareOk { stmt_id: None },
            MSG_ERROR_RESPONSE => ServerIntent::Error,
            _ => ServerIntent::Other,
        }
    }
}

#[async_trait]
impl WireProtocol for PostgresProtocol {
    fn built_in(&self) -> Option<BuiltInWireProtocol> {
        Some(BuiltInWireProtocol::Postgres)
    }

    async fn handle_client_handshake(
        &self,
        client_read: &mut OwnedReadHalf,
        client_write: &mut OwnedWriteHalf,
    ) -> ProtocolResult<HandshakeResult> {
        // Check if the client is sending an SSL request
        // SSL request is: [length: 4 = 8][code: 4 = 80877103]
        // We need to peek at the first 8 bytes
        let mut header = [0u8; 5];
        client_read.read_exact(&mut header).await?;

        // Check if this is a startup message (not a regular message type)
        if Self::is_message_type(header[0]) {
            // This shouldn't happen - first message should be startup or SSL request
            return Err(ProtocolError::InvalidPacket(
                "Expected startup message, got regular message".to_string(),
            ));
        }

        // Parse length from first 4 bytes
        let length = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
        let remaining_len = length.saturating_sub(5);

        if remaining_len > MAX_PAYLOAD_SIZE {
            return Err(ProtocolError::InvalidPacket(format!(
                "payload size {} exceeds maximum {}",
                remaining_len, MAX_PAYLOAD_SIZE
            )));
        }

        let mut remaining = vec![0u8; remaining_len];
        client_read.read_exact(&mut remaining).await?;

        // Check if this is an SSL or GSSENC request
        if let Some(is_ssl) = Self::check_encryption_request(&header, &remaining) {
            // Send 'N' to indicate we don't support SSL/GSSENC
            if is_ssl {
                tracing::debug!("Received SSL request, responding with 'N' (no SSL)");
            } else {
                tracing::debug!("Received GSSENC request, responding with 'N' (no GSSENC)");
            }
            client_write.write_all(b"N").await?;
            client_write.flush().await?;
            // Client will now send a regular startup message - return empty result
            return Ok(HandshakeResult::empty());
        }

        // Not an SSL request - this is a regular startup message
        // We need to forward these bytes to the upstream server
        let mut forward_bytes = Vec::with_capacity(5 + remaining_len);
        forward_bytes.extend_from_slice(&header);
        forward_bytes.extend_from_slice(&remaining);

        tracing::debug!(
            "Received startup message ({} bytes), forwarding to upstream",
            forward_bytes.len()
        );
        Ok(HandshakeResult::with_forward(forward_bytes))
    }

    async fn read_client_message(
        &self,
        reader: &mut BufferedReader,
        session_key: &str,
    ) -> ProtocolResult<ClientMessage> {
        self.read_client_message_reusing(reader, session_key, Vec::new())
            .await
    }

    async fn read_client_message_reusing(
        &self,
        reader: &mut BufferedReader,
        session_key: &str,
        buffer: Vec<u8>,
    ) -> ProtocolResult<ClientMessage> {
        Self::read_client_frame(reader, session_key, buffer).await
    }

    fn client_message_is_batchable(&self, message: &ClientMessage) -> bool {
        matches!(
            message.raw().first().copied(),
            Some(MSG_PARSE | MSG_BIND | MSG_DESCRIBE | MSG_EXECUTE | MSG_CLOSE)
        )
    }

    fn has_complete_buffered_client_message(&self, buffer: &[u8]) -> bool {
        Self::has_complete_regular_message(buffer)
    }

    async fn read_server_message(
        &self,
        reader: &mut UpstreamReader,
        session_key: &str,
    ) -> ProtocolResult<ServerMessage> {
        self.read_server_message_reusing(reader, session_key, Vec::new())
            .await
    }

    async fn read_server_message_reusing(
        &self,
        reader: &mut UpstreamReader,
        session_key: &str,
        buffer: Vec<u8>,
    ) -> ProtocolResult<ServerMessage> {
        Self::read_server_frame(reader, session_key, buffer).await
    }

    fn has_complete_buffered_server_message(&self, buffer: &[u8]) -> bool {
        Self::has_complete_regular_message(buffer)
    }

    fn create_connection_state(&self) -> Box<dyn ConnectionState> {
        Box::new(PostgresConnectionState::new())
    }

    fn quote_style(&self) -> crate::sql_parser::QuoteStyle {
        crate::sql_parser::QuoteStyle::DoubleQuote
    }

    fn normalize_table_name(&self, info: &crate::sql_parser::TableInfo) -> String {
        use super::dialect::PostgresDialect;
        use crate::engine::SqlDialect;
        PostgresDialect.normalize_and_quote_table(info)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frontend_message(message_type: u8, payload: &[u8]) -> Vec<u8> {
        let mut raw = Vec::with_capacity(payload.len() + 5);
        raw.push(message_type);
        raw.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
        raw.extend_from_slice(payload);
        raw
    }

    #[test]
    fn batches_only_extended_protocol_messages() {
        let protocol = PostgresProtocol;
        for message_type in [MSG_PARSE, MSG_BIND, MSG_DESCRIBE, MSG_EXECUTE, MSG_CLOSE] {
            let message =
                ClientMessage::new(frontend_message(message_type, &[]), ClientIntent::Other);
            assert!(protocol.client_message_is_batchable(&message));
        }

        let query = ClientMessage::new(frontend_message(MSG_QUERY, &[]), ClientIntent::Other);
        assert!(!protocol.client_message_is_batchable(&query));
    }

    #[test]
    fn detects_only_complete_buffered_frontend_messages() {
        let protocol = PostgresProtocol;
        let message = frontend_message(MSG_BIND, b"payload");

        assert!(protocol.has_complete_buffered_client_message(&message));
        assert!(protocol.has_complete_buffered_server_message(&message));
        assert!(!protocol.has_complete_buffered_client_message(&message[..message.len() - 1]));
        assert!(!protocol.has_complete_buffered_server_message(&message[..message.len() - 1]));
        assert!(!protocol.has_complete_buffered_client_message(&[MSG_BIND, 0, 0, 0, 3]));
    }

    #[test]
    fn test_parse_client_intent_query() {
        let payload = b"SELECT 1\0";
        assert_eq!(
            PostgresProtocol::parse_client_intent(Some(MSG_QUERY), payload, 0),
            ClientIntent::Query {
                sql: MessageText::Raw(0..8)
            }
        );
    }

    #[test]
    fn test_parse_client_intent_prepare() {
        let mut payload = Vec::new();
        payload.extend_from_slice(b"stmt1\0");
        payload.extend_from_slice(b"INSERT INTO users VALUES ($1)\0");
        payload.extend_from_slice(&[0x00, 0x01]); // 1 parameter

        assert_eq!(
            PostgresProtocol::parse_client_intent(Some(MSG_PARSE), &payload, 0),
            ClientIntent::Prepare {
                name: MessageText::Raw(0..5),
                sql: MessageText::Raw(6..35)
            }
        );
    }

    #[test]
    fn test_parse_client_intent_prepare_unnamed() {
        let mut payload = Vec::new();
        payload.extend_from_slice(b"\0"); // empty name
        payload.extend_from_slice(b"SELECT * FROM users\0");

        assert_eq!(
            PostgresProtocol::parse_client_intent(Some(MSG_PARSE), &payload, 0),
            ClientIntent::Prepare {
                name: MessageText::Raw(0..0),
                sql: MessageText::Raw(1..20)
            }
        );
    }

    #[test]
    fn test_parse_client_intent_bind() {
        let mut payload = Vec::new();
        payload.extend_from_slice(b"portal1\0");
        payload.extend_from_slice(b"stmt1\0");

        assert_eq!(
            PostgresProtocol::parse_client_intent(Some(MSG_BIND), &payload, 0),
            ClientIntent::Bind {
                portal: MessageText::Raw(0..7),
                statement: MessageText::Raw(8..13)
            }
        );
    }

    #[test]
    fn raw_ranges_resolve_against_the_complete_frontend_message() {
        let mut payload = Vec::new();
        payload.extend_from_slice(b"portal1\0");
        payload.extend_from_slice(b"stmt1\0");
        let raw = frontend_message(MSG_BIND, &payload);
        let intent = PostgresProtocol::parse_client_intent(Some(MSG_BIND), &raw[5..], 5);
        let message = ClientMessage::new(raw, intent);

        let ClientIntent::Bind { portal, statement } = message.intent() else {
            panic!("expected Bind intent");
        };
        assert_eq!(message.text(portal), Some("portal1"));
        assert_eq!(message.text(statement), Some("stmt1"));
    }

    #[test]
    fn test_parse_client_intent_execute() {
        let mut payload = Vec::new();
        payload.extend_from_slice(b"portal1\0");
        payload.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]); // max_rows

        assert_eq!(
            PostgresProtocol::parse_client_intent(Some(MSG_EXECUTE), &payload, 0),
            ClientIntent::Execute {
                id: MessageText::Raw(0..7)
            }
        );
    }

    #[test]
    fn test_parse_client_intent_close_statement() {
        let mut payload = Vec::new();
        payload.push(b'S');
        payload.extend_from_slice(b"stmt1\0");

        assert_eq!(
            PostgresProtocol::parse_client_intent(Some(MSG_CLOSE), &payload, 0),
            ClientIntent::Close(CloseTarget::Statement("stmt1".to_string()))
        );
    }

    #[test]
    fn test_parse_client_intent_close_portal() {
        let mut payload = Vec::new();
        payload.push(b'P');
        payload.extend_from_slice(b"portal1\0");

        assert_eq!(
            PostgresProtocol::parse_client_intent(Some(MSG_CLOSE), &payload, 0),
            ClientIntent::Close(CloseTarget::Portal("portal1".to_string()))
        );
    }

    #[test]
    fn test_parse_server_intent_prepare_ok() {
        assert_eq!(
            PostgresProtocol::parse_server_intent(Some(MSG_PARSE_COMPLETE), &[]),
            ServerIntent::PrepareOk { stmt_id: None }
        );
    }

    #[test]
    fn test_parse_server_intent_error() {
        assert_eq!(
            PostgresProtocol::parse_server_intent(Some(MSG_ERROR_RESPONSE), &[]),
            ServerIntent::Error
        );
    }

    #[test]
    fn test_parse_server_intent_other() {
        assert_eq!(
            PostgresProtocol::parse_server_intent(Some(b'C'), &[]), // CommandComplete
            ServerIntent::Other
        );
    }

    #[test]
    fn test_parse_client_intent_startup() {
        // Startup messages have no message type
        assert_eq!(
            PostgresProtocol::parse_client_intent(None, &[], 0),
            ClientIntent::Other
        );
    }

    #[test]
    fn test_check_encryption_request_ssl() {
        // SSL request: length=8, code=80877103 (0x04D2162F)
        let header: [u8; 5] = [0x00, 0x00, 0x00, 0x08, 0x04];
        let remaining = [0xD2, 0x16, 0x2F];
        assert_eq!(
            PostgresProtocol::check_encryption_request(&header, &remaining),
            Some(true)
        );
    }

    #[test]
    fn test_check_encryption_request_gssenc() {
        // GSSENC request: length=8, code=80877104 (0x04D21630)
        let header: [u8; 5] = [0x00, 0x00, 0x00, 0x08, 0x04];
        let remaining = [0xD2, 0x16, 0x30];
        assert_eq!(
            PostgresProtocol::check_encryption_request(&header, &remaining),
            Some(false)
        );
    }

    #[test]
    fn test_check_encryption_request_wrong_length() {
        // Wrong length (16 instead of 8)
        let header: [u8; 5] = [0x00, 0x00, 0x00, 0x10, 0x04];
        let remaining = [0xD2, 0x16, 0x2F];
        assert_eq!(
            PostgresProtocol::check_encryption_request(&header, &remaining),
            None
        );
    }

    #[test]
    fn test_check_encryption_request_startup_message() {
        // Startup message: length=8, protocol version 3.0 (0x00030000)
        let header: [u8; 5] = [0x00, 0x00, 0x00, 0x08, 0x00];
        let remaining = [0x03, 0x00, 0x00];
        assert_eq!(
            PostgresProtocol::check_encryption_request(&header, &remaining),
            None
        );
    }

    #[test]
    fn test_check_encryption_request_too_short() {
        // Remaining bytes too short
        let header: [u8; 5] = [0x00, 0x00, 0x00, 0x08, 0x04];
        let remaining = [0xD2, 0x16]; // Only 2 bytes, need 3
        assert_eq!(
            PostgresProtocol::check_encryption_request(&header, &remaining),
            None
        );
    }

    #[test]
    fn test_message_type_boundaries() {
        assert!(PostgresProtocol::is_message_type(b'Q'));
        assert!(PostgresProtocol::is_message_type(b'1'));
        assert!(PostgresProtocol::is_message_type(b'2'));
        assert!(PostgresProtocol::is_message_type(b'3'));
        assert!(!PostgresProtocol::is_message_type(0));
        assert!(!PostgresProtocol::is_message_type(b'4'));
    }

    #[test]
    fn test_read_cstring_rejects_missing_terminator_and_invalid_utf8() {
        assert_eq!(PostgresProtocol::read_cstring(b"unterminated"), None);
        assert_eq!(PostgresProtocol::read_cstring(&[0xff, 0]), None);
        assert_eq!(PostgresProtocol::read_cstring(b"\0"), Some(("", 1)));
    }

    #[test]
    fn test_parse_client_intent_rejects_malformed_payloads() {
        let malformed_cases: &[(Option<u8>, &[u8])] = &[
            (Some(MSG_QUERY), b"SELECT 1"),
            (Some(MSG_PARSE), b"statement"),
            (Some(MSG_PARSE), b"statement\0SELECT 1"),
            (Some(MSG_PARSE), b"statement\0\0"),
            (Some(MSG_BIND), b"portal"),
            (Some(MSG_BIND), b"portal\0statement"),
            (Some(MSG_EXECUTE), b"portal"),
            (Some(MSG_CLOSE), b""),
            (Some(MSG_CLOSE), b"S"),
            (Some(MSG_CLOSE), b"Sstatement"),
            (Some(MSG_CLOSE), b"Xname\0"),
        ];

        for (msg_type, payload) in malformed_cases {
            assert_eq!(
                PostgresProtocol::parse_client_intent(*msg_type, payload, 0),
                ClientIntent::Other
            );
        }
    }

    #[test]
    fn test_parse_server_intent_startup_message() {
        assert_eq!(
            PostgresProtocol::parse_server_intent(None, &[]),
            ServerIntent::Other
        );
    }

    #[tokio::test]
    async fn test_read_packet_rejects_oversized_regular_message() {
        let length = (MAX_PAYLOAD_SIZE as u32) + 5;
        let mut bytes = vec![MSG_QUERY];
        bytes.extend_from_slice(&length.to_be_bytes());
        let mut reader = tokio::io::BufReader::new(bytes.as_slice());

        let result = PostgresProtocol::read_packet(
            &mut reader,
            "test",
            "client.header",
            "client.payload",
            Vec::new(),
        )
        .await;
        assert!(matches!(result, Err(ProtocolError::InvalidPacket(_))));
    }

    #[tokio::test]
    async fn test_read_packet_rejects_oversized_startup_message() {
        let length = (MAX_PAYLOAD_SIZE as u32) + 6;
        let mut bytes = length.to_be_bytes().to_vec();
        bytes.push(0);
        let mut reader = tokio::io::BufReader::new(bytes.as_slice());

        let result = PostgresProtocol::read_packet(
            &mut reader,
            "test",
            "client.header",
            "client.payload",
            Vec::new(),
        )
        .await;
        assert!(matches!(result, Err(ProtocolError::InvalidPacket(_))));
    }
}
