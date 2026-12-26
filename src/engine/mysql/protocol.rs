use async_trait::async_trait;
use tokio::io::{AsyncBufRead, AsyncReadExt};

use crate::bench::BenchGuard;
use crate::engine::{
    read_wire_payload, BufferedReader, BuiltInWireProtocol, ClientIntent, ClientMessage,
    CloseTarget, ConnectionState, MessageText, ProtocolError, ProtocolResult, ServerIntent,
    ServerMessage, UpstreamReader, WireProtocol, MAX_PAYLOAD_SIZE,
};

use super::MySqlConnectionState;

// MySQL command bytes
const COM_QUERY: u8 = 0x03;
const COM_STMT_PREPARE: u8 = 0x16;
const COM_STMT_EXECUTE: u8 = 0x17;
const COM_STMT_CLOSE: u8 = 0x19;

// MySQL response indicators
const ERR_PACKET: u8 = 0xFF;

const PACKET_HEADER_LEN: usize = 4;

pub struct MySqlProtocol;

impl MySqlProtocol {
    // The tracking proxy reads plaintext packets. Do not advertise CLIENT_SSL
    // on the initial protocol 10 greeting. Passthrough keeps the original bytes.
    pub(crate) fn filter_greeting(frame: &mut [u8]) {
        let Some([0, 10, payload @ ..]) = frame.get_mut(3..) else {
            return;
        };
        let Some(end) = payload.iter().position(|&b| b == 0) else {
            return;
        };
        // NUL, connection id, auth seed, filler, low capability byte.
        if let Some(high) = payload.get_mut(end + 1 + 4 + 8 + 1 + 1) {
            *high &= !0x08;
        }
    }

    pub(crate) fn buffered_frame_length(buffer: &[u8]) -> Option<usize> {
        let length = Self::payload_length(buffer.first_chunk::<PACKET_HEADER_LEN>()?);
        let size = PACKET_HEADER_LEN + length;
        (length <= MAX_PAYLOAD_SIZE && buffer.len() >= size).then_some(size)
    }

    pub(crate) async fn read_client_frame(
        reader: &mut BufferedReader,
        session_key: &str,
        buffer: Vec<u8>,
    ) -> ProtocolResult<ClientMessage> {
        let raw = Self::read_packet(
            reader,
            session_key,
            "read_client.header",
            "read_client.payload",
            buffer,
        )
        .await?;
        let intent = {
            let _bench = BenchGuard::for_key(session_key, "read_client.parse");
            Self::parse_client_intent(&raw[PACKET_HEADER_LEN..], PACKET_HEADER_LEN)
        };
        Ok(ClientMessage::new(raw, intent))
    }

    pub(crate) async fn read_server_frame(
        reader: &mut UpstreamReader,
        session_key: &str,
        buffer: Vec<u8>,
    ) -> ProtocolResult<ServerMessage> {
        let raw = Self::read_packet(
            reader,
            session_key,
            "read_server.header",
            "read_server.payload",
            buffer,
        )
        .await?;
        let intent = {
            let _bench = BenchGuard::for_key(session_key, "read_server.parse");
            Self::parse_server_intent(&raw[PACKET_HEADER_LEN..])
        };
        Ok(ServerMessage::new(raw, intent))
    }

    fn payload_length(header: &[u8; PACKET_HEADER_LEN]) -> usize {
        u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize
    }

    async fn read_packet<R: AsyncBufRead + Unpin>(
        reader: &mut R,
        session_key: &str,
        header_operation: &'static str,
        payload_operation: &'static str,
        mut raw: Vec<u8>,
    ) -> ProtocolResult<Vec<u8>> {
        raw.clear();
        // MySQL packet header: [payload_length: 3 LE][sequence_id: 1]
        let mut header = [0u8; PACKET_HEADER_LEN];
        {
            let _bench = BenchGuard::for_key(session_key, header_operation);
            reader.read_exact(&mut header).await?;
        }

        let payload_length = Self::payload_length(&header);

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

        Ok(raw)
    }

    fn parse_client_intent(payload: &[u8], payload_offset: usize) -> ClientIntent {
        if payload.is_empty() {
            return ClientIntent::Other;
        }

        match payload[0] {
            COM_QUERY => {
                let sql_bytes = &payload[1..];
                let sql_start = sql_bytes.iter().position(|&b| b > 0x1f).unwrap_or(0);
                ClientIntent::Query {
                    sql: MessageText::Raw(
                        payload_offset + 1 + sql_start..payload_offset + payload.len(),
                    ),
                }
            }
            COM_STMT_PREPARE => {
                // MySQL doesn't have named prepared statements; name comes from response
                ClientIntent::Prepare {
                    name: MessageText::Owned(String::new()),
                    sql: MessageText::Raw(payload_offset + 1..payload_offset + payload.len()),
                }
            }
            COM_STMT_EXECUTE if payload.len() >= 5 => {
                let stmt_id = u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]);
                ClientIntent::ExecuteId(stmt_id)
            }
            COM_STMT_CLOSE if payload.len() >= 5 => {
                let stmt_id = u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]);
                ClientIntent::Close(CloseTarget::Statement(stmt_id.to_string()))
            }
            _ => ClientIntent::Other,
        }
    }

    fn parse_server_intent(payload: &[u8]) -> ServerIntent {
        if payload.is_empty() {
            return ServerIntent::Other;
        }

        if payload[0] == ERR_PACKET {
            return ServerIntent::Error;
        }

        // The reserved byte is zero. Clients that request optional
        // result-set metadata can receive an extra byte after the warnings.
        if matches!(payload.len(), 12 | 13) && payload[0] == 0x00 && payload[9] == 0 {
            let stmt_id = u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]);
            return ServerIntent::PrepareOk {
                stmt_id: Some(stmt_id),
            };
        }

        ServerIntent::Other
    }
}

#[async_trait]
impl WireProtocol for MySqlProtocol {
    fn built_in(&self) -> Option<BuiltInWireProtocol> {
        Some(BuiltInWireProtocol::MySql)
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
        Self::buffered_frame_length(buffer).is_some()
    }

    fn create_connection_state(&self) -> Box<dyn ConnectionState> {
        Box::new(MySqlConnectionState::new())
    }

    fn quote_style(&self) -> crate::sql_parser::QuoteStyle {
        crate::sql_parser::QuoteStyle::Backtick
    }

    fn normalize_table_name(&self, info: &crate::sql_parser::TableInfo) -> String {
        use super::dialect::MySqlDialect;
        use crate::engine::SqlDialect;
        MySqlDialect.normalize_and_quote_table(info)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fragmented_packets_reuse_storage_without_consuming_the_next_header() {
        let bytes = [3, 0, 0, 7, 10, 11, 12, 1, 0, 0, 8, 13];
        let mut reader = tokio::io::BufReader::with_capacity(2, bytes.as_slice());
        let raw = Vec::with_capacity(64);
        let allocation = raw.as_ptr();
        let first = MySqlProtocol::read_packet(&mut reader, "test", "header", "payload", raw)
            .await
            .unwrap();
        assert_eq!(first, bytes[..7]);
        let second = MySqlProtocol::read_packet(&mut reader, "test", "header", "payload", first)
            .await
            .unwrap();
        assert_eq!(second, bytes[7..]);
        assert_eq!(second.as_ptr(), allocation);
    }

    #[test]
    fn batches_only_complete_buffered_server_packets() {
        let protocol = MySqlProtocol;
        // A 257-byte payload needs both low length bytes; the fourth byte is
        // a sequence ID and must not contribute to the length.
        let mut packet = vec![1, 1, 0, 42];
        packet.resize(PACKET_HEADER_LEN + 257, 0xAB);
        for split in [0, 3, PACKET_HEADER_LEN, packet.len() - 1] {
            assert!(!protocol.has_complete_buffered_server_message(&packet[..split]));
        }
        assert!(protocol.has_complete_buffered_server_message(&packet));
        packet.extend_from_slice(&[2, 0]); // Incomplete header of the next packet.
        assert!(protocol.has_complete_buffered_server_message(&packet));
        assert!(protocol.has_complete_buffered_server_message(&[0, 0, 0, 43]));
        assert!(!protocol.has_complete_buffered_server_message(&[0, 0, 1, 44]));
    }

    #[test]
    fn tracking_greeting_clears_only_client_ssl() {
        let mut packet = b"\x14\0\0\0\x0a8.4\0abcd12345678\0\xff\xff\x21".to_vec();
        let mut expected = packet.clone();
        expected[23] = 0xf7;
        MySqlProtocol::filter_greeting(&mut packet);
        assert_eq!(packet, expected);
    }

    #[test]
    fn test_parse_client_intent_query() {
        let payload = [COM_QUERY, b'S', b'E', b'L', b'E', b'C', b'T', b' ', b'1'];
        assert_eq!(
            MySqlProtocol::parse_client_intent(&payload, 0),
            ClientIntent::Query {
                sql: MessageText::Raw(1..9)
            }
        );
    }

    #[test]
    fn test_parse_client_intent_query_with_leading_nulls() {
        let payload = [
            COM_QUERY, 0x00, 0x00, b'S', b'E', b'L', b'E', b'C', b'T', b' ', b'1',
        ];
        assert_eq!(
            MySqlProtocol::parse_client_intent(&payload, 0),
            ClientIntent::Query {
                sql: MessageText::Raw(3..11)
            }
        );
    }

    #[test]
    fn test_parse_client_intent_prepare() {
        let mut payload = vec![COM_STMT_PREPARE];
        payload.extend_from_slice(b"INSERT INTO users VALUES (?)");
        assert_eq!(
            MySqlProtocol::parse_client_intent(&payload, 0),
            ClientIntent::Prepare {
                name: MessageText::Owned(String::new()),
                sql: MessageText::Raw(1..29)
            }
        );
    }

    #[test]
    fn raw_range_resolves_against_the_complete_mysql_message() {
        let payload = [COM_QUERY, b'S', b'E', b'L', b'E', b'C', b'T', b' ', b'1'];
        let mut raw = vec![payload.len() as u8, 0, 0, 0];
        raw.extend_from_slice(&payload);
        let intent = MySqlProtocol::parse_client_intent(&raw[4..], 4);
        let message = ClientMessage::new(raw, intent);

        let ClientIntent::Query { sql } = message.intent() else {
            panic!("expected Query intent");
        };
        assert_eq!(message.text(sql), Some("SELECT 1"));
    }

    #[test]
    fn test_parse_client_intent_execute() {
        let payload = [
            COM_STMT_EXECUTE,
            0x2A,
            0x00,
            0x00,
            0x00, // stmt_id = 42
            0x00, // flags
        ];
        assert_eq!(
            MySqlProtocol::parse_client_intent(&payload, 0),
            ClientIntent::ExecuteId(42)
        );
    }

    #[test]
    fn test_parse_client_intent_close() {
        let payload = [COM_STMT_CLOSE, 0x2A, 0x00, 0x00, 0x00];
        assert_eq!(
            MySqlProtocol::parse_client_intent(&payload, 0),
            ClientIntent::Close(CloseTarget::Statement("42".to_string()))
        );
    }

    #[test]
    fn test_parse_client_intent_other() {
        let payload = [0x01]; // COM_QUIT
        assert_eq!(
            MySqlProtocol::parse_client_intent(&payload, 0),
            ClientIntent::Other
        );
    }

    #[test]
    fn test_parse_client_intent_rejects_empty_and_short_statement_commands() {
        assert_eq!(
            MySqlProtocol::parse_client_intent(&[], 0),
            ClientIntent::Other
        );
        assert_eq!(
            MySqlProtocol::parse_client_intent(&[COM_STMT_EXECUTE, 1, 2, 3], 0),
            ClientIntent::Other
        );
        assert_eq!(
            MySqlProtocol::parse_client_intent(&[COM_STMT_CLOSE, 1, 2, 3], 0),
            ClientIntent::Other
        );
    }

    #[test]
    fn test_parse_server_intent_prepare_ok() {
        let payload = [
            0x00, // status OK
            0x2A, 0x00, 0x00, 0x00, // stmt_id = 42
            0x01, 0x00, // num_columns = 1
            0x02, 0x00, // num_params = 2
            0x00, // reserved
            0x00, 0x00, // warning_count = 0
        ];
        assert_eq!(
            MySqlProtocol::parse_server_intent(&payload),
            ServerIntent::PrepareOk { stmt_id: Some(42) }
        );
    }

    #[test]
    fn recognizes_optional_metadata_and_ignores_long_binary_rows() {
        let mut payload = [0; 13];
        payload[1] = 42;
        payload[12] = 1;
        assert_eq!(
            MySqlProtocol::parse_server_intent(&payload),
            ServerIntent::PrepareOk { stmt_id: Some(42) }
        );
        assert_eq!(
            MySqlProtocol::parse_server_intent(&[0; 20]),
            ServerIntent::Other
        );
    }

    #[test]
    fn test_parse_server_intent_error() {
        let payload = [0xFF, 0x00, 0x00, 0x00, 0x00];
        assert_eq!(
            MySqlProtocol::parse_server_intent(&payload),
            ServerIntent::Error
        );
    }

    #[test]
    fn test_parse_server_intent_other() {
        let payload = [0x00, 0x00, 0x00]; // Too short for prepare_ok
        assert_eq!(
            MySqlProtocol::parse_server_intent(&payload),
            ServerIntent::Other
        );
    }

    #[test]
    fn test_parse_server_intent_rejects_empty_and_non_prepare_packets() {
        assert_eq!(MySqlProtocol::parse_server_intent(&[]), ServerIntent::Other);
        assert_eq!(
            MySqlProtocol::parse_server_intent(&[0x01; 12]),
            ServerIntent::Other
        );
    }
}
