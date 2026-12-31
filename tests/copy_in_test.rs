//! Wire-level regression tests for COPY IN, COPY OUT, and COPY BOTH:
//!
//! * COPY BOTH exchanges data in both directions and allows either side to
//!   finish first without closing the other direction,
//! * binary COPY OUT and COPY BOTH forward stream-supplied framing without
//!   appending a PGCOPY trailer,
//! * explicit row counts override output message counts, including headers,
//! * the header line of `COPY ... WITH (HEADER)` is sent as its own message
//!   but is not counted in the `COPY n` tag,
//! * an extended-protocol COPY FROM STDIN is terminated by the client's
//!   Sync after CopyDone; the connection must return to normal operation
//!   (previously the Sync was swallowed in `CopyInProgress` state and the
//!   client deadlocked waiting for ReadyForQuery),
//! * like PostgreSQL, Flush and Sync received during copy-in are ignored and
//!   any other non-copy message is a protocol violation,
//! * a simple-protocol COPY run inside a transaction leaves it open: the
//!   ReadyForQuery that follows reports the tracked transaction status
//!   (previously it was always Idle).

use std::fmt::Debug;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::channel::mpsc::{UnboundedSender, unbounded};
use futures::{Sink, SinkExt, StreamExt, stream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::time::timeout;

use pgwire::api::Type;
use pgwire::api::auth::{self, StartupHandler};
use pgwire::api::copy::CopyHandler;
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{CopyResponse, FieldInfo, Response, Tag};
use pgwire::api::stmt::QueryParser;
use pgwire::api::{ClientInfo, PgWireConnectionState, PgWireServerHandlers};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::copy::{CopyData, CopyDone};
use pgwire::messages::{PgWireBackendMessage as BackendMessage, PgWireFrontendMessage};
use pgwire::tokio::process_socket;

type SharedChunks = Arc<Mutex<Vec<Vec<u8>>>>;

/// Test processor for COPY IN, binary COPY OUT, and a COPY BOTH echo stream.
struct CopyInProcessor {
    received: SharedChunks,
}

type EchoSender = UnboundedSender<PgWireResult<CopyData>>;

fn copy_response(client: &impl ClientInfo, query: &str) -> Response {
    if query == "COPY OUT BINARY" {
        return Response::CopyOut(CopyResponse::new(1, 1, stream::empty()));
    }
    if matches!(query, "COPY OUT PGCOPY" | "COPY OUT PGCOPY EMPTY") {
        let mut first = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0".to_vec();
        let empty = query.ends_with("EMPTY");
        if !empty {
            first.extend_from_slice(b"\0\x01\xff\xff\xff\xff"); // one NULL column
        }
        let output = stream::iter([
            Ok(CopyData::new(first.into())),
            Ok(CopyData::new(b"\xff\xff".as_slice().into())),
        ]);
        return Response::CopyOut(
            CopyResponse::new(1, 1, output).with_row_count(usize::from(!empty)),
        );
    }
    if query == "COPY OUT RAW BINARY" {
        // Even a payload identical to a PGCOPY trailer can be ordinary data.
        let output = stream::iter([
            Ok(CopyData::new(b"arrow-ipc".as_slice().into())),
            Ok(CopyData::new(b"\xff\xff".as_slice().into())),
        ]);
        return Response::CopyOut(CopyResponse::new(1, 1, output));
    }
    if matches!(query, "COPY OUT CSV HEADER" | "COPY OUT CSV HEADER EMPTY") {
        // Like PostgreSQL's `COPY ... TO STDOUT WITH (FORMAT csv, HEADER)`,
        // the header line is its own CopyData message.
        let mut output = vec![Ok(CopyData::new(b"value\n".as_slice().into()))];
        if !query.ends_with("EMPTY") {
            output.push(Ok(CopyData::new(b"1\n".as_slice().into())));
        }
        return Response::CopyOut(CopyResponse::new(0, 1, stream::iter(output)).with_header(true));
    }
    if matches!(query, "COPY OUT BATCH" | "COPY BOTH BATCH") {
        // A custom binary format with a standalone header and one batch of three rows.
        let output = stream::iter([
            Ok(CopyData::new(b"schema".as_slice().into())),
            Ok(CopyData::new(b"\x01\x02\x03".as_slice().into())),
        ]);
        if query == "COPY OUT BATCH" {
            return Response::CopyOut(
                CopyResponse::new(1, 1, output)
                    .with_header(true)
                    .with_row_count(3),
            );
        }
        let (tx, rx) = unbounded();
        client.session_extensions().insert(tx);
        return Response::CopyBoth(
            CopyResponse::new(1, 1, output.chain(rx))
                .with_row_count(3)
                .with_header(true),
        );
    }
    if query == "COPY BOTH HEADER" {
        let (tx, rx) = unbounded();
        client.session_extensions().insert(tx);
        let header = stream::iter([Ok(CopyData::new(b"value\n".as_slice().into()))]);
        return Response::CopyBoth(CopyResponse::new(0, 1, header.chain(rx)).with_header(true));
    }
    if query == "COPY BOTH ERROR" {
        let output = stream::iter([
            Ok(CopyData::new(b"first".as_slice().into())),
            Ok(CopyData::new(b"second".as_slice().into())),
            Err(PgWireError::QueryCanceled),
        ]);
        return Response::CopyBoth(CopyResponse::new(0, 1, output));
    }
    if matches!(query, "COPY BOTH" | "COPY BOTH BINARY" | "COPY BOTH IDLE") {
        let (tx, rx) = unbounded();
        client.session_extensions().insert(tx);
        if query == "COPY BOTH IDLE" {
            // Stay subscribed after the handler sends its final reply.
            return Response::CopyBoth(CopyResponse::new(0, 1, rx.chain(stream::pending())));
        }
        let format = i8::from(query.ends_with("BINARY"));
        return Response::CopyBoth(CopyResponse::new(format, 1, rx));
    }
    Response::CopyIn(CopyResponse::new(
        0, // text format
        2,
        stream::empty(),
    ))
}

#[async_trait]
impl SimpleQueryHandler for CopyInProcessor {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if query.starts_with("COPY") {
            Ok(vec![copy_response(client, query)])
        } else if query.starts_with("BEGIN") {
            Ok(vec![Response::TransactionStart(Tag::new("BEGIN"))])
        } else {
            Ok(vec![Response::Execution(Tag::new("OK"))])
        }
    }
}

struct StringQueryParser;

#[async_trait]
impl QueryParser for StringQueryParser {
    type Statement = String;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        _types: &[Option<Type>],
    ) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        Ok(Some(sql.to_string()))
    }

    fn get_parameter_types(&self, _stmt: &Self::Statement) -> PgWireResult<Vec<Type>> {
        Ok(vec![])
    }

    fn get_result_schema(
        &self,
        _stmt: &Self::Statement,
        _column_format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        Ok(vec![])
    }
}

#[async_trait]
impl ExtendedQueryHandler for CopyInProcessor {
    type Statement = String;
    type QueryParser = StringQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::new(StringQueryParser)
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if portal.statement.statement.starts_with("COPY") {
            Ok(copy_response(client, &portal.statement.statement))
        } else {
            Ok(Response::Execution(Tag::new("OK")))
        }
    }
}

#[async_trait]
impl StartupHandler for CopyInProcessor {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if let PgWireFrontendMessage::Startup(startup) = &message {
            auth::save_startup_parameters_to_metadata(client, startup);
        }
        auth::finish_authentication(
            client,
            &pgwire::api::auth::DefaultServerParameterProvider::default(),
        )
        .await
    }
}

#[async_trait]
impl CopyHandler for CopyInProcessor {
    async fn on_copy_data<C>(&self, client: &mut C, copy_data: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.received.lock().unwrap().push(copy_data.data.to_vec());
        if matches!(client.state(), PgWireConnectionState::CopyBothInProgress(_)) {
            let tx = client.session_extensions().get::<EchoSender>().unwrap();
            if copy_data.data.as_ref() == b"close output" {
                tx.close_channel();
            } else if !tx.is_closed() {
                tx.unbounded_send(Ok(copy_data)).unwrap();
            }
        }
        Ok(())
    }

    async fn on_copy_done<C>(&self, client: &mut C, _done: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if matches!(client.state(), PgWireConnectionState::CopyBothInProgress(_)) {
            let tx = client.session_extensions().get::<EchoSender>().unwrap();
            if !tx.is_closed() {
                tx.unbounded_send(Ok(CopyData::new(b"bye".as_slice().into())))
                    .unwrap();
                tx.close_channel();
            }
            return Ok(());
        }
        let rows = self.received.lock().unwrap().len();
        client
            .send(BackendMessage::CommandComplete(
                Tag::new("COPY").with_rows(rows).into(),
            ))
            .await?;
        Ok(())
    }
}

struct CopyInHandlers {
    processor: Arc<CopyInProcessor>,
}

impl PgWireServerHandlers for CopyInHandlers {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.processor.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.processor.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.processor.clone()
    }

    fn copy_handler(&self) -> Arc<impl CopyHandler> {
        self.processor.clone()
    }
}

async fn spawn_server() -> (u16, SharedChunks) {
    let received: SharedChunks = Arc::new(Mutex::new(Vec::new()));
    let handlers = Arc::new(CopyInHandlers {
        processor: Arc::new(CopyInProcessor {
            received: received.clone(),
        }),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let handlers = handlers.clone();
            tokio::spawn(async move {
                let _ = process_socket(stream, None, handlers).await;
            });
        }
    });
    (port, received)
}

/// Raw frontend supporting simple and extended queries and all three COPY modes.
struct RawClient {
    reader: OwnedReadHalf,
    writer: OwnedWriteHalf,
    buffer: Vec<u8>,
}

impl RawClient {
    async fn connect(port: u16) -> Self {
        let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let (reader, writer) = stream.into_split();
        let mut client = Self {
            reader,
            writer,
            buffer: Vec::new(),
        };
        // StartupMessage: protocol 3.0, user=postgres.
        let mut startup = Vec::new();
        startup.extend_from_slice(&196608u32.to_be_bytes());
        startup.extend_from_slice(b"user\0postgres\0\0");
        client
            .write_raw(&(startup.len() as u32 + 4).to_be_bytes())
            .await;
        client.write_raw(&startup).await;
        client
    }

    async fn write_raw(&mut self, bytes: &[u8]) {
        self.writer.write_all(bytes).await.unwrap();
        self.writer.flush().await.unwrap();
    }

    async fn send(&mut self, type_byte: u8, payload: &[u8]) {
        let mut message = vec![type_byte];
        message.extend_from_slice(&(payload.len() as u32 + 4).to_be_bytes());
        message.extend_from_slice(payload);
        self.write_raw(&message).await;
    }

    async fn query(&mut self, sql: &str) {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        self.send(b'Q', &payload).await;
    }

    /// Parse: empty statement name, the query, zero parameter types.
    async fn parse(&mut self, sql: &str) {
        let mut payload = Vec::new();
        payload.push(0);
        payload.extend_from_slice(sql.as_bytes());
        payload.push(0);
        payload.extend_from_slice(&0i16.to_be_bytes());
        self.send(b'P', &payload).await;
    }

    /// Bind: empty portal/statement names, no parameter or result formats.
    async fn bind(&mut self) {
        // portal\0, statement\0, 3x i16(0): param format codes,
        // parameters, result format codes.
        let payload = vec![0u8; 8];
        self.send(b'B', &payload).await;
    }

    /// Execute: empty portal name, unlimited rows.
    async fn execute(&mut self) {
        let mut payload = Vec::new();
        payload.push(0);
        payload.extend_from_slice(&0i32.to_be_bytes());
        self.send(b'E', &payload).await;
    }

    async fn sync(&mut self) {
        self.send(b'S', &[]).await;
    }

    async fn copy_data(&mut self, data: &[u8]) {
        self.send(b'd', data).await;
    }

    async fn copy_done(&mut self) {
        self.send(b'c', &[]).await;
    }

    /// Reads the next backend message as `(type, payload)`, bounded by a
    /// timeout so regressions surface as failures instead of hangs.
    async fn next_message(&mut self) -> (u8, Vec<u8>) {
        timeout(Duration::from_secs(10), async {
            loop {
                if self.buffer.len() >= 5 {
                    let len = u32::from_be_bytes([
                        self.buffer[1],
                        self.buffer[2],
                        self.buffer[3],
                        self.buffer[4],
                    ]) as usize;
                    if self.buffer.len() > len {
                        let type_byte = self.buffer[0];
                        let payload = self.buffer[5..len + 1].to_vec();
                        self.buffer.drain(..len + 1);
                        return (type_byte, payload);
                    }
                }
                let mut chunk = [0u8; 1024];
                let read = self.reader.read(&mut chunk).await.unwrap();
                assert!(read > 0, "server closed the connection");
                self.buffer.extend_from_slice(&chunk[..read]);
            }
        })
        .await
        .expect("timed out waiting for a backend message")
    }

    /// Reads messages until one of `wanted` message types arrives and
    /// returns it.
    async fn expect(&mut self, wanted: &str) -> (u8, Vec<u8>) {
        loop {
            let (type_byte, payload) = self.next_message().await;
            if wanted.contains(type_byte as char) {
                return (type_byte, payload);
            }
        }
    }

    async fn expect_ready_for_query(&mut self) {
        let (type_byte, _) = self.expect("Z").await;
        assert_eq!(type_byte as char, 'Z');
    }
}

#[tokio::test]
async fn extended_copy_in_completes_on_sync() {
    let (port, received) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;

    // Start a copy-in through the extended query protocol.
    client.parse("COPY FROM STDIN").await;
    client.bind().await;
    client.execute().await;
    let (type_byte, _) = client.expect("GE").await;
    assert_eq!(type_byte as char, 'G', "expected CopyInResponse");

    client.copy_data(b"chunk1").await;
    client.copy_data(b"chunk2").await;
    client.copy_done().await;

    // CommandComplete for the copy; the regression was that the
    // terminating Sync below was swallowed and this never arrived.
    let (type_byte, payload) = client.expect("CE").await;
    assert_eq!(type_byte as char, 'C');
    assert_eq!(&payload[..payload.len() - 1], b"COPY 2");

    client.sync().await;
    client.expect_ready_for_query().await;

    // The connection must serve further queries.
    client.query("SELECT 1").await;
    client.expect_ready_for_query().await;

    assert_eq!(
        &*received.lock().unwrap(),
        &[b"chunk1".to_vec(), b"chunk2".to_vec()]
    );
}

#[tokio::test]
async fn sync_in_transaction_preserves_but_does_not_restart_copy() {
    let (port, _) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;
    client.query("BEGIN").await;
    client.expect_ready_for_query().await;

    client.parse("COPY FROM STDIN").await;
    client.bind().await;
    client.sync().await;
    assert_eq!(client.expect("ZE").await, (b'Z', b"T".to_vec()));
    client.execute().await;
    assert_eq!(client.expect("GE").await.0, b'G');
    client.copy_done().await;
    client.sync().await;
    assert_eq!(client.next_message().await, (b'C', b"COPY 0\0".to_vec()));
    assert_eq!(client.next_message().await, (b'Z', b"T".to_vec()));

    client.execute().await;
    client.sync().await;
    let (kind, error) = client.next_message().await;
    assert_eq!(kind, b'E');
    assert!(error.split(|&b| b == 0).any(|field| field == b"C55000"));
    assert_eq!(client.next_message().await, (b'Z', b"E".to_vec()));
}

#[tokio::test]
async fn sync_during_copy_is_ignored() {
    let (port, received) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;

    // Like rust-postgres, pipeline a Sync right after the Execute that
    // starts the copy; PostgreSQL ignores Sync and Flush in copy-in mode.
    client.parse("COPY FROM STDIN").await;
    client.bind().await;
    client.execute().await;
    client.sync().await;
    let (type_byte, _) = client.expect("GE").await;
    assert_eq!(type_byte as char, 'G', "expected CopyInResponse");

    client.copy_data(b"data").await;
    client.copy_done().await;
    let (type_byte, payload) = client.expect("CE").await;
    assert_eq!(type_byte as char, 'C');
    assert_eq!(&payload[..payload.len() - 1], b"COPY 1");

    client.sync().await;
    client.expect_ready_for_query().await;
    client.query("SELECT 1").await;
    client.expect_ready_for_query().await;

    assert_eq!(&*received.lock().unwrap(), &[b"data".to_vec()]);
}

#[tokio::test]
async fn query_during_unfinished_copy_is_rejected() {
    let (port, _received) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;

    client.parse("COPY FROM STDIN").await;
    client.bind().await;
    client.execute().await;
    client.expect("G").await;

    // Any non-copy message other than Flush and Sync aborts the copy; like
    // PostgreSQL this is a protocol violation.
    client.query("SELECT 1").await;
    let (type_byte, payload) = client.expect("EZ").await;
    assert_eq!(
        type_byte as char, 'E',
        "expected ErrorResponse, got {payload:?}"
    );

    // The connection recovers after the error.
    client.sync().await;
    client.expect_ready_for_query().await;
    client.query("SELECT 1").await;
    client.expect_ready_for_query().await;
}

#[tokio::test]
async fn copy_both_exchanges_data_and_half_closes() {
    for extended in [false, true] {
        let (port, received) = spawn_server().await;
        let mut client = RawClient::connect(port).await;
        client.expect_ready_for_query().await;
        if extended {
            client.parse("COPY BOTH").await;
            client.bind().await;
            client.execute().await;
        } else {
            client.query("COPY BOTH").await;
        }
        assert_eq!(client.expect("WE").await.0, b'W');
        // The output stream is pending until on_copy_data receives this frame.
        client.copy_data(b"ping").await;
        assert_eq!(client.next_message().await, (b'd', b"ping".to_vec()));
        if extended {
            // Client finishes first. Don't swallow the Sync following CopyDone.
            client.copy_done().await;
            client.sync().await;
            assert_eq!(client.next_message().await, (b'd', b"bye".to_vec()));
            assert_eq!(client.next_message().await.0, b'c');
            assert_eq!(client.next_message().await, (b'C', b"COPY 2\0".to_vec()));
        } else {
            // Server finishes first; the client can still send feedback.
            client.copy_data(b"close output").await;
            assert_eq!(client.next_message().await.0, b'c');
            client.copy_data(b"final feedback").await;
            client.copy_done().await;
            assert_eq!(client.next_message().await, (b'C', b"COPY 1\0".to_vec()));
            assert_eq!(received.lock().unwrap().last().unwrap(), b"final feedback");
        }
        assert_eq!(client.next_message().await.0, b'Z');
        client.query("SELECT 1").await;
        client.expect_ready_for_query().await;
    }
}

#[tokio::test]
async fn copy_both_detects_disconnect_after_copy_done_with_idle_output() {
    let (port, _) = spawn_server().await;
    for extended in [false, true] {
        let mut client = RawClient::connect(port).await;
        client.expect_ready_for_query().await;
        if extended {
            client.parse("COPY BOTH IDLE").await;
            client.bind().await;
            client.execute().await;
        } else {
            client.query("COPY BOTH IDLE").await;
        }
        assert_eq!(client.expect("WE").await.0, b'W');
        if extended {
            // Pipeline Sync in the same write as CopyDone.
            client.write_raw(b"c\0\0\0\x04S\0\0\0\x04").await;
        } else {
            client.copy_done().await;
        }
        assert_eq!(client.next_message().await, (b'd', b"bye".to_vec()));
        client.writer.shutdown().await.unwrap();
        let n = timeout(Duration::from_secs(2), client.reader.read(&mut [0]))
            .await
            .expect("server retained the connection waiting for COPY BOTH output")
            .unwrap();
        assert_eq!(n, 0);
    }
}

#[tokio::test]
async fn binary_copy_both_and_empty_copy_out_do_not_append_data() {
    let (port, _) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;
    client.query("COPY BOTH BINARY").await;
    assert_eq!(client.next_message().await.0, b'W');
    client.copy_data(&[0xff, 0xff]).await;
    assert_eq!(client.next_message().await, (b'd', vec![0xff, 0xff]));
    client.copy_done().await;
    assert_eq!(client.next_message().await, (b'd', b"bye".to_vec()));
    assert_eq!(client.next_message().await.0, b'c');
    assert_eq!(client.next_message().await, (b'C', b"COPY 2\0".to_vec()));
    assert_eq!(client.next_message().await.0, b'Z');

    client.query("COPY OUT BINARY").await;
    assert_eq!(client.next_message().await.0, b'H');
    assert_eq!(client.next_message().await.0, b'c');
    assert_eq!(client.next_message().await, (b'C', b"COPY 0\0".to_vec()));
    assert_eq!(client.next_message().await.0, b'Z');
}

#[tokio::test]
async fn binary_copy_out_forwards_only_the_supplied_frames() {
    let (port, _) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;

    // CopyOutResponse for binary format with one binary column: format=1.
    let binary_header = vec![1u8, 0, 1, 0, 1];

    // The producer supplies exactly one trailer, which is not a row.
    client.query("COPY OUT PGCOPY").await;
    assert_eq!(client.next_message().await, (b'H', binary_header.clone()));
    let (kind, first) = client.next_message().await;
    assert_eq!(kind, b'd');
    assert_eq!(&first[19..], b"\0\x01\xff\xff\xff\xff");
    assert_eq!(client.next_message().await, (b'd', vec![0xff, 0xff]));
    assert_eq!(client.next_message().await.0, b'c');
    assert_eq!(client.next_message().await, (b'C', b"COPY 1\0".to_vec()));
    assert_eq!(client.next_message().await.0, b'Z');

    client.query("COPY OUT PGCOPY EMPTY").await;
    assert_eq!(client.next_message().await, (b'H', binary_header.clone()));
    assert_eq!(client.next_message().await, (b'd', first[..19].to_vec()));
    assert_eq!(client.next_message().await, (b'd', vec![0xff, 0xff]));
    assert_eq!(client.next_message().await.0, b'c');
    assert_eq!(client.next_message().await, (b'C', b"COPY 0\0".to_vec()));
    assert_eq!(client.next_message().await.0, b'Z');

    // No opt-out and no payload sniffing: both messages count as rows.
    client.query("COPY OUT RAW BINARY").await;
    assert_eq!(client.next_message().await, (b'H', binary_header));
    assert_eq!(client.next_message().await, (b'd', b"arrow-ipc".to_vec()));
    assert_eq!(client.next_message().await, (b'd', vec![0xff, 0xff]));
    assert_eq!(client.next_message().await.0, b'c');
    assert_eq!(client.next_message().await, (b'C', b"COPY 2\0".to_vec()));
    assert_eq!(client.next_message().await.0, b'Z');
}

#[tokio::test]
async fn explicit_copy_row_count_overrides_message_and_header_counts() {
    let (port, _) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;

    for (query, response) in [("COPY OUT BATCH", b'H'), ("COPY BOTH BATCH", b'W')] {
        client.query(query).await;
        assert_eq!(client.next_message().await.0, response);
        assert_eq!(client.next_message().await, (b'd', b"schema".to_vec()));
        assert_eq!(client.next_message().await, (b'd', vec![1, 2, 3]));
        if response == b'W' {
            client.copy_data(b"close output").await;
            client.copy_done().await;
        }
        assert_eq!(client.next_message().await.0, b'c');
        assert_eq!(client.next_message().await, (b'C', b"COPY 3\0".to_vec()));
        assert_eq!(client.next_message().await.0, b'Z');
    }
}

#[tokio::test]
async fn copy_out_header_line_is_not_counted_as_a_row() {
    let (port, _) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;

    // PostgreSQL sends the header as its own CopyData message and reports
    // data rows only; pgwire used to report COPY 2 here.
    client.query("COPY OUT CSV HEADER").await;
    assert_eq!(client.next_message().await.0, b'H');
    assert_eq!(client.next_message().await, (b'd', b"value\n".to_vec()));
    assert_eq!(client.next_message().await, (b'd', b"1\n".to_vec()));
    assert_eq!(client.next_message().await.0, b'c');
    assert_eq!(client.next_message().await, (b'C', b"COPY 1\0".to_vec()));
    assert_eq!(client.next_message().await.0, b'Z');

    // A header without rows is COPY 0, not COPY 1.
    client.query("COPY OUT CSV HEADER EMPTY").await;
    assert_eq!(client.next_message().await.0, b'H');
    assert_eq!(client.next_message().await, (b'd', b"value\n".to_vec()));
    assert_eq!(client.next_message().await.0, b'c');
    assert_eq!(client.next_message().await, (b'C', b"COPY 0\0".to_vec()));
    assert_eq!(client.next_message().await.0, b'Z');
}

#[tokio::test]
async fn copy_both_header_line_is_not_counted_as_a_row() {
    let (port, _) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;
    client.query("COPY BOTH HEADER").await;
    assert_eq!(client.next_message().await.0, b'W');
    // The header line goes out first and is not a row.
    assert_eq!(client.next_message().await, (b'd', b"value\n".to_vec()));
    client.copy_data(b"ping").await;
    assert_eq!(client.next_message().await, (b'd', b"ping".to_vec()));
    client.copy_data(b"close output").await;
    assert_eq!(client.next_message().await.0, b'c');
    client.copy_done().await;
    assert_eq!(client.next_message().await, (b'C', b"COPY 1\0".to_vec()));
    assert_eq!(client.next_message().await.0, b'Z');
}

#[tokio::test]
async fn copy_both_delivers_ready_frames_before_stream_error() {
    let (port, _) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;
    client.query("COPY BOTH ERROR").await;
    assert_eq!(client.next_message().await.0, b'W');
    assert_eq!(client.next_message().await, (b'd', b"first".to_vec()));
    assert_eq!(client.next_message().await, (b'd', b"second".to_vec()));
    assert_eq!(client.next_message().await.0, b'E');
    assert_eq!(client.next_message().await.0, b'Z');
    client.query("SELECT 1").await;
    client.expect_ready_for_query().await;
}

#[tokio::test]
async fn copy_fail_aborts_pending_copy_both_output() {
    let (port, _) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;
    client.query("COPY BOTH").await;
    assert_eq!(client.next_message().await.0, b'W');
    client.send(b'f', b"stop\0").await;
    assert_eq!(client.next_message().await.0, b'E');
    assert_eq!(client.next_message().await.0, b'Z');

    // The same handler must still be able to finish a normal COPY IN.
    client.query("COPY FROM STDIN").await;
    assert_eq!(client.next_message().await.0, b'G');
    client.copy_done().await;
    assert_eq!(client.next_message().await, (b'C', b"COPY 0\0".to_vec()));
    assert_eq!(client.next_message().await.0, b'Z');
}

#[tokio::test]
async fn simple_copy_in_round_trip() {
    let (port, received) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;

    client.query("COPY FROM STDIN").await;
    let (type_byte, _) = client.expect("GE").await;
    assert_eq!(type_byte as char, 'G');

    client.copy_data(b"data").await;
    client.copy_done().await;

    let (type_byte, payload) = client.expect("CE").await;
    assert_eq!(type_byte as char, 'C');
    assert_eq!(&payload[..payload.len() - 1], b"COPY 1");
    client.expect_ready_for_query().await;

    assert_eq!(&*received.lock().unwrap(), &[b"data".to_vec()]);
}

#[tokio::test]
async fn simple_copy_in_keeps_transaction_open() {
    let (port, received) = spawn_server().await;
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;

    client.query("BEGIN").await;
    let (_, status) = client.expect("Z").await;
    assert_eq!(status, b"T");

    client.query("COPY FROM STDIN").await;
    let (type_byte, _) = client.expect("GE").await;
    assert_eq!(type_byte as char, 'G');

    client.copy_data(b"data").await;
    client.copy_done().await;

    let (type_byte, payload) = client.expect("CE").await;
    assert_eq!(type_byte as char, 'C');
    assert_eq!(&payload[..payload.len() - 1], b"COPY 1");

    // The COPY must not end the transaction it ran in.
    let (_, status) = client.expect("Z").await;
    assert_eq!(status, b"T");

    assert_eq!(&*received.lock().unwrap(), &[b"data".to_vec()]);
}
