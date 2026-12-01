//! Regression tests for the copy-in sub-protocol state machine:
//!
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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::{Sink, SinkExt, stream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{Notify, mpsc};
use tokio::time::timeout;

use pgwire::api::Type;
use pgwire::api::auth::{self, StartupHandler};
use pgwire::api::copy::CopyHandler;
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{CopyResponse, FieldInfo, Response, Tag};
use pgwire::api::stmt::QueryParser;
use pgwire::api::{ClientInfo, PgWireServerHandlers};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::copy::{CopyData, CopyDone};
use pgwire::messages::{PgWireBackendMessage as BackendMessage, PgWireFrontendMessage};
use pgwire::tokio::process_socket;

type SharedChunks = Arc<Mutex<Vec<Vec<u8>>>>;

/// Server-side processor implementing the minimal handler set: any query
/// starting with `COPY` starts a copy-in, everything else is a no-op.
struct CopyInProcessor {
    received: SharedChunks,
}

fn copy_in_response() -> Response {
    Response::CopyIn(CopyResponse::new(
        0, // text format
        2,
        stream::empty(),
    ))
}

#[async_trait]
impl SimpleQueryHandler for CopyInProcessor {
    async fn do_query<C>(&self, _client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if query.starts_with("COPY") {
            Ok(vec![copy_in_response()])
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
        _client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if portal.statement.statement.starts_with("COPY") {
            Ok(copy_in_response())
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
    async fn on_copy_data<C>(&self, _client: &mut C, copy_data: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.received.lock().unwrap().push(copy_data.data.to_vec());
        Ok(())
    }

    async fn on_copy_done<C>(&self, client: &mut C, _done: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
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

/// Raw frontend speaking enough of the wire protocol to drive both query
/// protocols and the copy-in sub-protocol.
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

struct DuplexEcho {
    outgoing: Mutex<Option<mpsc::Sender<PgWireResult<CopyData>>>>,
    pending: Mutex<Option<mpsc::Receiver<PgWireResult<CopyData>>>>,
    received: AtomicUsize,
    hold_output_open: AtomicBool,
    use_default_tag: AtomicBool,
    release_callback: Notify,
    cancel: Arc<pgwire::api::ConnectionHandle>,
}

impl DuplexEcho {
    fn new() -> Self {
        let (outgoing, pending) = mpsc::channel(1);
        Self {
            outgoing: Mutex::new(Some(outgoing)),
            pending: Mutex::new(Some(pending)),
            received: AtomicUsize::new(0),
            hold_output_open: AtomicBool::new(false),
            use_default_tag: AtomicBool::new(false),
            release_callback: Notify::new(),
            cancel: Arc::default(),
        }
    }

    fn response(&self, query: &str) -> Response {
        if query == "BEGIN" {
            return Response::TransactionStart(Tag::new("BEGIN"));
        }
        if query != "COPY BOTH" && query != "COPY TABLE" {
            return Response::Execution(Tag::new("OK"));
        }
        let receiver = self.pending.lock().unwrap().take().unwrap();
        let echo = stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|chunk| (chunk, receiver))
        });
        if query == "COPY TABLE" {
            Response::CopyBoth(CopyResponse::new(1, 1, echo))
        } else {
            Response::CopyBoth(CopyResponse::raw(1, 0, echo))
        }
    }
}

#[async_trait]
impl SimpleQueryHandler for DuplexEcho {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        client.session_extensions().insert(self.cancel.clone());
        Ok(vec![self.response(query)])
    }
}

#[async_trait]
impl ExtendedQueryHandler for DuplexEcho {
    type Statement = String;
    type QueryParser = StringQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::new(StringQueryParser)
    }

    async fn do_query<C>(
        &self,
        _client: &mut C,
        portal: &Portal<String>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        Ok(self.response(&portal.statement.statement))
    }
}

#[async_trait]
impl CopyHandler for DuplexEcho {
    async fn on_copy_data<C>(&self, _client: &mut C, data: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.received.fetch_add(1, Ordering::Relaxed);
        if data.data == b"end-output"[..] {
            self.outgoing.lock().unwrap().take();
            return Ok(());
        }
        let sender = self.outgoing.lock().unwrap().clone();
        if let Some(sender) = sender {
            let blocked = data.data == b"blocked"[..];
            let output = if data.data == b"source-error"[..] {
                Err(PgWireError::QueryCanceled)
            } else {
                Ok(data)
            };
            sender.send(output).await.unwrap();
            if blocked {
                self.release_callback.notified().await;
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
        let sender = if self.hold_output_open.load(Ordering::Relaxed) {
            None
        } else {
            self.outgoing.lock().unwrap().take()
        };
        if let Some(sender) = sender {
            sender
                .send(Ok(CopyData::new(bytes::Bytes::from_static(b"tail"))))
                .await
                .unwrap();
        }
        if self.use_default_tag.load(Ordering::Relaxed) {
            return Ok(());
        }
        let tag = Tag::new("COPY").with_rows(self.received.load(Ordering::Relaxed));
        client
            .send(PgWireBackendMessage::CommandComplete(tag.into()))
            .await?;
        Ok(())
    }
}

struct DuplexHandlers(Arc<DuplexEcho>);

impl PgWireServerHandlers for DuplexHandlers {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.0.clone()
    }
    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.0.clone()
    }
    fn copy_handler(&self) -> Arc<impl CopyHandler> {
        self.0.clone()
    }
}

async fn duplex_session() -> (RawClient, Arc<DuplexEcho>, tokio::task::JoinHandle<()>) {
    let echo = Arc::new(DuplexEcho::new());
    let handlers = DuplexHandlers(echo.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        process_socket(stream, None, handlers).await.unwrap();
    });
    let mut client = RawClient::connect(port).await;
    client.expect_ready_for_query().await;
    (client, echo, server)
}

#[tokio::test]
async fn copy_both_echoes_data_before_either_side_finishes() {
    let (mut client, echo, server) = duplex_session().await;
    client.query("BEGIN").await;
    client.expect_ready_for_query().await;
    client.query("COPY BOTH").await;
    assert_eq!(client.next_message().await, (b'W', vec![1, 0, 0]));
    // The client releases the pending input callback only after observing
    // the streamed response; polling the directions serially deadlocks.
    client.copy_data(b"blocked").await;
    assert_eq!(client.next_message().await, (b'd', b"blocked".to_vec()));
    echo.release_callback.notify_one();
    for payload in [&b""[..], &b"second"[..], &[0xff, 0xff][..]] {
        client.copy_data(payload).await;
        assert_eq!(client.next_message().await, (b'd', payload.to_vec()));
    }
    client.copy_done().await;
    assert_eq!(client.next_message().await, (b'd', b"tail".to_vec()));
    assert_eq!(client.next_message().await, (b'c', vec![]));
    assert_eq!(client.next_message().await, (b'C', b"COPY 4\0".to_vec()));
    assert_eq!(client.next_message().await, (b'Z', b"T".to_vec()));
    client.query("SELECT 1").await;
    assert_eq!(client.next_message().await, (b'C', b"OK\0".to_vec()));
    client.expect_ready_for_query().await;
    drop(client);
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn copy_both_backend_half_close_still_accepts_input() {
    let (mut client, _, server) = duplex_session().await;
    client.query("COPY BOTH").await;
    assert_eq!(client.next_message().await.0, b'W');
    client.copy_data(b"end-output").await;
    assert_eq!(client.next_message().await, (b'c', vec![]));
    client.copy_data(b"more input").await;
    client.copy_done().await;
    assert_eq!(client.next_message().await, (b'C', b"COPY 2\0".to_vec()));
    assert_eq!(client.next_message().await, (b'Z', b"I".to_vec()));
    drop(client);
    server.await.unwrap();
}

#[tokio::test]
async fn extended_copy_both_keeps_terminal_sync() {
    let (mut client, _, server) = duplex_session().await;
    client.parse("COPY BOTH").await;
    client.bind().await;
    client.execute().await;
    client.sync().await; // Early Sync is part of the Execute pipeline.
    assert_eq!(client.expect("WE").await.0, b'W');
    client.copy_data(b"x").await;
    assert_eq!(client.next_message().await, (b'd', b"x".to_vec()));
    // Terminal Sync can arrive before the iterator emits its final data.
    client.write_raw(b"c\0\0\0\x04S\0\0\0\x04").await;
    assert_eq!(client.next_message().await, (b'd', b"tail".to_vec()));
    assert_eq!(client.next_message().await, (b'c', vec![]));
    assert_eq!(client.next_message().await, (b'C', b"COPY 1\0".to_vec()));
    assert_eq!(client.next_message().await, (b'Z', b"I".to_vec()));
    drop(client);
    server.await.unwrap();
}

#[tokio::test]
async fn copy_both_errors_abort_both_directions_until_sync() {
    for source_error in [false, true] {
        let (mut client, _, server) = duplex_session().await;
        client.query("COPY BOTH").await;
        assert_eq!(client.next_message().await.0, b'W');
        if source_error {
            client.copy_data(b"source-error").await;
        } else {
            client.send(b'f', b"abort\0").await;
        }
        assert_eq!(client.next_message().await.0, b'E');
        client.query("ignored before Sync").await;
        client.sync().await;
        assert_eq!(client.next_message().await, (b'Z', b"I".to_vec()));
        client.query("next query").await;
        assert_eq!(client.next_message().await, (b'C', b"OK\0".to_vec()));
        client.expect_ready_for_query().await;
        drop(client);
        server.await.unwrap();
    }
}

#[tokio::test]
async fn copy_both_disconnect_releases_pending_callback_and_iterator() {
    let (mut client, echo, server) = duplex_session().await;
    client.query("COPY BOTH").await;
    assert_eq!(client.next_message().await.0, b'W');
    client.copy_data(b"blocked").await;
    assert_eq!(client.next_message().await, (b'd', b"blocked".to_vec()));
    drop(client);
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
    assert!(echo.outgoing.lock().unwrap().as_ref().unwrap().is_closed());
}

#[tokio::test]
async fn copy_both_abort_interrupts_pending_callback() {
    for cancel_request in [false, true] {
        let (mut client, echo, server) = duplex_session().await;
        client.query("COPY BOTH").await;
        assert_eq!(client.next_message().await.0, b'W');
        client.copy_data(b"blocked").await;
        assert_eq!(client.next_message().await, (b'd', b"blocked".to_vec()));
        if cancel_request {
            assert!(echo.cancel.cancel().await);
        } else {
            client.send(b'f', b"abort\0").await;
        }
        assert_eq!(client.next_message().await.0, b'E');
        client.sync().await;
        client.expect_ready_for_query().await;
        assert!(echo.outgoing.lock().unwrap().as_ref().unwrap().is_closed());
        drop(client);
        server.await.unwrap();
    }
}

#[tokio::test]
async fn copy_both_rejects_data_after_frontend_half_close() {
    let (mut client, echo, server) = duplex_session().await;
    echo.hold_output_open.store(true, Ordering::Relaxed);
    client.query("COPY BOTH").await;
    assert_eq!(client.next_message().await.0, b'W');
    client.copy_done().await;
    client.copy_data(b"too late").await;
    let (tag, error) = client.next_message().await;
    assert_eq!(tag, b'E');
    assert!(error.windows(6).any(|bytes| bytes == b"C08P01"));
    client.sync().await;
    client.expect_ready_for_query().await;
    drop(client);
    server.await.unwrap();
}

#[tokio::test]
async fn copy_both_disconnect_after_pipelined_sync_drops_producer() {
    let (mut client, echo, server) = duplex_session().await;
    echo.hold_output_open.store(true, Ordering::Relaxed);
    client.parse("COPY BOTH").await;
    client.bind().await;
    client.execute().await;
    assert_eq!(client.expect("WE").await.0, b'W');
    client.write_raw(b"c\0\0\0\x04S\0\0\0\x04").await;
    drop(client);
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
    assert!(echo.outgoing.lock().unwrap().as_ref().unwrap().is_closed());
}

#[tokio::test]
async fn copy_both_detects_disconnect_beyond_the_next_command() {
    for terminate in [true, false] {
        let (mut client, echo, server) = duplex_session().await;
        echo.hold_output_open.store(true, Ordering::Relaxed);
        client.parse("COPY BOTH").await;
        client.bind().await;
        client.execute().await;
        assert_eq!(client.expect("WE").await.0, b'W');
        client.copy_done().await;
        client.sync().await;
        client.query("SELECT 1").await;
        if terminate {
            client.send(b'X', &[]).await;
        }
        // Terminate must work even if the peer waits for the server to close.
        let _keep_socket_open = terminate.then_some(client);
        timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        assert!(echo.outgoing.lock().unwrap().as_ref().unwrap().is_closed());
    }
}

#[tokio::test]
async fn next_copy_both_consumes_previously_buffered_input_first() {
    use pgwire::api::copy::enable_copy_both;
    use pgwire::api::{DefaultClient, PgWireConnectionState};
    use pgwire::messages::simplequery::Query;
    use pgwire::tokio::server::{PgWireMessageServerCodec, drive_copy_both};
    use tokio_util::codec::Framed;

    let (transport, _peer) = tokio::io::duplex(4096);
    let info = DefaultClient::<String>::new(([127, 0, 0, 1], 5432).into(), false);
    let mut socket = Framed::new(transport, PgWireMessageServerCodec::new(info));
    socket.set_state(PgWireConnectionState::ReadyForQuery);
    enable_copy_both(&socket, Duration::from_secs(1));
    let handler = DuplexEcho::new();
    handler
        .on_query(&mut socket, Query::new("COPY BOTH".to_owned()))
        .await
        .unwrap();
    let mut queued = [
        PgWireFrontendMessage::CopyData(CopyData::new(bytes::Bytes::from_static(b"cached"))),
        PgWireFrontendMessage::CopyDone(CopyDone::new()),
        PgWireFrontendMessage::Query(Query::new("later".to_owned())),
    ]
    .into();
    let connected = timeout(
        Duration::from_secs(1),
        drive_copy_both(&mut socket, &handler, &mut queued),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(connected);
    assert_eq!(handler.received.load(Ordering::Relaxed), 1);
    assert!(
        matches!(queued.pop_front(), Some(PgWireFrontendMessage::Query(q)) if q.query == "later")
    );
    assert!(queued.is_empty());
}

#[tokio::test]
async fn standalone_copy_both_streams_to_a_plain_sink() {
    use futures::StreamExt;
    let (tx, rx) = futures::channel::mpsc::unbounded();
    let mut sink = tx.sink_map_err(std::io::Error::other);
    let chunks = stream::iter(
        [&b""[..], &b"payload"[..]].map(|data| Ok(CopyData::new(bytes::Bytes::from_static(data)))),
    );
    pgwire::api::copy::send_copy_both_response(&mut sink, CopyResponse::new(1, 1, chunks))
        .await
        .unwrap();
    drop(sink);
    let frames: Vec<_> = rx.collect().await;
    assert!(matches!(&frames[..], [
        BackendMessage::CopyBothResponse(_), BackendMessage::CopyData(row),
        BackendMessage::CopyData(trailer), BackendMessage::CopyDone(_),
        BackendMessage::CommandComplete(tag)
    ] if row.data.as_ref() == b"payload" && trailer.data.as_ref() == [0xff, 0xff] && tag.tag == "COPY 1"));
}

#[tokio::test]
async fn duplex_fallback_tag_counts_table_rows_or_raw_frames() {
    for raw in [false, true] {
        let (mut client, echo, server) = duplex_session().await;
        echo.use_default_tag.store(true, Ordering::Relaxed);
        client
            .query(if raw { "COPY BOTH" } else { "COPY TABLE" })
            .await;
        assert_eq!(client.next_message().await.0, b'W');
        client.copy_data(b"").await;
        client.copy_data(b"payload").await;
        if raw {
            assert_eq!(client.next_message().await, (b'd', vec![]));
        }
        assert_eq!(client.next_message().await, (b'd', b"payload".to_vec()));
        if raw {
            client.copy_data(&[0xff, 0xff]).await;
            assert_eq!(client.next_message().await, (b'd', vec![0xff, 0xff]));
        }
        client.copy_done().await;
        assert_eq!(client.next_message().await, (b'd', b"tail".to_vec()));
        if !raw {
            assert_eq!(client.next_message().await, (b'd', vec![0xff, 0xff]));
        }
        assert_eq!(client.next_message().await, (b'c', vec![]));
        let tag = if raw { b"COPY 4\0" } else { b"COPY 2\0" };
        assert_eq!(client.next_message().await, (b'C', tag.to_vec()));
        client.expect_ready_for_query().await;
        drop(client);
        server.await.unwrap();
    }
}
