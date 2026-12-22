//! Cancellation after do_query returns, including subsequent Execute messages.

use std::fmt::Debug;
use std::pin::pin;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::{FutureExt, Sink, Stream, channel::mpsc, poll, stream};
use tokio::io::{AsyncReadExt, DuplexStream, duplex};
use tokio_util::codec::Framed;

use pgwire::api::portal::{Portal, PortalExecutionState};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{QueryResponse, Response, Tag};
use pgwire::api::stmt::{NoopQueryParser, StoredStatement};
use pgwire::api::store::PortalStore;
use pgwire::api::{
    ClientInfo, ClientPortalStore, ConnectionHandle, DefaultClient, PgWireConnectionState,
};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::data::DataRow;
use pgwire::messages::extendedquery::Execute;
use pgwire::messages::response::TransactionStatus;
use pgwire::messages::simplequery::Query;
use pgwire::tokio::server::{PgWireMessageServerCodec, process_error};

struct StreamingHandler(Mutex<Option<QueryResponse>>);

impl StreamingHandler {
    fn new(rows: impl Stream<Item = PgWireResult<DataRow>> + Send + 'static) -> Self {
        Self(Mutex::new(Some(QueryResponse::new(Arc::default(), rows))))
    }

    fn response(&self) -> Response {
        Response::Query(self.0.lock().unwrap().take().expect("query executed twice"))
    }
}

#[async_trait]
impl SimpleQueryHandler for StreamingHandler {
    async fn do_query<C>(&self, _: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        let mut responses = match query {
            "BEGIN; SELECT 1" => vec![Response::TransactionStart(Tag::new("BEGIN"))],
            "COMMIT; SELECT 1" => vec![Response::TransactionEnd(Tag::new("COMMIT"))],
            _ => vec![],
        };
        responses.push(self.response());
        Ok(responses)
    }
}

#[async_trait]
impl ExtendedQueryHandler for StreamingHandler {
    type Statement = String;
    type QueryParser = NoopQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::new(NoopQueryParser)
    }

    async fn do_query<C>(&self, _: &mut C, _: &Portal<String>, _: usize) -> PgWireResult<Response>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        Ok(self.response())
    }
}

fn client(
    io: DuplexStream,
) -> (
    Framed<DuplexStream, PgWireMessageServerCodec<String>>,
    Arc<ConnectionHandle>,
) {
    let mut info = DefaultClient::new(([127, 0, 0, 1], 5432).into(), false);
    info.set_state(PgWireConnectionState::ReadyForQuery);
    let handle = Arc::new(ConnectionHandle::new());
    info.session_extensions().insert(handle.clone());
    (Framed::new(io, PgWireMessageServerCodec::new(info)), handle)
}

// Drive the query to its first pending read/write before firing cancellation.
// No sleeps, and a dropped or unpolled receiver fails instead of hanging.
async fn cancel(
    handle: &ConnectionHandle,
    query: impl Future<Output = PgWireResult<()>>,
) -> PgWireError {
    let mut query = pin!(query);
    assert!(poll!(&mut query).is_pending());
    assert!(handle.cancel().await);
    let err = query
        .now_or_never()
        .expect("query ignored cancellation")
        .unwrap_err();
    assert_eq!(err.code(), "57014");
    err
}

#[tokio::test]
async fn cancel_simple_stream_and_reuse_connection() {
    let (io, _peer) = duplex(4096);
    let (mut client, handle) = client(io);
    let (tx, rx) = mpsc::unbounded();
    tx.unbounded_send(Ok(DataRow::default())).unwrap();
    let handler = StreamingHandler::new(rx);
    let err = cancel(
        &handle,
        handler.on_query(&mut client, Query::new("SELECT 1".into())),
    )
    .await;
    assert!(tx.is_closed());
    process_error(&mut client, err, false).await.unwrap();
    StreamingHandler::new(stream::empty())
        .on_query(&mut client, Query::new("SELECT 1 WHERE FALSE".into()))
        .await
        .unwrap();
}

#[tokio::test]
async fn cancel_after_transaction_boundary_reports_correct_ready_status() {
    use TransactionStatus::{Error, Idle, Transaction};
    for (query, initial, expected) in [
        ("BEGIN; SELECT 1", Idle, Error),
        ("COMMIT; SELECT 1", Transaction, Idle),
    ] {
        let (io, mut peer) = duplex(4096);
        let (mut client, handle) = client(io);
        client.set_transaction_status(initial);
        let handler = StreamingHandler::new(stream::pending());
        let err = cancel(
            &handle,
            handler.on_query(&mut client, Query::new(query.into())),
        )
        .await;
        process_error(&mut client, err, false).await.unwrap();
        assert_eq!(client.transaction_status(), expected);
        drop(client);
        let mut wire = Vec::new();
        peer.read_to_end(&mut wire).await.unwrap();
        assert!(wire.ends_with(&[b'Z', 0, 0, 0, 5, expected as u8]));
    }
}

#[tokio::test]
async fn dropping_a_direct_fetch_invalidates_the_cursor() {
    // Stop either waiting for another row or yielding during a ready batch.
    for available in [1, 2000] {
        let stmt = StoredStatement::new("s".into(), "SELECT 1".to_owned(), vec![]);
        let portal = Portal::new_cursor("p".into(), Arc::new(stmt));
        let (tx, rx) = mpsc::unbounded();
        for _ in 0..available {
            tx.unbounded_send(Ok(DataRow::default())).unwrap();
        }
        portal.start(QueryResponse::new(Arc::default(), rx)).await;
        assert!(portal.fetch(1500).now_or_never().is_none());
        assert!(tx.is_closed());
        assert!(matches!(
            *portal.state.lock().await,
            PortalExecutionState::Finished
        ));
    }
}

#[tokio::test]
async fn cancel_initial_and_resumed_portal_fetch() {
    for resume in [false, true] {
        let (io, _peer) = duplex(4096);
        let (mut client, handle) = client(io);
        let (tx, rx) = mpsc::unbounded();
        tx.unbounded_send(Ok(DataRow::default())).unwrap();
        let handler = StreamingHandler::new(rx);
        let stmt = StoredStatement::new("s".into(), "SELECT 1".into(), vec![]);
        // Retain a reference to verify cancellation releases the stream itself.
        let portal = Arc::new(Portal::new_cursor("p".into(), Arc::new(stmt)));
        client.portal_store().put_portal(portal.clone());
        if resume {
            handler
                .on_execute(&mut client, Execute::new(Some("p".into()), 1))
                .await
                .unwrap();
            assert!(!tx.is_closed());
        }
        let err = cancel(
            &handle,
            handler.on_execute(&mut client, Execute::new(Some("p".into()), 0)),
        )
        .await;
        assert!(tx.is_closed());
        assert!(client.portal_store().get_portal("p").is_none());
        process_error(&mut client, err, true).await.unwrap();
        assert!(matches!(
            client.state(),
            PgWireConnectionState::AwaitingSync
        ));
    }
}

#[tokio::test]
async fn cancel_always_ready_rows_without_backpressure() {
    let (io, _peer) = duplex(64 * 1024);
    let (mut client, handle) = client(io);
    let rows = stream::iter((0..4096).map(|_| Ok(DataRow::default())));
    let handler = StreamingHandler::new(rows);
    cancel(
        &handle,
        handler.on_query(&mut client, Query::new("SELECT 1".into())),
    )
    .await;
}

#[tokio::test]
async fn cancel_while_writing_rows() {
    let (io, _peer) = duplex(1);
    let (mut client, handle) = client(io);
    client.set_backpressure_boundary(1);
    let rows = stream::iter([Ok(DataRow::default()), Ok(DataRow::default())]);
    let handler = StreamingHandler::new(rows);
    cancel(
        &handle,
        handler.on_query(&mut client, Query::new("SELECT 1".into())),
    )
    .await;
}
