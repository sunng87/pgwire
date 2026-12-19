use std::io;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::BytesMut;
use futures::{SinkExt, StreamExt, join};
#[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
use rustls_pki_types::CertificateDer;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadHalf, WriteHalf};
use tokio::net::TcpStream;
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::select;
use tokio::time::{Duration, Sleep, sleep};
#[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
use tokio_rustls::server::TlsStream;
use tokio_util::codec::{Decoder, Encoder, Framed, FramedParts};

use crate::api::auth::StartupHandler;
use crate::api::cancel::CancelHandler;
use crate::api::copy::{CopyBoth, CopyEvent, CopyHandler};
use crate::api::query::{ExtendedQueryHandler, SimpleQueryHandler, send_ready_for_query};
use crate::api::results::SendableCopyDataStream;
use crate::api::{
    ClientInfo, ClientPortalStore, DefaultClient, ErrorHandler, PgWireConnectionState,
    PgWireServerHandlers,
};
use crate::error::{ErrorInfo, PgWireError, PgWireResult, SEVERITY_ERROR};
use crate::messages::cancel::CancelRequest;
use crate::messages::response::{GssEncResponse, ReadyForQuery, SslResponse, TransactionStatus};
use crate::messages::startup::SecretKey;
use crate::messages::{
    DecodeContext, PgWireBackendMessage, PgWireFrontendMessage, ProtocolVersion,
    SslNegotiationMetaMessage,
};

mod proxy;
pub use proxy::{ProxiedTcpStream, ProxyProtocolConfig, ensure_proxy_protocol};

/// startup timeout
const STARTUP_TIMEOUT_MILLIS: u64 = 60_000;

/// Codec for encoding and decoding PostgreSQL wire protocol messages on the server side.
#[non_exhaustive]
#[derive(new)]
pub struct PgWireMessageServerCodec<S> {
    pub client_info: DefaultClient<S>,
    #[new(default)]
    decode_context: DecodeContext,
    #[new(default)]
    copy_both_stream: Option<SendableCopyDataStream>,
}

impl<S: std::fmt::Debug> std::fmt::Debug for PgWireMessageServerCodec<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgWireMessageServerCodec")
            .field("client_info", &self.client_info)
            .field("decode_context", &self.decode_context)
            .field("has_copy_both_stream", &self.copy_both_stream.is_some())
            .finish()
    }
}

impl<S> Decoder for PgWireMessageServerCodec<S> {
    type Item = PgWireFrontendMessage;
    type Error = PgWireError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        self.decode_context.protocol_version = self.client_info.protocol_version;

        match self.client_info.state() {
            PgWireConnectionState::AwaitingSslRequest => {
                self.decode_context.awaiting_frontend_ssl = true;
                self.decode_context.awaiting_frontend_startup = true;
            }

            PgWireConnectionState::AwaitingStartup => {
                self.decode_context.awaiting_frontend_ssl = false;
                self.decode_context.awaiting_frontend_startup = true;
            }

            _ => {
                self.decode_context.awaiting_frontend_startup = false;
                self.decode_context.awaiting_frontend_ssl = false;
            }
        }

        PgWireFrontendMessage::decode(src, &self.decode_context)
    }
}

impl<S> Encoder<PgWireBackendMessage> for PgWireMessageServerCodec<S> {
    type Error = io::Error;

    fn encode(
        &mut self,
        item: PgWireBackendMessage,
        dst: &mut bytes::BytesMut,
    ) -> Result<(), Self::Error> {
        // Every ReadyForQuery is encoded here, so the opt-in ends with the
        // query cycle, see `ClientInfo::set_cancel_on_disconnect`.
        if matches!(item, PgWireBackendMessage::ReadyForQuery(_)) {
            self.client_info.set_cancel_on_disconnect(false);
        }
        item.encode(dst).map_err(Into::into)
    }
}

impl<T, S> ClientInfo for Framed<T, PgWireMessageServerCodec<S>> {
    fn socket_addr(&self) -> std::net::SocketAddr {
        self.codec().client_info.socket_addr
    }

    fn is_secure(&self) -> bool {
        self.codec().client_info.is_secure
    }

    fn pid_and_secret_key(&self) -> (i32, SecretKey) {
        self.codec().client_info.pid_and_secret_key()
    }

    fn set_pid_and_secret_key(&mut self, pid: i32, secret_key: SecretKey) {
        self.codec_mut()
            .client_info
            .set_pid_and_secret_key(pid, secret_key);
    }

    fn protocol_version(&self) -> ProtocolVersion {
        self.codec().client_info.protocol_version()
    }

    fn set_protocol_version(&mut self, version: ProtocolVersion) {
        self.codec_mut().client_info.set_protocol_version(version);
    }

    fn state(&self) -> PgWireConnectionState {
        self.codec().client_info.state
    }

    fn set_state(&mut self, new_state: PgWireConnectionState) {
        let codec = self.codec_mut();
        if !matches!(new_state, PgWireConnectionState::CopyBothInProgress(_)) {
            // A query hook may fail after setting up COPY BOTH but before dispatch.
            codec.copy_both_stream = None;
        }
        codec.client_info.set_state(new_state);
    }

    fn copy_both_stream(&mut self) -> PgWireResult<&mut Option<SendableCopyDataStream>> {
        Ok(&mut self.codec_mut().copy_both_stream)
    }

    fn metadata(&self) -> &std::collections::HashMap<String, String> {
        self.codec().client_info.metadata()
    }

    fn metadata_mut(&mut self) -> &mut std::collections::HashMap<String, String> {
        self.codec_mut().client_info.metadata_mut()
    }

    fn session_extensions(&self) -> &crate::api::SessionExtensions {
        self.codec().client_info.session_extensions()
    }

    fn transaction_status(&self) -> TransactionStatus {
        self.codec().client_info.transaction_status()
    }

    fn set_transaction_status(&mut self, new_status: TransactionStatus) {
        self.codec_mut()
            .client_info
            .set_transaction_status(new_status);
    }

    #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
    fn sni_server_name(&self) -> Option<&str> {
        self.codec().client_info.sni_server_name()
    }

    #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
    fn client_certificates<'a>(&self) -> Option<&[CertificateDer<'a>]> {
        self.codec().client_info.client_certificates()
    }

    fn proxy_header(&self) -> Option<&crate::api::proxy::ProxyHeader> {
        self.codec().client_info.proxy_header()
    }

    fn proxy_socket_addr(&self) -> Option<std::net::SocketAddr> {
        self.codec().client_info.proxy_socket_addr()
    }

    fn cancel_on_disconnect(&self) -> bool {
        self.codec().client_info.cancel_on_disconnect()
    }

    fn set_cancel_on_disconnect(&mut self, enabled: bool) {
        self.codec_mut()
            .client_info
            .set_cancel_on_disconnect(enabled);
    }
}

impl<T, S> ClientPortalStore for Framed<T, PgWireMessageServerCodec<S>> {
    type PortalStore = <DefaultClient<S> as ClientPortalStore>::PortalStore;

    fn portal_store(&self) -> &Self::PortalStore {
        self.codec().client_info.portal_store()
    }
}

/// Dispatch a single frontend message to the appropriate handler based on connection state.
pub async fn process_message<S, A, Q, EQ, C, CR>(
    message: PgWireFrontendMessage,
    socket: &mut Framed<S, PgWireMessageServerCodec<EQ::Statement>>,
    authenticator: Arc<A>,
    query_handler: Arc<Q>,
    extended_query_handler: Arc<EQ>,
    copy_handler: Arc<C>,
    cancel_handler: Arc<CR>,
) -> PgWireResult<()>
where
    S: AsyncWrite + Unpin + Send + Sync + 'static,
    A: StartupHandler,
    Q: SimpleQueryHandler,
    EQ: ExtendedQueryHandler,
    C: CopyHandler,
    CR: CancelHandler,
{
    // CancelRequest is from a dedicated connection, process it and close it.
    if let PgWireFrontendMessage::CancelRequest(cancel) = message {
        cancel_handler.on_cancel_request(cancel).await;
        socket.close().await?;
        return Ok(());
    }

    match socket.state() {
        PgWireConnectionState::AwaitingStartup
        | PgWireConnectionState::AuthenticationInProgress => {
            authenticator.on_startup(socket, message).await?;
        }
        // From Postgres docs:
        // When an error is detected while processing any extended-query
        // message, the backend issues ErrorResponse, then reads and discards
        // messages until a Sync is reached, then issues ReadyForQuery and
        // returns to normal message processing.
        PgWireConnectionState::AwaitingSync => {
            if let PgWireFrontendMessage::Sync(sync) = message {
                extended_query_handler.on_sync(socket, sync).await?;
                // TODO: confirm if we need to track transaction state there
                socket.set_state(PgWireConnectionState::ReadyForQuery);
            }
        }
        PgWireConnectionState::CopyInProgress(is_extended_query) => {
            // query or query in progress
            match message {
                PgWireFrontendMessage::CopyData(copy_data) => {
                    copy_handler.on_copy_data(socket, copy_data).await?;
                }
                PgWireFrontendMessage::CopyDone(copy_done) => {
                    let result = copy_handler.on_copy_done(socket, copy_done).await;
                    if !is_extended_query {
                        // If the copy was initiated from a simple protocol
                        // query, we should leave the CopyInProgress state
                        // before returning the error in order to resume normal
                        // operation after handling it in process_error.
                        socket.set_state(PgWireConnectionState::ReadyForQuery);
                    }
                    match result {
                        Ok(_) => {
                            if !is_extended_query {
                                // If the copy was initiated from a simple protocol
                                // query, notify the client that we are ready
                                // for the next query. A COPY run inside an
                                // explicit transaction leaves it open, so report
                                // the tracked status rather than Idle.
                                let transaction_status = socket.transaction_status();
                                send_ready_for_query(socket, transaction_status).await?
                            } else {
                                // In the extended protocol (at least as
                                // implemented by rust-postgres) the client
                                // terminates the copy with a Sync after the
                                // CopyDone. Route the connection to
                                // AwaitingSync so that Sync is dispatched to
                                // on_sync, which sends the ReadyForQuery.
                                // Without this transition the Sync falls into
                                // the catch-all arm below, is silently
                                // discarded, ReadyForQuery is never sent and
                                // the connection deadlocks.
                                socket.set_state(PgWireConnectionState::AwaitingSync);
                            }
                        }
                        err => return err,
                    }
                }
                PgWireFrontendMessage::CopyFail(copy_fail) => {
                    let error = copy_handler.on_copy_fail(socket, copy_fail).await;
                    if !is_extended_query {
                        // If the copy was initiated from a simple protocol query,
                        // we should leave the CopyInProgress state
                        // before returning the error in order to resume normal
                        // operation after handling it in process_error.
                        socket.set_state(PgWireConnectionState::ReadyForQuery);
                    }
                    return Err(error);
                }
                // Like PostgreSQL, ignore Flush and Sync during copy-in: clients
                // such as rust-postgres pipeline a Sync right after the Execute
                // that starts the copy, before sending any CopyData.
                PgWireFrontendMessage::Flush(_) | PgWireFrontendMessage::Sync(_) => {}
                _msg => {
                    return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                        SEVERITY_ERROR.to_owned(),
                        "08P01".to_owned(),
                        "unexpected message type during COPY".to_owned(),
                    ))));
                }
            }
        }
        _ => {
            // query or query in progress
            match message {
                PgWireFrontendMessage::Query(query) => {
                    query_handler.on_query(socket, query).await?;
                }
                PgWireFrontendMessage::Parse(parse) => {
                    extended_query_handler.on_parse(socket, parse).await?;
                }
                PgWireFrontendMessage::Bind(bind) => {
                    extended_query_handler.on_bind(socket, bind).await?;
                }
                PgWireFrontendMessage::Execute(execute) => {
                    extended_query_handler.on_execute(socket, execute).await?;
                }
                PgWireFrontendMessage::Describe(describe) => {
                    extended_query_handler.on_describe(socket, describe).await?;
                }
                PgWireFrontendMessage::Flush(flush) => {
                    extended_query_handler.on_flush(socket, flush).await?;
                }
                PgWireFrontendMessage::Sync(sync) => {
                    extended_query_handler.on_sync(socket, sync).await?;
                }
                PgWireFrontendMessage::Close(close) => {
                    extended_query_handler.on_close(socket, close).await?;
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// Send an error response to the client and update connection state accordingly.
pub async fn process_error<S, ST>(
    socket: &mut Framed<S, PgWireMessageServerCodec<ST>>,
    error: PgWireError,
    wait_for_sync: bool,
) -> Result<(), io::Error>
where
    S: AsyncWrite + Unpin + Send + Sync + 'static,
{
    let is_fatal = error.is_fatal();
    let error_info: ErrorInfo = error.into();
    socket
        .send(PgWireBackendMessage::ErrorResponse(error_info.into()))
        .await?;

    let transaction_status = socket.transaction_status().to_error_state();
    socket.set_transaction_status(transaction_status);

    if wait_for_sync {
        socket.set_state(PgWireConnectionState::AwaitingSync);
    } else {
        socket.set_state(PgWireConnectionState::ReadyForQuery);
        socket
            .feed(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                transaction_status,
            )))
            .await?;
    }
    socket.flush().await?;

    if is_fatal {
        return socket.close().await;
    }

    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum SslNegotiationType {
    Postgres,
    Direct,
    None,
}

async fn check_ssl_direct_negotiation(tcp_socket: &TcpStream) -> Result<bool, io::Error> {
    let mut buf = [0u8; 1];
    let n = tcp_socket.peek(&mut buf).await?;

    Ok(n > 0 && buf[0] == 0x16)
}

async fn peek_for_sslrequest<ST>(
    socket: &mut Framed<TcpStream, PgWireMessageServerCodec<ST>>,
    ssl_supported: bool,
) -> Result<SslNegotiationType, io::Error> {
    if check_ssl_direct_negotiation(socket.get_ref()).await? {
        Ok(SslNegotiationType::Direct)
    } else {
        let mut ssl_done = false;
        let mut gss_done = false;

        loop {
            match socket.next().await {
                // postgres ssl
                Some(Ok(PgWireFrontendMessage::SslNegotiation(
                    SslNegotiationMetaMessage::PostgresSsl(_),
                ))) => {
                    // ssl request
                    if ssl_supported {
                        socket
                            .send(PgWireBackendMessage::SslResponse(SslResponse::Accept))
                            .await?;
                        return Ok(SslNegotiationType::Postgres);
                    } else {
                        socket
                            .send(PgWireBackendMessage::SslResponse(SslResponse::Refuse))
                            .await?;
                        ssl_done = true;

                        if gss_done {
                            return Ok(SslNegotiationType::None);
                        } else {
                            // Continue to check for more requests (e.g., GssEncRequest after SSL refuse)
                            continue;
                        }
                    }
                }

                // postgres gss
                Some(Ok(PgWireFrontendMessage::SslNegotiation(
                    SslNegotiationMetaMessage::PostgresGss(_),
                ))) => {
                    socket
                        .send(PgWireBackendMessage::GssEncResponse(GssEncResponse::Refuse))
                        .await?;
                    gss_done = true;

                    if ssl_done {
                        return Ok(SslNegotiationType::None);
                    } else {
                        // Continue to check for more requests (e.g., SSL request after GSSAPI refuse)
                        continue;
                    }
                }

                // not a handshake request or connection is broken
                _ => {
                    return Ok(SslNegotiationType::None);
                }
            }
        }
    }
}

#[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
fn check_alpn_for_direct_ssl<IO>(tls_socket: &TlsStream<IO>) -> Result<(), io::Error> {
    let (_, the_conn) = tls_socket.get_ref();
    let mut accept = false;

    if let Some(alpn) = the_conn.alpn_protocol()
        && alpn == super::POSTGRESQL_ALPN_NAME
    {
        accept = true;
    }

    if !accept {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "received direct SSL connection request without ALPN protocol negotiation extension",
        ))
    } else {
        Ok(())
    }
}

/// Wrapper around plain TCP, TLS, or Unix domain socket streams.
#[non_exhaustive]
pub enum MaybeTls {
    Plain(TcpStream),
    #[cfg(unix)]
    Unix(UnixStream),
    #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
    Tls(Box<TlsStream<TcpStream>>),
}

macro_rules! maybe_tls {
    ($self:ident, $poll_x:ident($($args:expr),*)) => {
        match $self.get_mut() {
            MaybeTls::Plain(io) => Pin::new(io).$poll_x($($args),*),
            #[cfg(unix)]
            MaybeTls::Unix(io) => Pin::new(io).$poll_x($($args),*),
            #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
            MaybeTls::Tls(io) => Pin::new(io).$poll_x($($args),*),
        }
    };
}

impl AsyncRead for MaybeTls {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        maybe_tls!(self, poll_read(cx, buf))
    }
}

impl AsyncWrite for MaybeTls {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        maybe_tls!(self, poll_write(cx, buf))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        maybe_tls!(self, poll_flush(cx))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        maybe_tls!(self, poll_shutdown(cx))
    }
}

/// Negotiate TLS with the given client stream.
///
/// Accepts a [`TcpStream`] or a [`ProxiedTcpStream`]. Returns `Ok(None)` if the
/// client sent a direct TLS negotiation but `tls_acceptor` was `None`.
pub async fn negotiate_tls<S>(
    tcp_socket: impl Into<ProxiedTcpStream>,
    tls_acceptor: Option<crate::tokio::TlsAcceptor>,
) -> io::Result<Option<Framed<MaybeTls, PgWireMessageServerCodec<S>>>> {
    let (tcp_socket, proxy) = tcp_socket.into().into_inner();
    let addr = tcp_socket.peer_addr()?;
    tcp_socket.set_nodelay(true)?;

    let client_info = proxy::client_info_with_proxy(addr, false, proxy.as_ref());
    let mut tcp_socket = Framed::new(tcp_socket, PgWireMessageServerCodec::new(client_info));

    // this function will process postgres ssl negotiation and consume the first
    // SslRequest packet if detected.
    let ssl = peek_for_sslrequest(&mut tcp_socket, tls_acceptor.is_some()).await?;

    let old_parts = tcp_socket.into_parts();

    if ssl == SslNegotiationType::None {
        let mut parts = FramedParts::new(MaybeTls::Plain(old_parts.io), old_parts.codec);
        parts.read_buf = old_parts.read_buf;
        parts.write_buf = old_parts.write_buf;
        let mut socket = Framed::from_parts(parts);

        socket.set_state(PgWireConnectionState::AwaitingStartup);

        return Ok(Some(socket));
    }
    #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
    if let Some(tls_acceptor) = tls_acceptor {
        // Any bytes already buffered here arrived as plaintext *before* the TLS
        // handshake. In a well-formed session the buffer is always empty at
        // this point: after an SSLRequest is answered with `S`, a client sends
        // only the TLS handshake, which the acceptor reads directly from the
        // raw socket, never through this codec. A non-empty buffer therefore
        // means cleartext data was injected alongside the SSLRequest, and
        // carrying it into the TLS session (as this code used to do) would
        // make it look like traffic of the authenticated TLS client. Mirror
        // PostgreSQL's fix for CVE-2021-23214 and refuse the connection.
        if !old_parts.read_buf.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "received unencrypted data after SSL request",
            ));
        }

        // mention the use of ssl
        let mut client_info = proxy::client_info_with_proxy(addr, true, proxy.as_ref());

        let ssl_socket = Box::new(tls_acceptor.accept(old_parts.io).await?);

        // check alpn for direct ssl connection
        if ssl == SslNegotiationType::Direct {
            check_alpn_for_direct_ssl(&ssl_socket)?;
        }

        let (_, conn) = ssl_socket.get_ref();
        client_info.sni_server_name = conn.server_name().map(str::to_owned);
        client_info.peer_certificates = conn.peer_certificates().map(<[_]>::to_vec);
        let mut parts = FramedParts::new(
            MaybeTls::Tls(ssl_socket),
            PgWireMessageServerCodec::new(client_info),
        );
        parts.read_buf = old_parts.read_buf;
        parts.write_buf = old_parts.write_buf;
        let mut socket = Framed::from_parts(parts);

        socket.set_state(PgWireConnectionState::AwaitingStartup);

        return Ok(Some(socket));
    }
    Ok(None)
}

/// Splits a negotiated socket so disconnects can be detected while writing.
/// Bytes already buffered by the `Framed` are carried over.
fn split_transport<S>(
    socket: Framed<MaybeTls, PgWireMessageServerCodec<S>>,
) -> (
    ReadHalf<MaybeTls>,
    BytesMut,
    Framed<WriteHalf<MaybeTls>, PgWireMessageServerCodec<S>>,
) {
    let parts = socket.into_parts();
    let (reader, writer) = tokio::io::split(parts.io);
    let mut write_parts = FramedParts::new(writer, parts.codec);
    write_parts.write_buf = parts.write_buf;
    (reader, parts.read_buf, Framed::from_parts(write_parts))
}

async fn next_frontend_message<S>(
    reader: &mut (impl AsyncRead + Unpin),
    codec: &mut PgWireMessageServerCodec<S>,
    buffer: &mut BytesMut,
) -> Option<PgWireFrontendMessage> {
    loop {
        if let Some(message) = codec.decode(buffer).ok()? {
            return Some(message);
        }
        if reader.read_buf(buffer).await.ok()? == 0 {
            return None;
        }
    }
}

/// Completes on EOF or a read error. Pends forever once a frontend byte is
/// buffered, since disconnect detection is deferred until it is processed.
async fn disconnected(reader: &mut (impl AsyncRead + Unpin), buffer: &mut BytesMut) {
    if buffer.is_empty() && !matches!(reader.read_buf(buffer).await, Ok(1..)) {
        return;
    }
    std::future::pending().await
}

/// Dispatches a message, running the cancel callback concurrently once
/// `cancel_requested` completes. The callback never runs if the dispatch
/// finishes first.
async fn dispatch_with_cancel<T, F>(
    dispatch_message: impl Future<Output = T>,
    cancel_requested: impl Future<Output = ()>,
    cancel: impl FnOnce() -> F,
) -> T
where
    F: Future<Output = ()>,
{
    let mut dispatch_message = pin!(dispatch_message);
    // Polling the dispatch first starts every decoded message, even one whose
    // EOF is already readable, before the callback can cancel it.
    select! {
        biased;
        result = dispatch_message.as_mut() => return result,
        () = cancel_requested => {}
    }
    let ((), result) = join!(cancel(), dispatch_message);
    result
}

/// Process messages on an already-negotiated socket.
///
/// This is the common message processing loop shared by both TCP and Unix sockets.
///
/// Buffered frontend input defers disconnect detection until the buffer is empty.
/// A dedicated cancel request runs to completion.
fn process_socket_messages<H, EQ>(
    socket: Framed<MaybeTls, PgWireMessageServerCodec<EQ::Statement>>,
    mut startup_timeout: Pin<&mut Sleep>,
    handlers: &H,
    extended_query_handler: Arc<EQ>,
) -> impl Future<Output = io::Result<()>>
where
    H: PgWireServerHandlers,
    EQ: ExtendedQueryHandler,
{
    let startup_handler = handlers.startup_handler();
    let simple_query_handler = handlers.simple_query_handler();
    let copy_handler = handlers.copy_handler();
    let cancel_handler = handlers.cancel_handler();
    let error_handler = handlers.error_handler();
    async move {
        let (mut reader, mut read_buffer, mut socket) = split_transport(socket);
        let cancel_on_disconnect = socket.codec().client_info.cancel_on_disconnect.clone();
        let mut copy_both: Option<CopyBoth> = None;

        loop {
            let starting_up = matches!(
                socket.state(),
                PgWireConnectionState::AwaitingStartup
                    | PgWireConnectionState::AuthenticationInProgress
            );
            let next_msg = next_frontend_message(&mut reader, socket.codec_mut(), &mut read_buffer);
            let event = if let Some(copy) = &mut copy_both {
                copy.next_event(next_msg).await
            } else {
                let msg = if starting_up {
                    select! {
                        _ = &mut startup_timeout => None,
                        msg = next_msg => msg,
                    }
                } else {
                    next_msg.await
                };
                msg.map(CopyEvent::Frontend)
            };

            let Some(event) = event else {
                break;
            };
            // A Terminate ('X') means the client is disconnecting: the backend
            // must close the connection. Some clients (asyncpg) send Terminate
            // and then block waiting for the server to drop the socket, so
            // ignoring it deadlocks the client's close(); break to drop `socket`.
            if matches!(
                event,
                CopyEvent::Frontend(PgWireFrontendMessage::Terminate(_))
            ) {
                break;
            }
            let is_extended_query = match socket.state() {
                PgWireConnectionState::CopyInProgress(extended)
                | PgWireConnectionState::CopyBothInProgress(extended) => extended,
                _ => matches!(&event, CopyEvent::Frontend(msg) if msg.is_extended_query()),
            };
            let is_cancel_request = matches!(
                event,
                CopyEvent::Frontend(PgWireFrontendMessage::CancelRequest(_))
            );
            let (pid, secret_key) = socket.pid_and_secret_key();
            let dispatch = async {
                let result = match (event, copy_both.take()) {
                    (event, Some(copy)) => {
                        copy.dispatch(event, &mut socket, copy_handler.as_ref())
                            .await
                    }
                    (CopyEvent::Frontend(msg), None) => process_message(
                        msg,
                        &mut socket,
                        startup_handler.clone(),
                        simple_query_handler.clone(),
                        extended_query_handler.clone(),
                        copy_handler.clone(),
                        cancel_handler.clone(),
                    )
                    .await
                    .and_then(|()| CopyBoth::take(&mut socket)),
                    (CopyEvent::Output(_), None) => {
                        unreachable!("output without an active COPY BOTH")
                    }
                };
                let mut e = match result {
                    Ok(next) => {
                        copy_both = next;
                        return Ok(false);
                    }
                    Err(e) => e,
                };
                error_handler.on_error(&socket, &mut e);
                // A FATAL error ends the session, as in PostgreSQL. Closing
                // the socket only shuts down its write side, so break to
                // drop it rather than wait for the client to hang up.
                let is_fatal = e.is_fatal();
                process_error(&mut socket, e, is_extended_query).await?;
                Ok::<_, io::Error>(is_fatal)
            };
            // Waiting for the opt-in after the disconnect covers handlers
            // that enable it only once the query is already running.
            let cancel_requested = async {
                disconnected(&mut reader, &mut read_buffer).await;
                cancel_on_disconnect.enabled().await;
            };
            let close = dispatch_with_cancel(dispatch, cancel_requested, || {
                cancel_handler.on_cancel_request(CancelRequest::new(pid, secret_key))
            })
            .await?;
            if close || is_cancel_request {
                break;
            }
        }
        Ok(())
    }
}

/// Process Unix domain socket connection.
///
/// A read error or EOF, including a write-half shutdown, ends the session.
/// See [`ClientInfo::set_cancel_on_disconnect`] to cancel a query on disconnect.
#[cfg(unix)]
pub async fn process_socket_unix<H>(unix_socket: UnixStream, handlers: H) -> Result<(), io::Error>
where
    H: PgWireServerHandlers,
{
    let startup_timeout = pin!(sleep(Duration::from_millis(STARTUP_TIMEOUT_MILLIS)));

    // Use a dummy socket address for Unix domain socket connections
    // This is consistent with how PostgreSQL handles Unix socket connections
    let addr = "127.0.0.1:0".parse().unwrap();

    let client_info = DefaultClient::new(addr, false);
    let mut socket = Framed::new(
        MaybeTls::Unix(unix_socket),
        PgWireMessageServerCodec::new(client_info),
    );

    socket.set_state(PgWireConnectionState::AwaitingStartup);

    let extended_query_handler = handlers.extended_query_handler();
    process_socket_messages(socket, startup_timeout, &handlers, extended_query_handler).await
}

/// Process a TCP client connection with optional TLS negotiation.
///
/// Accepts a [`TcpStream`] or a [`ProxiedTcpStream`], whose header becomes
/// [`ClientInfo::socket_addr`].
///
/// A read error or EOF, including a write-half shutdown, ends the session.
/// See [`ClientInfo::set_cancel_on_disconnect`] to cancel a query on disconnect.
pub async fn process_socket<H>(
    tcp_socket: impl Into<ProxiedTcpStream>,
    tls_acceptor: Option<crate::tokio::TlsAcceptor>,
    handlers: H,
) -> Result<(), io::Error>
where
    H: PgWireServerHandlers,
{
    // start a timer for startup process, if the client couldn't finish startup
    // within the timeout, it has to be dropped.
    let mut startup_timeout = pin!(sleep(Duration::from_millis(STARTUP_TIMEOUT_MILLIS)));

    // this function will process postgres ssl negotiation and consume the first
    // SslRequest packet if detected.
    let socket = select! {
        _ = &mut startup_timeout => {
            return Ok(())
        },
        socket = negotiate_tls(tcp_socket, tls_acceptor) => {
            socket?
        }
    };
    let Some(socket) = socket else {
        // no tls_acceptor configured. But the client sends direct tls
        // negotiation. this is typically an invalid connection
        return Ok(());
    };

    let extended_query_handler = handlers.extended_query_handler();
    process_socket_messages(socket, startup_timeout, &handlers, extended_query_handler).await
}

#[cfg(test)]
mod disconnect_tests {
    use super::*;
    use crate::messages::response::CommandComplete;
    use futures::FutureExt;
    use tokio::io::{AsyncWriteExt, duplex};

    #[tokio::test]
    async fn ready_cancel_starts_dispatch_before_callback() {
        let step = std::cell::Cell::new(0);
        let result = dispatch_with_cancel(
            async {
                step.set(1);
                tokio::task::yield_now().await;
                assert_eq!(step.get(), 2, "callback did not run during the dispatch");
                step.set(3);
                "dispatched"
            },
            std::future::ready(()),
            || async {
                assert_eq!(step.get(), 1, "callback ran before the dispatch started");
                step.set(2);
            },
        )
        .await;

        assert_eq!(result, "dispatched");
        assert_eq!(step.get(), 3);
    }

    #[tokio::test]
    async fn pending_cancel_does_not_block_dispatch() {
        let result =
            dispatch_with_cancel(async { "dispatched" }, std::future::pending(), || async {
                panic!("callback ran without a cancel request")
            })
            .await;

        assert_eq!(result, "dispatched");
    }

    #[tokio::test]
    async fn disconnected_keeps_read_bytes_and_skips_buffered_input() {
        let (mut sender, mut reader) = duplex(2);
        let mut buffer = BytesMut::new();
        sender.write_all(&[1, 2]).await.unwrap();
        drop(sender);

        assert!(
            disconnected(&mut reader, &mut buffer)
                .now_or_never()
                .is_none()
        );
        assert_eq!(&buffer[..], &[1, 2]);
        assert!(
            disconnected(&mut reader, &mut buffer)
                .now_or_never()
                .is_none()
        );
        buffer.clear();
        assert!(
            disconnected(&mut reader, &mut buffer)
                .now_or_never()
                .is_some()
        );
    }

    #[test]
    fn ready_for_query_resets_cancel_on_disconnect() {
        let client_info = DefaultClient::new(([127, 0, 0, 1], 0).into(), false);
        let mut codec = PgWireMessageServerCodec::<()>::new(client_info);
        let mut dst = BytesMut::new();
        codec.client_info.set_cancel_on_disconnect(true);

        let complete = CommandComplete::new("SELECT 1".to_owned());
        codec
            .encode(PgWireBackendMessage::CommandComplete(complete), &mut dst)
            .unwrap();
        assert!(codec.client_info.cancel_on_disconnect());

        let ready = ReadyForQuery::new(TransactionStatus::Idle);
        codec
            .encode(PgWireBackendMessage::ReadyForQuery(ready), &mut dst)
            .unwrap();
        assert!(!codec.client_info.cancel_on_disconnect());
    }
}

#[cfg(all(test, any(feature = "_ring", feature = "_aws-lc-rs")))]
pub(crate) mod tls_tests {
    use super::*;
    use std::fs::File;
    use std::io::{Error as IOError, ErrorKind};
    use std::sync::Arc;
    use tokio::sync::oneshot;
    use tokio_rustls::TlsAcceptor;
    use tokio_rustls::TlsConnector;
    use tokio_rustls::rustls;
    use tokio_rustls::rustls::crypto::CryptoProvider;

    /// Returns a `CryptoProvider` for whichever crypto backend this test binary
    /// was built with (`_aws-lc-rs` or `_ring`).
    ///
    /// `ring::default_provider()` is deprecated since rustls 0.23.48 purely as an
    /// advisory that *ring* lacks post-quantum key exchange. The `_ring` backend is
    /// a supported pgwire feature (`server-api-ring` / `client-api-ring`), and this
    /// is the only public constructor of a ring-backed `CryptoProvider` (the
    /// `Ring` secure-random/key-provider types and `SUPPORTED_SIG_ALGS` are
    /// private), so there is nothing to migrate to: the deprecation is suppressed
    /// deliberately rather than obeyed.
    fn test_crypto_provider() -> Arc<CryptoProvider> {
        #[cfg(feature = "_aws-lc-rs")]
        {
            Arc::new(rustls::crypto::aws_lc_rs::default_provider())
        }
        #[cfg(all(feature = "_ring", not(feature = "_aws-lc-rs")))]
        #[allow(deprecated)]
        {
            Arc::new(rustls::crypto::ring::default_provider())
        }
    }

    pub(crate) fn load_test_server_config() -> Result<rustls::ServerConfig, IOError> {
        use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};

        let certs = CertificateDer::pem_reader_iter(File::open("examples/ssl/server.crt")?)
            .collect::<Result<Vec<CertificateDer>, _>>()
            .map_err(|err| IOError::new(ErrorKind::InvalidData, err))?;
        let key = PrivateKeyDer::from_pem_reader(File::open("examples/ssl/server.key")?)
            .map_err(|err| IOError::new(ErrorKind::InvalidData, err))?;

        let mut cfg = rustls::ServerConfig::builder_with_provider(test_crypto_provider())
            .with_safe_default_protocol_versions()
            .map_err(|e| IOError::new(ErrorKind::InvalidInput, e))?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| IOError::new(ErrorKind::InvalidInput, e))?;
        // ALPN is optional for this test; SNI extraction doesn't depend on it.
        cfg.alpn_protocols = vec![crate::tokio::POSTGRESQL_ALPN_NAME.to_vec()];
        Ok(cfg)
    }

    pub(crate) fn make_test_client_connector() -> Result<TlsConnector, IOError> {
        // For this unit test we are only validating SNI plumbing, not cert validation.
        // Use a custom verifier that accepts any certificate.
        #[derive(Debug)]
        struct NoCertVerifier;
        impl rustls::client::danger::ServerCertVerifier for NoCertVerifier {
            fn verify_server_cert(
                &self,
                _end_entity: &rustls::pki_types::CertificateDer<'_>,
                _intermediates: &[rustls::pki_types::CertificateDer<'_>],
                _server_name: &rustls::pki_types::ServerName<'_>,
                _ocsp_response: &[u8],
                _now: rustls::pki_types::UnixTime,
            ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
                Ok(rustls::client::danger::ServerCertVerified::assertion())
            }

            fn verify_tls12_signature(
                &self,
                _message: &[u8],
                _cert: &rustls::pki_types::CertificateDer<'_>,
                _dss: &rustls::DigitallySignedStruct,
            ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error>
            {
                Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
            }

            fn verify_tls13_signature(
                &self,
                _message: &[u8],
                _cert: &rustls::pki_types::CertificateDer<'_>,
                _dss: &rustls::DigitallySignedStruct,
            ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error>
            {
                Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
            }

            fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
                vec![
                    rustls::SignatureScheme::RSA_PKCS1_SHA256,
                    rustls::SignatureScheme::RSA_PKCS1_SHA384,
                    rustls::SignatureScheme::RSA_PKCS1_SHA512,
                    rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
                    rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
                    rustls::SignatureScheme::RSA_PSS_SHA256,
                    rustls::SignatureScheme::RSA_PSS_SHA384,
                    rustls::SignatureScheme::RSA_PSS_SHA512,
                ]
            }
        }

        let mut cfg = rustls::ClientConfig::builder_with_provider(test_crypto_provider())
            .with_safe_default_protocol_versions()
            .map_err(|e| IOError::new(ErrorKind::InvalidInput, e))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertVerifier))
            .with_no_client_auth();
        // Align ALPN to server to reduce negotiation variance
        cfg.alpn_protocols = vec![crate::tokio::POSTGRESQL_ALPN_NAME.to_vec()];
        Ok(TlsConnector::from(Arc::new(cfg)))
    }

    #[cfg(feature = "client-api")]
    #[tokio::test]
    async fn direct_client_tls_requires_only_postgresql_alpn() {
        use crate::api::client::config::{Config, SslMode, SslNegotiation};
        use crate::error::PgWireClientError;
        use crate::tokio::client::{ClientSocket, ssl_handshake};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let pg = b"postgresql".to_vec();
        let other = b"h2".to_vec();
        let hostname = Some("localhost");
        for (offered, server_offers_pg, host, accepted) in [
            (vec![pg.clone()], true, hostname, true),
            (vec![pg.clone()], true, None, true),
            (vec![], true, hostname, false),
            (vec![other.clone()], true, hostname, false),
            (vec![pg.clone(), other.clone()], true, hostname, false),
            (vec![other, pg.clone()], true, hostname, false),
            (vec![pg.clone()], false, hostname, false),
        ] {
            let mut config = Config::new();
            config
                .ssl_mode(SslMode::Require)
                .ssl_negotiation(SslNegotiation::Direct);
            match host {
                Some(name) => config.host(name),
                None => config.hostaddr(addr.ip()),
            };
            let template = make_test_client_connector().unwrap();
            let mut tls_config = template.config().as_ref().clone();
            tls_config.alpn_protocols = offered;
            let connector = TlsConnector::from(Arc::new(tls_config));
            let mut server_config = load_test_server_config().unwrap();
            if !server_offers_pg {
                server_config.alpn_protocols.clear();
            }
            let server = TlsAcceptor::from(Arc::new(server_config));
            let (client_tcp, server_tcp) =
                tokio::join!(TcpStream::connect(addr), listener.accept());
            let (client, peer) = tokio::join!(
                ssl_handshake(client_tcp.unwrap(), &config, Some(connector)),
                server.accept(server_tcp.unwrap().0)
            );
            if accepted {
                assert!(matches!(client, Ok(ClientSocket::Secure(_))));
                let peer = peer.unwrap();
                assert_eq!(peer.get_ref().1.alpn_protocol(), Some(pg.as_slice()));
                assert_eq!(peer.get_ref().1.server_name(), host);
            } else {
                assert!(matches!(client, Err(PgWireClientError::AlpnRequired)));
            }
        }
    }

    #[tokio::test]
    #[ignore]
    async fn server_name_metadata_is_set_from_tls_sni() {
        use std::net::SocketAddr;
        use tokio::io::duplex;

        // set up TLS server and client configs
        let server_cfg = load_test_server_config().expect("server config");
        let acceptor = TlsAcceptor::from(Arc::new(server_cfg));
        let connector = make_test_client_connector().expect("client connector");

        // in-memory full-duplex stream pair (use a larger buffer for TLS handshake)
        let (server_io, client_io) = duplex(64 * 1024);

        let (tx, rx) = oneshot::channel::<Option<String>>();

        // spawn server task to accept TLS over in-memory IO
        tokio::spawn(async move {
            let tls = acceptor.accept(server_io).await.unwrap();

            // mimic production path: capture SNI and store on client_info
            let sni = {
                let (_, conn) = tls.get_ref();
                conn.server_name().map(|s| s.to_string())
            };
            let peer: SocketAddr = "127.0.0.1:0".parse().unwrap();
            let mut ci: DefaultClient<()> = DefaultClient::new(peer, true);
            if let Some(s) = sni {
                ci.sni_server_name = Some(s);
            }
            let framed = Framed::new(tls, PgWireMessageServerCodec::new(ci));
            let server_name = framed.sni_server_name().map(str::to_string);
            let _ = tx.send(server_name);
        });

        // client side: connect with SNI=localhost over in-memory IO
        let server_name = rustls_pki_types::ServerName::try_from("localhost").unwrap();
        let _ = connector.connect(server_name, client_io).await.unwrap();

        // verify server observed SNI and stored as `server_name`
        let observed = rx.await.expect("server_name from server");
        assert_eq!(observed.as_deref(), Some("localhost"));
    }

    #[tokio::test]
    async fn server_name_metadata_is_set_from_tls_sni_in_memory() {
        use std::net::SocketAddr;

        // server and client rustls configs
        let server_cfg = Arc::new(load_test_server_config().expect("server config"));

        // no-op verifier to focus on SNI plumbing
        #[derive(Debug)]
        struct NoCertVerifier;
        impl rustls::client::danger::ServerCertVerifier for NoCertVerifier {
            fn verify_server_cert(
                &self,
                _end_entity: &rustls::pki_types::CertificateDer<'_>,
                _intermediates: &[rustls::pki_types::CertificateDer<'_>],
                _server_name: &rustls::pki_types::ServerName<'_>,
                _ocsp_response: &[u8],
                _now: rustls::pki_types::UnixTime,
            ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
                Ok(rustls::client::danger::ServerCertVerified::assertion())
            }
            fn verify_tls12_signature(
                &self,
                _message: &[u8],
                _cert: &rustls::pki_types::CertificateDer<'_>,
                _dss: &rustls::DigitallySignedStruct,
            ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error>
            {
                Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
            }
            fn verify_tls13_signature(
                &self,
                _message: &[u8],
                _cert: &rustls::pki_types::CertificateDer<'_>,
                _dss: &rustls::DigitallySignedStruct,
            ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error>
            {
                Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
            }
            fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
                vec![
                    rustls::SignatureScheme::RSA_PKCS1_SHA256,
                    rustls::SignatureScheme::RSA_PKCS1_SHA384,
                    rustls::SignatureScheme::RSA_PKCS1_SHA512,
                    rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
                    rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
                    rustls::SignatureScheme::RSA_PSS_SHA256,
                    rustls::SignatureScheme::RSA_PSS_SHA384,
                    rustls::SignatureScheme::RSA_PSS_SHA512,
                ]
            }
        }

        let mut client_cfg = rustls::ClientConfig::builder_with_provider(test_crypto_provider())
            .with_safe_default_protocol_versions()
            .expect("protocol versions")
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertVerifier))
            .with_no_client_auth();
        client_cfg.alpn_protocols = vec![crate::tokio::POSTGRESQL_ALPN_NAME.to_vec()];
        let client_cfg = Arc::new(client_cfg);

        // build rustls connections directly and drive handshake in-memory
        let mut server_conn = rustls::ServerConnection::new(server_cfg).unwrap();
        let mut client_conn = rustls::ClientConnection::new(
            client_cfg,
            rustls_pki_types::ServerName::try_from("localhost").unwrap(),
        )
        .unwrap();

        // in-memory pipes for TLS records
        let mut c2s = Vec::new();
        let mut s2c = Vec::new();

        // drive handshake until both sides complete
        for _ in 0..1000 {
            // client -> server
            let _ = client_conn.write_tls(&mut c2s);
            if !c2s.is_empty() {
                let mut cur = std::io::Cursor::new(&c2s);
                let _ = server_conn.read_tls(&mut cur);
                c2s.clear();
                server_conn.process_new_packets().unwrap();
            }

            // server -> client
            let _ = server_conn.write_tls(&mut s2c);
            if !s2c.is_empty() {
                let mut cur = std::io::Cursor::new(&s2c);
                let _ = client_conn.read_tls(&mut cur);
                s2c.clear();
                client_conn.process_new_packets().unwrap();
            }

            if !client_conn.is_handshaking() && !server_conn.is_handshaking() {
                break;
            }
        }

        // capture SNI from server side and store on client info
        let sni = server_conn.server_name().map(|s| s.to_string());
        let peer: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let mut ci: DefaultClient<()> = DefaultClient::new(peer, true);
        if let Some(s) = sni {
            ci.sni_server_name = Some(s);
        }
        assert_eq!(ci.sni_server_name(), Some("localhost"));
    }

    type RecordedQueries = Arc<std::sync::Mutex<Vec<(String, bool, Option<String>)>>>;

    /// A handler factory that records every executed query together with the
    /// value of `is_secure()` at execution time. `NoopStartupHandler` (trust
    /// auth) is used, mirroring `examples/secure_server.rs`.
    #[derive(Default)]
    struct RecordingHandlers {
        queries: RecordedQueries,
    }

    #[async_trait::async_trait]
    impl crate::api::auth::noop::NoopStartupHandler for RecordingHandlers {}

    #[async_trait::async_trait]
    impl crate::api::query::SimpleQueryHandler for RecordingHandlers {
        async fn do_query<C>(
            &self,
            client: &mut C,
            query: &str,
        ) -> crate::error::PgWireResult<Vec<crate::api::results::Response>>
        where
            C: crate::api::ClientInfo + crate::api::ClientPortalStore + Unpin + Send + Sync,
            C::PortalStore: crate::api::store::PortalStore,
        {
            self.queries.lock().unwrap().push((
                query.to_owned(),
                client.is_secure(),
                client.sni_server_name().map(str::to_owned),
            ));

            let f1 = crate::api::results::FieldInfo::new(
                "id".into(),
                None,
                None,
                crate::api::Type::INT4,
                crate::api::results::FieldFormat::Text,
            );
            let schema = Arc::new(vec![f1]);
            let mut encoder = crate::api::results::DataRowEncoder::new(schema.clone());
            encoder.encode_field(&Some(1))?;
            let row = futures::stream::iter(vec![Ok(encoder.take_row())]);
            Ok(vec![crate::api::results::Response::Query(
                crate::api::results::QueryResponse::new(schema, Box::pin(row)),
            )])
        }
    }

    impl crate::api::PgWireServerHandlers for RecordingHandlers {
        fn simple_query_handler(&self) -> Arc<impl crate::api::query::SimpleQueryHandler> {
            Arc::new(Self {
                queries: self.queries.clone(),
            })
        }

        fn startup_handler(&self) -> Arc<impl crate::api::auth::StartupHandler> {
            Arc::new(Self {
                queries: self.queries.clone(),
            })
        }
    }

    const SSL_REQUEST_BYTES: &[u8] = &[0x00, 0x00, 0x00, 0x08, 0x04, 0xD2, 0x16, 0x2F];
    // Startup 3.0, no parameters
    const PLAINTEXT_STARTUP_BYTES: &[u8] = &[0x00, 0x00, 0x00, 0x09, 0x00, 0x03, 0x00, 0x00, 0x00];

    fn plaintext_query_bytes(sql: &str) -> Vec<u8> {
        let mut v = vec![b'Q'];
        v.extend_from_slice(&(sql.len() as i32 + 5).to_be_bytes());
        v.extend_from_slice(sql.as_bytes());
        v.push(0);
        v
    }

    async fn spawn_recording_server(queries: RecordedQueries) -> std::net::SocketAddr {
        use tokio::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let server_cfg = Arc::new(load_test_server_config().expect("server config"));
        let acceptor = TlsAcceptor::from(server_cfg);
        tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.expect("accept");
                let acceptor = acceptor.clone();
                let handlers = RecordingHandlers {
                    queries: queries.clone(),
                };
                tokio::spawn(async move {
                    let _ = process_socket(tcp, Some(acceptor), handlers).await;
                });
            }
        });
        addr
    }

    /// Regression test for the CVE-2021-23214-shaped flaw: cleartext pipelined
    /// after the SSLRequest must not be executed inside the TLS session once
    /// the handshake completes; the connection is refused instead.
    #[tokio::test]
    async fn pre_tls_plaintext_is_refused_before_the_tls_handshake() {
        let queries = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let addr = spawn_recording_server(queries.clone()).await;

        // Attacker: one cleartext write containing SSLRequest + Startup + Query
        let mut tcp = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let mut injection = SSL_REQUEST_BYTES.to_vec();
        injection.extend_from_slice(PLAINTEXT_STARTUP_BYTES);
        injection.extend_from_slice(&plaintext_query_bytes("SELECT 1"));
        use tokio::io::AsyncWriteExt;
        tcp.write_all(&injection).await.expect("inject");

        // The server still answers the SSLRequest with 'S'
        let mut one = [0u8; 1];
        use tokio::io::AsyncReadExt;
        tcp.read_exact(&mut one).await.expect("read ssl response");
        assert_eq!(one[0], b'S');

        // ...but refuses to run the TLS handshake because plaintext data
        // arrived before it, so the connection is dropped.
        let connector = make_test_client_connector().expect("connector");
        let server_name = rustls_pki_types::ServerName::try_from("localhost").unwrap();
        let result = connector.connect(server_name, tcp).await;
        assert!(
            result.is_err(),
            "connection must be refused, got {result:?}"
        );

        // No query may have been executed
        tokio::time::sleep(Duration::from_millis(100)).await;
        let recorded = queries.lock().unwrap().clone();
        assert!(recorded.is_empty(), "no query expected, got {recorded:?}");
    }

    /// Control: a legitimate TLS client (SSLRequest, handshake, then Startup
    /// and Query inside TLS) must keep working.
    #[tokio::test]
    async fn legit_tls_client_startup_and_query_still_works() {
        let queries = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let addr = spawn_recording_server(queries.clone()).await;

        let mut tcp = tokio::net::TcpStream::connect(addr).await.expect("connect");
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        tcp.write_all(SSL_REQUEST_BYTES).await.expect("ssl request");

        let mut one = [0u8; 1];
        tcp.read_exact(&mut one).await.expect("read ssl response");
        assert_eq!(one[0], b'S');

        let connector = make_test_client_connector().expect("connector");
        let server_name = rustls_pki_types::ServerName::try_from("localhost").unwrap();
        let mut tls = connector
            .connect(server_name, tcp)
            .await
            .expect("tls handshake");

        // Startup and Query are sent encrypted, after the handshake
        let mut payload = PLAINTEXT_STARTUP_BYTES.to_vec();
        payload.extend_from_slice(&plaintext_query_bytes("SELECT 2"));
        tls.write_all(&payload).await.expect("send encrypted");

        let context = DecodeContext {
            protocol_version: ProtocolVersion::PROTOCOL3_0,
            ..DecodeContext::default()
        };
        let mut received = BytesMut::new();
        let mut saw_row_description = false;
        tokio::time::timeout(Duration::from_secs(5), async {
            // Startup and the pipelined query each have a ReadyForQuery response.
            let mut ready = 0;
            while ready < 2 {
                let message =
                    PgWireBackendMessage::decode(&mut received, &context).expect("backend frame");
                match message {
                    Some(PgWireBackendMessage::RowDescription(_)) => saw_row_description = true,
                    Some(PgWireBackendMessage::ReadyForQuery(_)) => ready += 1,
                    Some(PgWireBackendMessage::ErrorResponse(error)) => {
                        panic!("unexpected backend error: {error:?}");
                    }
                    Some(_) => {}
                    None => assert_ne!(tls.read_buf(&mut received).await.expect("read TLS"), 0),
                }
            }
        })
        .await
        .expect("complete TLS query response");
        assert!(saw_row_description, "expected RowDescription");

        let recorded = queries.lock().unwrap().clone();
        assert_eq!(
            recorded,
            vec![("SELECT 2".to_owned(), true, Some("localhost".to_owned()))]
        );
    }

    #[test]
    fn client_certificates_are_available_through_the_write_half() {
        let cert = CertificateDer::from(&b"certificate"[..]);
        let mut client_info = DefaultClient::<()>::new("127.0.0.1:0".parse().unwrap(), true);
        client_info.peer_certificates = Some(vec![cert.clone()]);
        let (transport, _) = tokio::io::duplex(1);
        let (_, writer) = tokio::io::split(transport);
        let framed = Framed::new(writer, PgWireMessageServerCodec::new(client_info));

        assert_eq!(framed.client_certificates(), Some(&[cert][..]));
    }
}
