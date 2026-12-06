//! The single socket writer serves the outgoing stream and the inbound
//! handler's messages. No handler holds a socket borrow across an await.
use super::*;
use crate::api::SessionExtensions;
use crate::api::copy::{CopyBothOutput, CopyBothSession};
use crate::api::results::Tag;
use crate::messages::copy::{CopyDone, CopyFail};
use crate::messages::response::CommandComplete;
use futures::channel::mpsc;
use futures::{Sink, Stream, future};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;

/// Run the active duplex exchange on a negotiated socket, if one was started.
/// Returns false on disconnect. A pipelined message beyond frontend CopyDone
/// belongs to the outer dispatcher, even if the outgoing half is still open.
/// Custom socket loops call `api::copy::enable_copy_both` before dispatch,
/// call this after `process_message`, dispatch queued
/// messages before reading the socket again, and recover errors at Sync.
/// Once a command is buffered behind frontend CopyDone, the driver watches
/// for disconnect or Terminate. One further pipelined frame fills the
/// lookahead and bounds the wait for COPY completion at the configured timeout.
/// If canceled mid-exchange, drop the connection.
pub async fn drive_copy_both<T, S, C>(
    socket: &mut Framed<T, PgWireMessageServerCodec<S>>,
    handler: &C,
    next_messages: &mut VecDeque<PgWireFrontendMessage>,
) -> PgWireResult<bool>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + Sync + 'static,
    S: Send + Sync + 'static,
    C: CopyHandler,
{
    let PgWireConnectionState::CopyInProgress(extended) = socket.state() else {
        return Ok(true);
    };
    let Some(driver) = socket.session_extensions().get::<CopyBothOutput>() else {
        return Ok(true);
    };
    let Some(CopyBothSession {
        mut output,
        raw,
        cancel,
    }) = driver.session.lock().unwrap().take()
    else {
        return Ok(true);
    };

    // The codec only consults state and protocol version to decode COPY
    // frames. Keep the actual session metadata and extensions with callbacks.
    let mut decoding = DefaultClient::new(socket.socket_addr(), socket.is_secure());
    decoding.state = socket.state();
    decoding.protocol_version = socket.protocol_version();
    let info = std::mem::replace(&mut socket.codec_mut().client_info, decoding);
    let (responses, mut response_rx) = mpsc::channel(1);
    let mut client = CopyClient {
        info,
        responses,
        #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
        certificates: socket.client_certificates().map(|certs| {
            certs
                .iter()
                .cloned()
                .map(CertificateDer::into_owned)
                .collect()
        }),
    };

    let canceled = async {
        match cancel {
            Some(rx) => {
                let _ = rx.await;
            }
            None => future::pending().await,
        }
    };
    let mut aborted = None;
    let mut lookahead = None;
    let mut buffered_input = std::mem::take(next_messages);
    let result = {
        let (mut writer, reader) = (&mut *socket).split();
        // An earlier exchange may have read a frame belonging to this one.
        let queued = futures::stream::poll_fn(|_| Poll::Ready(buffered_input.pop_front().map(Ok)));
        let mut reader = queued.chain(reader);
        let (incoming, mut events) = mpsc::channel(1);
        let read = read_input(
            &mut reader,
            incoming,
            next_messages,
            &mut lookahead,
            driver.input_stall_timeout,
        );
        let receive = async {
            while let Some(event) = events.next().await {
                match event {
                    PgWireFrontendMessage::CopyData(data) => {
                        handler.on_copy_data(&mut client, data).await?
                    }
                    PgWireFrontendMessage::CopyDone(done) => {
                        handler.on_copy_done(&mut client, done).await?;
                        client.responses.close_channel();
                        return Ok(());
                    }
                    PgWireFrontendMessage::Flush(_) | PgWireFrontendMessage::Sync(_) => {}
                    _ => return Err(protocol_error("unexpected message type during COPY BOTH")),
                }
            }
            Ok(())
        };
        let write = async {
            let mut output_open = true;
            let mut callbacks_open = true;
            let mut completion = None;
            let mut chunks = 0;
            while output_open || callbacks_open {
                tokio::select! {
                    payload = output.next(), if output_open => match payload {
                        Some(data) => {
                            let data = data?;
                            if raw || !data.data.is_empty() {
                                chunks += usize::from(raw || data.data.as_ref() != [0xff, 0xff]);
                                writer.send(PgWireBackendMessage::CopyData(data)).await?;
                            }
                        }
                        None => {
                            writer.send(PgWireBackendMessage::CopyDone(CopyDone::new())).await?;
                            output_open = false;
                        }
                    },
                    response = response_rx.next(), if callbacks_open => match response {
                        Some(PgWireBackendMessage::CommandComplete(tag)) if completion.is_none() => completion = Some(tag),
                        Some(message @ (PgWireBackendMessage::NoticeResponse(_)
                            | PgWireBackendMessage::ParameterStatus(_)
                            | PgWireBackendMessage::NotificationResponse(_))) => writer.send(message).await?,
                        Some(_) => return Err(protocol_error("unexpected backend message from COPY BOTH handler")),
                        None => callbacks_open = false,
                    }
                }
            }
            Ok(completion.unwrap_or_else(|| Tag::new("COPY").with_rows(chunks).into()))
        };
        tokio::select! {
            () = canceled => Err(PgWireError::QueryCanceled),
            result = read => result.map(|fail| { aborted = fail; None }),
            result = future::try_join(receive, write) => result.map(|(_, tag)| Some(tag)),
        }
    };

    if let Some(message) = lookahead {
        next_messages.push_back(message);
    }
    next_messages.append(&mut buffered_input);
    socket.codec_mut().client_info = client.info;
    drop(output);
    if let Some(fail) = aborted {
        return Err(handler.on_copy_fail(socket, fail).await);
    }
    let Some(tag): Option<CommandComplete> = result? else {
        return Ok(false);
    };
    socket
        .send(PgWireBackendMessage::CommandComplete(tag))
        .await?;
    if extended {
        socket.set_state(PgWireConnectionState::AwaitingSync);
    } else {
        socket.set_state(PgWireConnectionState::ReadyForQuery);
        send_ready_for_query(socket, socket.transaction_status()).await?;
    }
    Ok(true)
}

async fn read_input<R>(
    reader: &mut R,
    mut incoming: mpsc::Sender<PgWireFrontendMessage>,
    next_messages: &mut VecDeque<PgWireFrontendMessage>,
    lookahead: &mut Option<PgWireFrontendMessage>,
    stall_timeout: Duration,
) -> PgWireResult<Option<CopyFail>>
where
    R: Stream<Item = PgWireResult<PgWireFrontendMessage>> + Unpin,
{
    let mut input_closed = false;
    loop {
        let message = if let Some(buffered) = lookahead.take() {
            buffered
        } else if let Some(frame) = reader.next().await {
            frame?
        } else {
            break;
        };
        if matches!(message, PgWireFrontendMessage::Terminate(_)) {
            break;
        }
        if input_closed {
            if matches!(
                message,
                PgWireFrontendMessage::CopyData(_)
                    | PgWireFrontendMessage::CopyDone(_)
                    | PgWireFrontendMessage::CopyFail(_)
            ) {
                return Err(protocol_error("COPY message after frontend CopyDone"));
            }
            // Preserve the terminal Sync while still watching for
            // disconnect. Bound read-ahead at the next command.
            let terminal_sync =
                next_messages.is_empty() && matches!(message, PgWireFrontendMessage::Sync(_));
            next_messages.push_back(message);
            if terminal_sync {
                continue;
            }
            // Preserve command order if output completes first. Buffered
            // commands do not prevent us from noticing a trailing close.
            match reader.next().await.transpose()? {
                None | Some(PgWireFrontendMessage::Terminate(_)) => return Ok(None),
                Some(frame) => *lookahead = Some(frame),
            }
            // A second ordinary frame fills the post-CopyDone lookahead.
            // Race the configured limit against completion in the driver.
            tokio::time::sleep(stall_timeout).await;
            return Err(stall_error(
                "COPY BOTH canceled while pipelined commands waited for output",
            ));
        }
        if let PgWireFrontendMessage::CopyFail(fail) = message {
            return Ok(Some(fail));
        }
        input_closed = matches!(message, PgWireFrontendMessage::CopyDone(_));
        let blocked = match incoming.try_send(message) {
            Ok(()) => continue,
            Err(err) if err.is_full() => err.into_inner(),
            Err(_) => {
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "COPY handler ended").into());
            }
        };
        // Peek one frame while applying backpressure, keeping the pending
        // data in the feed future. A later control behind more data cannot
        // be observed without consuming that data. Bound the wait for space
        // and report an error rather than discard packets to reach control.
        let feed = tokio::time::timeout(stall_timeout, incoming.feed(blocked));
        tokio::pin!(feed);
        let delivered = tokio::select! {
            biased;
            result = &mut feed => result,
            next = reader.next() => {
                match next.transpose()? {
                    None | Some(PgWireFrontendMessage::Terminate(_)) => return Ok(None),
                    Some(PgWireFrontendMessage::CopyFail(fail)) if !input_closed => return Ok(Some(fail)),
                    Some(frame) => *lookahead = Some(frame),
                }
                feed.await
            }
        };
        delivered
            .map_err(|_| stall_error("COPY BOTH canceled while waiting for the input handler"))?
            .map_err(channel_closed)?;
    }
    Ok(None)
}

fn stall_error(message: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        SEVERITY_ERROR.to_owned(),
        "57014".to_owned(),
        message.to_owned(),
    )))
}

fn protocol_error(message: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        SEVERITY_ERROR.to_owned(),
        "08P01".to_owned(),
        message.to_owned(),
    )))
}

fn channel_closed(_: mpsc::SendError) -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "COPY BOTH exchange ended")
}

struct CopyClient<S> {
    info: DefaultClient<S>,
    responses: mpsc::Sender<PgWireBackendMessage>,
    #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
    certificates: Option<Vec<CertificateDer<'static>>>,
}

impl<S> Unpin for CopyClient<S> {}

impl<S> Sink<PgWireBackendMessage> for CopyClient<S> {
    type Error = io::Error;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.responses)
            .poll_ready(cx)
            .map_err(channel_closed)
    }
    fn start_send(mut self: Pin<&mut Self>, item: PgWireBackendMessage) -> io::Result<()> {
        if matches!(item, PgWireBackendMessage::CopyData(_)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "send COPY BOTH data through the output stream",
            ));
        }
        Pin::new(&mut self.responses)
            .start_send(item)
            .map_err(channel_closed)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.responses)
            .poll_flush(cx)
            .map_err(channel_closed)
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.responses)
            .poll_close(cx)
            .map_err(channel_closed)
    }
}

impl<S> ClientInfo for CopyClient<S> {
    fn socket_addr(&self) -> SocketAddr {
        self.info.socket_addr
    }

    fn is_secure(&self) -> bool {
        self.info.is_secure
    }

    fn pid_and_secret_key(&self) -> (i32, SecretKey) {
        self.info.pid_secret_key.clone()
    }

    fn set_pid_and_secret_key(&mut self, pid: i32, secret_key: SecretKey) {
        self.info.pid_secret_key = (pid, secret_key);
    }

    fn protocol_version(&self) -> ProtocolVersion {
        self.info.protocol_version
    }

    fn set_protocol_version(&mut self, version: ProtocolVersion) {
        self.info.protocol_version = version;
    }

    fn state(&self) -> PgWireConnectionState {
        self.info.state
    }

    fn set_state(&mut self, new_state: PgWireConnectionState) {
        self.info.state = new_state;
    }

    fn metadata(&self) -> &HashMap<String, String> {
        &self.info.metadata
    }

    fn metadata_mut(&mut self) -> &mut HashMap<String, String> {
        &mut self.info.metadata
    }

    fn session_extensions(&self) -> &SessionExtensions {
        &self.info.session_extensions
    }

    fn transaction_status(&self) -> TransactionStatus {
        self.info.transaction_status
    }

    fn set_transaction_status(&mut self, new_status: TransactionStatus) {
        self.info.transaction_status = new_status
    }

    #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
    fn sni_server_name(&self) -> Option<&str> {
        self.info.sni_server_name.as_deref()
    }

    #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
    fn client_certificates<'a>(&self) -> Option<&[CertificateDer<'a>]> {
        self.certificates.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messages::copy::CopyData;
    use crate::messages::terminate::Terminate;
    use futures::stream;
    fn data() -> PgWireFrontendMessage {
        PgWireFrontendMessage::CopyData(CopyData::new(bytes::Bytes::from_static(b"x")))
    }

    #[tokio::test]
    async fn full_input_queue_observes_next_control_or_eof() {
        for end in [
            Some(PgWireFrontendMessage::CopyFail(CopyFail::new(
                "abort".to_owned(),
            ))),
            Some(PgWireFrontendMessage::Terminate(Terminate::new())),
            None,
        ] {
            let expect_abort = matches!(end, Some(PgWireFrontendMessage::CopyFail(_)));
            let (mut incoming, _paused_handler) = mpsc::channel(0);
            incoming.try_send(data()).unwrap();
            let mut reader = stream::iter(std::iter::once(data()).chain(end).map(Ok));
            let fail = tokio::time::timeout(
                Duration::from_secs(1),
                read_input(
                    &mut reader,
                    incoming,
                    &mut VecDeque::new(),
                    &mut None,
                    Duration::from_secs(60),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                fail.as_ref().map(|f| f.message.as_str()),
                expect_abort.then_some("abort")
            );
        }
    }

    #[tokio::test]
    async fn stalled_input_fails_at_the_configured_deadline() {
        let (mut incoming, _paused_handler) = mpsc::channel(0);
        incoming.try_send(data()).unwrap();
        let mut reader = stream::iter([Ok(data()), Ok(data())]).chain(stream::pending());
        let mut lookahead = None;
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            read_input(
                &mut reader,
                incoming,
                &mut VecDeque::new(),
                &mut lookahead,
                Duration::from_millis(5),
            ),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(PgWireError::UserError(info)) if info.code == "57014"));
        assert!(matches!(
            lookahead,
            Some(PgWireFrontendMessage::CopyData(_))
        ));
    }
    #[tokio::test]
    async fn releasing_input_backpressure_delivers_every_frame_in_order() {
        fn payload(value: &'static [u8]) -> PgWireFrontendMessage {
            PgWireFrontendMessage::CopyData(CopyData::new(bytes::Bytes::from_static(value)))
        }
        let (mut incoming, mut handler) = mpsc::channel(0);
        incoming.try_send(payload(b"first")).unwrap();
        let (upstream, mut reader) = mpsc::unbounded();
        upstream.unbounded_send(Ok(payload(b"second"))).unwrap();
        upstream.unbounded_send(Ok(payload(b"third"))).unwrap();
        let mut next = VecDeque::new();
        let mut lookahead = None;
        let read = read_input(
            &mut reader,
            incoming,
            &mut next,
            &mut lookahead,
            Duration::from_secs(1),
        );
        tokio::pin!(read);
        assert!(futures::poll!(&mut read).is_pending());
        let resume = async {
            for expected in [&b"first"[..], b"second", b"third"] {
                let Some(PgWireFrontendMessage::CopyData(frame)) = handler.next().await else {
                    panic!("expected data");
                };
                assert_eq!(frame.data.as_ref(), expected);
            }
            drop(upstream);
        };
        let (result, ()) = tokio::join!(read, resume);
        assert!(result.unwrap().is_none());
    }

    #[tokio::test]
    async fn bounded_post_copy_pipeline_preserves_command_order() {
        use crate::messages::extendedquery::Sync;
        use crate::messages::simplequery::Query;
        let query = |sql: &str| PgWireFrontendMessage::Query(Query::new(sql.to_owned()));
        let frames = [
            PgWireFrontendMessage::CopyDone(CopyDone::new()),
            PgWireFrontendMessage::Sync(Sync::new()),
            query("first"),
            query("second"),
        ];
        let mut reader = stream::iter(frames.map(Ok)).chain(stream::pending());
        let (incoming, _handler) = mpsc::channel(1);
        let mut queued = VecDeque::new();
        let mut lookahead = None;
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            read_input(
                &mut reader,
                incoming,
                &mut queued,
                &mut lookahead,
                Duration::from_millis(5),
            ),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(PgWireError::UserError(info)) if info.code == "57014"));
        assert!(matches!(
            queued.pop_front(),
            Some(PgWireFrontendMessage::Sync(_))
        ));
        assert!(
            matches!(queued.pop_front(), Some(PgWireFrontendMessage::Query(q)) if q.query == "first")
        );
        assert!(queued.is_empty());
        assert!(matches!(lookahead, Some(PgWireFrontendMessage::Query(q)) if q.query == "second"));
    }

    #[tokio::test]
    async fn callback_sink_rejects_copy_data_at_send() {
        let (responses, mut receiver) = mpsc::channel(1);
        let mut client = CopyClient {
            info: DefaultClient::<()>::new(SocketAddr::from(([127, 0, 0, 1], 5432)), false),
            responses,
            #[cfg(any(feature = "_ring", feature = "_aws-lc-rs"))]
            certificates: None,
        };
        let error = client
            .send(PgWireBackendMessage::CopyData(CopyData::default()))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        drop(client);
        assert!(receiver.next().await.is_none());
    }
}
