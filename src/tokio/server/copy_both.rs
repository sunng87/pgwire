//! The single socket writer serves the outgoing stream and the inbound
//! handler's messages. No handler holds a socket borrow across an await.
use super::*;
use crate::api::SessionExtensions;
use crate::api::copy::{CopyBothOutput, CopyBothSession};
use crate::api::results::Tag;
use crate::messages::copy::CopyDone;
use crate::messages::response::CommandComplete;
use futures::channel::mpsc;
use futures::{Sink, future};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;

/// Run the active duplex exchange on a negotiated socket, if one was started.
/// Returns false on disconnect. A pipelined message beyond frontend CopyDone
/// belongs to the outer dispatcher, even if the outgoing half is still open.
/// Custom socket loops call this after `process_message`, dispatch queued
/// messages before reading the socket again, and recover errors at Sync.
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
    let Some(CopyBothSession { mut output, cancel }) = socket
        .session_extensions()
        .get::<CopyBothOutput>()
        .and_then(|slot| slot.0.lock().unwrap().take())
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
    let result = {
        let (mut writer, mut reader) = (&mut *socket).split();
        let (mut incoming, mut events) = mpsc::channel(1);
        let read = async {
            let mut input_closed = false;
            while let Some(message) = reader.next().await {
                let message = message?;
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
                    let terminal_sync = next_messages.is_empty()
                        && matches!(message, PgWireFrontendMessage::Sync(_));
                    next_messages.push_back(message);
                    if terminal_sync {
                        continue;
                    }
                    return future::pending().await;
                }
                if let PgWireFrontendMessage::CopyFail(fail) = message {
                    aborted = Some(fail);
                    break;
                }
                input_closed = matches!(message, PgWireFrontendMessage::CopyDone(_));
                // The receiver lives for the entire exchange, except after
                // CopyDone when no further events are sent.
                incoming.send(message).await.map_err(channel_closed)?;
            }
            Ok(None)
        };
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
                            writer.send(PgWireBackendMessage::CopyData(data?)).await?;
                            chunks += 1;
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
                        Some(PgWireBackendMessage::CopyData(data)) if output_open => {
                            writer.send(PgWireBackendMessage::CopyData(data)).await?;
                            chunks += 1;
                        }
                        Some(_) => return Err(protocol_error("unexpected backend message from COPY BOTH handler")),
                        None => callbacks_open = false,
                    }
                }
            }
            Ok(completion.unwrap_or_else(|| Tag::new("COPY").with_rows(chunks).into()))
        };
        tokio::select! {
            () = canceled => Err(PgWireError::QueryCanceled),
            result = read => result,
            result = future::try_join(receive, write) => result.map(|(_, tag)| Some(tag)),
        }
    };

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
