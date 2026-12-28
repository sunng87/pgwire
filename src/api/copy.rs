use async_trait::async_trait;
use futures::sink::{Sink, SinkExt};
use futures::stream::StreamExt;
use std::fmt::Debug;
use std::future::poll_fn;
use std::task::{Context, Poll};

use crate::error::{ErrorInfo, PgWireError, PgWireResult, SEVERITY_ERROR};
use crate::messages::copy::{
    CopyBothResponse, CopyData, CopyDone, CopyFail, CopyInResponse, CopyOutResponse,
};
use crate::messages::{Message, PgWireBackendMessage, PgWireFrontendMessage};

use super::query::send_ready_for_query;
use super::results::{CopyEncoder, CopyResponse, SendableCopyDataStream, Tag};
use super::{ClientInfo, PgWireConnectionState};

/// handler for copy messages
#[async_trait]
pub trait CopyHandler: Send + Sync {
    /// Called when copy data is received from the client. During COPY BOTH,
    /// the same task polls the output stream between callbacks. Don't wait
    /// here for that stream to drain a full channel.
    async fn on_copy_data<C>(&self, _client: &mut C, _copy_data: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>;

    /// Called when the client finishes sending data. For COPY BOTH this closes
    /// only the input side: the output stream may continue. The driver sends
    /// `CommandComplete` once both sides finish; do not send it here for COPY BOTH.
    async fn on_copy_done<C>(&self, _client: &mut C, _done: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>;

    /// Called when the client sends `CopyFail` during COPY IN or COPY BOTH.
    async fn on_copy_fail<C>(&self, _client: &mut C, fail: CopyFail) -> PgWireError
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        PgWireError::UserError(Box::new(ErrorInfo::new(
            SEVERITY_ERROR.to_string(),
            "XX000".to_string(),
            format!("COPY terminated by the user: {}", fail.message),
        )))
    }
}

/// Send a CopyInResponse message to the client.
pub async fn send_copy_in_response<C>(client: &mut C, resp: CopyResponse) -> PgWireResult<()>
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let column_formats = resp.column_formats();
    let resp = CopyInResponse::new(resp.format, resp.columns as i16, column_formats);
    client
        .send(PgWireBackendMessage::CopyInResponse(resp))
        .await?;
    Ok(())
}

/// Send a CopyOutResponse header and stream copy data to the client.
pub async fn send_copy_out_response<C>(client: &mut C, resp: CopyResponse) -> PgWireResult<()>
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let column_formats = resp.column_formats();
    let CopyResponse {
        format,
        columns,
        header,
        binary_trailer,
        mut data_stream,
    } = resp;
    let copy_resp = CopyOutResponse::new(format, columns as i16, column_formats);
    client
        .send(PgWireBackendMessage::CopyOutResponse(copy_resp))
        .await?;

    let mut rows = 0;
    // With HEADER, the first message is the header line rather than a row.
    let mut header_pending = header;

    while let Some(copy_data) = data_stream.next().await {
        match copy_data {
            Ok(data) => {
                if !data.data.is_empty() {
                    if header_pending {
                        header_pending = false;
                    } else {
                        rows += 1;
                    }
                    client.feed(PgWireBackendMessage::CopyData(data)).await?;
                }
            }
            Err(e) => {
                let copy_fail = CopyFail::new(format!("{}", e));
                client
                    .send(PgWireBackendMessage::CopyFail(copy_fail))
                    .await?;
                return Err(e);
            }
        }
    }

    // Appended here rather than in `CopyResponse`, which also serves COPY BOTH.
    if format == 1 && binary_trailer {
        client
            .feed(PgWireBackendMessage::CopyData(
                CopyEncoder::finish_copy_binary(),
            ))
            .await?;
    }
    let copy_done = CopyDone::new();
    client
        .send(PgWireBackendMessage::CopyDone(copy_done))
        .await?;

    let tag = Tag::new("COPY").with_rows(rows);
    client
        .send(PgWireBackendMessage::CommandComplete(tag.into()))
        .await?;

    Ok(())
}

/// Send the COPY BOTH header and return the stream for [`CopyBothState`].
pub async fn send_copy_both_response<C>(
    client: &mut C,
    resp: CopyResponse,
) -> PgWireResult<SendableCopyDataStream>
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let header = CopyBothResponse::new(resp.format, resp.columns as i16, resp.column_formats());
    client
        .send(PgWireBackendMessage::CopyBothResponse(header))
        .await?;
    Ok(resp.data_stream)
}

// Yield to the input side after a burst of small frames or one write buffer.
// The last frame may cross the byte threshold; never split a CopyData message.
const COPY_BATCH_FRAMES: usize = 128;
const COPY_BATCH_BYTES: usize = 8 * 1024;

pub(crate) enum CopyEvent {
    In(PgWireFrontendMessage),
    Out {
        batch: Vec<PgWireResult<CopyData>>,
        done: bool,
    },
}

/// A COPY BOTH exchange. Each direction can finish independently.
pub struct CopyBothState {
    output: Option<SendableCopyDataStream>,
    pub(crate) reading: bool,
    pub(crate) extended: bool,
    header_pending: bool,
    rows: usize,
}

impl Debug for CopyBothState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CopyBothState")
            .field("reading", &self.reading)
            .field("writing", &self.output.is_some())
            .field("extended", &self.extended)
            .field("rows", &self.rows)
            .finish()
    }
}

impl CopyBothState {
    /// Start an exchange with both directions open. `extended` indicates the extended query protocol.
    pub fn new(output: SendableCopyDataStream, extended: bool) -> Self {
        Self {
            output: Some(output),
            reading: true,
            extended,
            header_pending: false,
            rows: 0,
        }
    }

    /// The first output message is a header line, not a row.
    pub(crate) fn with_header(mut self, header: bool) -> Self {
        self.header_pending = header;
        self
    }

    pub(crate) async fn next_event(
        &mut self,
        input: impl Future<Output = Option<PgWireFrontendMessage>>,
    ) -> Option<CopyEvent> {
        tokio::select! {
            msg = input => {
                let msg = msg?;
                if matches!(msg, PgWireFrontendMessage::CopyDone(_)) {
                    self.reading = false;
                }
                Some(CopyEvent::In(msg))
            }
            event = poll_fn(|cx| self.poll_output(cx)) => Some(event),
        }
    }

    // Never wait to fill a batch: the producer may need a reply to its first frame.
    fn poll_output(&mut self, cx: &mut Context<'_>) -> Poll<CopyEvent> {
        let Some(output) = &mut self.output else {
            return Poll::Pending;
        };
        let mut batch = Vec::new();
        let mut bytes = 0;
        while batch.len() < COPY_BATCH_FRAMES && bytes < COPY_BATCH_BYTES {
            match output.poll_next_unpin(cx) {
                Poll::Pending if batch.is_empty() => return Poll::Pending,
                Poll::Pending => break,
                Poll::Ready(None) => {
                    self.output = None;
                    break;
                }
                Poll::Ready(Some(Err(e))) => {
                    batch.push(Err(e));
                    break;
                }
                Poll::Ready(Some(Ok(data))) => {
                    bytes += 1 + data.message_length(); // type byte plus message
                    if self.header_pending {
                        self.header_pending = false;
                    } else {
                        self.rows += 1;
                    }
                    batch.push(Ok(data));
                }
            }
        }
        Poll::Ready(CopyEvent::Out {
            batch,
            done: self.output.is_none(),
        })
    }
}

impl CopyEvent {
    pub(crate) async fn dispatch<C>(
        self,
        client: &mut C,
        handler: &impl CopyHandler,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        use PgWireFrontendMessage as Frontend;
        match self {
            CopyEvent::In(Frontend::CopyData(data)) => handler.on_copy_data(client, data).await?,
            CopyEvent::In(Frontend::CopyDone(done)) => handler.on_copy_done(client, done).await?,
            CopyEvent::In(Frontend::CopyFail(fail)) => {
                return Err(handler.on_copy_fail(client, fail).await);
            }
            CopyEvent::In(Frontend::Flush(_) | Frontend::Sync(_)) => {}
            CopyEvent::In(_) => {
                return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    SEVERITY_ERROR.to_owned(),
                    "08P01".to_owned(),
                    "unexpected message type during COPY BOTH".to_owned(),
                ))));
            }
            CopyEvent::Out { batch, done } => {
                for data in batch {
                    client.feed(PgWireBackendMessage::CopyData(data?)).await?;
                }
                if done {
                    client
                        .feed(PgWireBackendMessage::CopyDone(CopyDone::new()))
                        .await?;
                }
                client.flush().await?;
            }
        }
        let PgWireConnectionState::CopyBothInProgress(copy) = client.state() else {
            return Ok(());
        };
        if copy.reading || copy.output.is_some() {
            return Ok(());
        }
        let extended = copy.extended;
        let tag = Tag::new("COPY").with_rows(copy.rows);
        client
            .send(PgWireBackendMessage::CommandComplete(tag.into()))
            .await?;
        if extended {
            client.set_state(PgWireConnectionState::AwaitingSync);
        } else {
            client.set_state(PgWireConnectionState::ReadyForQuery);
            send_ready_for_query(client, client.transaction_status()).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl CopyHandler for super::NoopHandler {
    async fn on_copy_data<C>(&self, _client: &mut C, _copy_data: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            SEVERITY_ERROR.to_string(),
            "0A000".to_string(),
            "This feature is not implemented.".to_string(),
        ))))
    }

    async fn on_copy_done<C>(&self, _client: &mut C, _done: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            SEVERITY_ERROR.to_string(),
            "0A000".to_string(),
            "This feature is not implemented.".to_string(),
        ))))
    }
}

#[cfg(test)]
mod tests {
    use futures::{stream, task::noop_waker_ref};

    use super::*;

    #[test]
    fn copy_both_limits_ready_batches_by_frames_and_bytes() {
        for (size, expected) in [
            (0, COPY_BATCH_FRAMES),
            (COPY_BATCH_BYTES / 2, 2),
            (COPY_BATCH_BYTES, 1),
        ] {
            let data = bytes::Bytes::from(vec![0; size]);
            let output = stream::repeat_with(move || Ok(CopyData::new(data.clone())))
                .take(COPY_BATCH_FRAMES + 1);
            let mut copy = CopyBothState::new(Box::pin(output), false);
            let mut cx = Context::from_waker(noop_waker_ref());
            let Poll::Ready(CopyEvent::Out { batch, done }) = copy.poll_output(&mut cx) else {
                panic!("expected a ready batch");
            };
            assert_eq!(batch.len(), expected);
            assert!(!done);
            assert_eq!(copy.rows, expected);
        }
    }

    #[test]
    fn copy_both_returns_ready_frames_before_waiting_for_more() {
        let output = stream::iter([Ok(CopyData::default()), Ok(CopyData::default())])
            .chain(stream::pending());
        let mut copy = CopyBothState::new(Box::pin(output), false);
        let mut cx = Context::from_waker(noop_waker_ref());
        let Poll::Ready(CopyEvent::Out { batch, done }) = copy.poll_output(&mut cx) else {
            panic!("producer is waiting for a reply; flush the two ready frames");
        };
        assert_eq!(batch.len(), 2);
        assert!(!done);
        assert!(copy.poll_output(&mut cx).is_pending());
    }

    #[test]
    fn copy_both_header_line_is_not_counted_as_a_row() {
        let output = stream::iter([
            Ok(CopyData::new(bytes::Bytes::from_static(b"value\n"))),
            Ok(CopyData::new(bytes::Bytes::from_static(b"1\n"))),
        ]);
        let mut copy = CopyBothState::new(Box::pin(output), false).with_header(true);
        let mut cx = Context::from_waker(noop_waker_ref());
        let Poll::Ready(CopyEvent::Out { batch, done }) = copy.poll_output(&mut cx) else {
            panic!("expected a ready batch");
        };
        assert_eq!(batch.len(), 2);
        assert!(done);
        assert_eq!(copy.rows, 1);
    }
}
