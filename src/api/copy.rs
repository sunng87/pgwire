use async_trait::async_trait;
use futures::sink::{Sink, SinkExt};
use futures::stream::StreamExt;
use std::fmt::Debug;

use crate::error::{ErrorInfo, PgWireError, PgWireResult, SEVERITY_ERROR};
use crate::messages::copy::{
    CopyBothResponse, CopyData, CopyDone, CopyFail, CopyInResponse, CopyOutResponse,
};
use crate::messages::{PgWireBackendMessage, PgWireFrontendMessage};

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

    /// Called when the client aborts a COPY IN or COPY BOTH operation.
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
        mut data_stream,
    } = resp;
    let copy_resp = CopyOutResponse::new(format, columns as i16, column_formats);
    client
        .send(PgWireBackendMessage::CopyOutResponse(copy_resp))
        .await?;

    let mut rows = 0;

    while let Some(copy_data) = data_stream.next().await {
        match copy_data {
            Ok(data) => {
                if !data.data.is_empty() {
                    // do not count trailer
                    if data.data.as_ref() != [0xFF, 0xFF] {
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

    // The binary table trailer belongs to COPY OUT, not duplex payloads.
    if format == 1 {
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

/// Send the COPY BOTH header and leave the output stream for the socket dispatcher.
pub async fn send_copy_both_response<C>(client: &mut C, resp: CopyResponse) -> PgWireResult<()>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let header = CopyBothResponse::new(resp.format, resp.columns as i16, resp.column_formats());
    *client.copy_both_stream()? = Some(resp.data_stream);
    client
        .send(PgWireBackendMessage::CopyBothResponse(header))
        .await?;
    Ok(())
}

pub(crate) enum CopyEvent {
    Frontend(PgWireFrontendMessage),
    Output(Option<PgWireResult<CopyData>>),
}

/// The socket loop owns the reader, so select an event before dispatching it
/// under the same disconnect handling as other frontend messages.
pub(crate) struct CopyBoth {
    output: SendableCopyDataStream,
    reading: bool,
    writing: bool,
    extended: bool,
    rows: usize,
}

impl CopyBoth {
    pub(crate) fn take(client: &mut impl ClientInfo) -> PgWireResult<Option<Self>> {
        let PgWireConnectionState::CopyBothInProgress(extended) = client.state() else {
            return Ok(None);
        };
        let output = client
            .copy_both_stream()?
            .take()
            .ok_or(PgWireError::NotReadyForQuery)?;
        Ok(Some(Self {
            output,
            reading: true,
            writing: true,
            extended,
            rows: 0,
        }))
    }

    pub(crate) async fn next_event(
        &mut self,
        input: impl Future<Output = Option<PgWireFrontendMessage>>,
    ) -> Option<CopyEvent> {
        tokio::select! {
            // Leave any pipelined Sync for the dispatcher after frontend CopyDone.
            msg = input, if self.reading => msg.map(CopyEvent::Frontend),
            data = self.output.next(), if self.writing => Some(CopyEvent::Output(data)),
        }
    }

    /// Return the exchange for the next iteration until both halves are closed.
    pub(crate) async fn dispatch<C>(
        mut self,
        event: CopyEvent,
        client: &mut C,
        handler: &impl CopyHandler,
    ) -> PgWireResult<Option<Self>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        use PgWireFrontendMessage as Frontend;
        match event {
            CopyEvent::Frontend(Frontend::CopyData(data)) => {
                handler.on_copy_data(client, data).await?
            }
            CopyEvent::Frontend(Frontend::CopyDone(done)) => {
                handler.on_copy_done(client, done).await?;
                self.reading = false;
            }
            CopyEvent::Frontend(Frontend::CopyFail(fail)) => {
                return Err(handler.on_copy_fail(client, fail).await);
            }
            CopyEvent::Frontend(Frontend::Flush(_) | Frontend::Sync(_)) => {}
            CopyEvent::Frontend(_) => {
                return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    SEVERITY_ERROR.to_owned(),
                    "08P01".to_owned(),
                    "unexpected message type during COPY BOTH".to_owned(),
                ))));
            }
            CopyEvent::Output(Some(data)) => {
                // Flush each frame: the producer may wait for the peer's reply.
                client.send(PgWireBackendMessage::CopyData(data?)).await?;
                self.rows += 1;
            }
            CopyEvent::Output(None) => {
                client
                    .send(PgWireBackendMessage::CopyDone(CopyDone::new()))
                    .await?;
                self.writing = false;
            }
        }
        if self.reading || self.writing {
            return Ok(Some(self));
        }
        let tag = Tag::new("COPY").with_rows(self.rows);
        client
            .send(PgWireBackendMessage::CommandComplete(tag.into()))
            .await?;
        if self.extended {
            client.set_state(PgWireConnectionState::AwaitingSync);
        } else {
            client.set_state(PgWireConnectionState::ReadyForQuery);
            send_ready_for_query(client, client.transaction_status()).await?;
        }
        Ok(None)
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
