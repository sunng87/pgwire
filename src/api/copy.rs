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
                    rows += 1;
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

    // Append the PGCOPY trailer here, not in CopyResponse, which also serves COPY BOTH.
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

pub(crate) enum CopyEvent {
    In(PgWireFrontendMessage),
    Out(Option<PgWireResult<CopyData>>),
}

/// A COPY BOTH exchange. Each direction can finish independently.
pub struct CopyBothState {
    output: Option<SendableCopyDataStream>,
    reading: bool,
    pub(crate) extended: bool,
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
            rows: 0,
        }
    }

    pub(crate) async fn next_event(
        &mut self,
        input: impl Future<Output = Option<PgWireFrontendMessage>>,
    ) -> Option<CopyEvent> {
        let event = if let Some(output) = &mut self.output {
            tokio::select! {
                // Leave any pipelined Sync for the dispatcher after frontend CopyDone.
                msg = input, if self.reading => CopyEvent::In(msg?),
                data = output.next() => CopyEvent::Out(data),
            }
        } else {
            CopyEvent::In(input.await?)
        };
        // Update the state before releasing the borrow for the handler's &mut client.
        match &event {
            CopyEvent::In(PgWireFrontendMessage::CopyDone(_)) => self.reading = false,
            CopyEvent::Out(None) => self.output = None,
            CopyEvent::Out(Some(Ok(_))) => self.rows += 1,
            _ => {}
        }
        Some(event)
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
            CopyEvent::Out(Some(data)) => {
                // Flush each frame: the producer may wait for the peer's reply.
                client.send(PgWireBackendMessage::CopyData(data?)).await?;
            }
            CopyEvent::Out(None) => {
                client
                    .send(PgWireBackendMessage::CopyDone(CopyDone::new()))
                    .await?;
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
