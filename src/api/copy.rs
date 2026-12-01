use async_trait::async_trait;
use futures::sink::{Sink, SinkExt};
use futures::stream::StreamExt;
use std::fmt::Debug;
use std::sync::Mutex;
use std::time::Duration;

use crate::error::{ErrorInfo, PgWireError, PgWireResult, SEVERITY_ERROR};
use crate::messages::PgWireBackendMessage;
use crate::messages::copy::{
    CopyBothResponse, CopyData, CopyDone, CopyFail, CopyInResponse, CopyOutResponse,
};

use super::results::{CopyResponse, SendableCopyDataStream, Tag};
use super::{ClientInfo, ConnectionHandle};
use futures::channel::oneshot;
use std::sync::Arc;

/// handler for copy messages
#[async_trait]
pub trait CopyHandler: Send + Sync {
    /// Called when copy data is received from the client. During duplex COPY
    /// BOTH, supply outgoing CopyData through the response stream. The
    /// callback sink accepts asynchronous messages and the completion tag.
    async fn on_copy_data<C>(&self, _client: &mut C, _copy_data: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>;

    /// Called when the client closes its input half. During COPY BOTH this
    /// can happen while the output stream is still active. A CommandComplete
    /// sent here supplies the final tag, which the driver holds until both
    /// directions have finished. If omitted, the driver counts typed data
    /// rows (excluding empty chunks and the binary trailer) or raw frames.
    async fn on_copy_done<C>(&self, _client: &mut C, _done: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>;

    /// Called when the client aborts the copy-in operation.
    async fn on_copy_fail<C>(&self, _client: &mut C, fail: CopyFail) -> PgWireError
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        PgWireError::UserError(Box::new(ErrorInfo::new(
            SEVERITY_ERROR.to_string(),
            "XX000".to_string(),
            format!("COPY IN mode terminated by the user: {}", fail.message),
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
    let header = CopyOutResponse::new(resp.format, resp.columns as i16, resp.column_formats());
    client
        .send(PgWireBackendMessage::CopyOutResponse(header))
        .await?;
    send_copy_stream(client, resp.data_stream, resp.raw).await
}

/// Send the COPY BOTH header, stream the supplied rows and finish the outbound
/// operation. This standalone helper only requires a sink.
pub async fn send_copy_both_response<C>(client: &mut C, resp: CopyResponse) -> PgWireResult<()>
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let header = CopyBothResponse::new(resp.format, resp.columns as i16, resp.column_formats());
    client
        .send(PgWireBackendMessage::CopyBothResponse(header))
        .await?;
    send_copy_stream(client, resp.data_stream, resp.raw).await
}

async fn send_copy_stream<C>(
    client: &mut C,
    mut data_stream: SendableCopyDataStream,
    raw: bool,
) -> PgWireResult<()>
where
    C: Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let mut rows = 0;

    while let Some(copy_data) = data_stream.next().await {
        match copy_data {
            Ok(data) => {
                if raw || !data.data.is_empty() {
                    rows += usize::from(raw || data.data.as_ref() != [0xff, 0xff]);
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

/// Outgoing half of a COPY BOTH exchange, installed by the query handler
/// and taken once by the socket driver.
pub(crate) struct CopyBothOutput {
    pub session: Mutex<Option<CopyBothSession>>,
    pub input_stall_timeout: Duration,
}

/// Enable full-duplex query dispatch for a transport that calls
/// `tokio::server::drive_copy_both` after each dispatched message.
/// Configure this before dispatch. The timeout bounds waiting on a full
/// inbound callback queue or a full post-CopyDone pipeline while output
/// finishes. The standard Tokio driver uses 60 seconds.
/// One additional frame may be read while waiting, allowing a following
/// CopyFail, Terminate, or EOF to interrupt a blocked callback. A control
/// behind further data is observed once the pending messages can be
/// processed. If the wait expires, COPY BOTH fails with SQLSTATE 57014
/// and recovers at Sync.
/// A separate CancelRequest remains available throughout the exchange.
pub fn enable_copy_both(client: &impl ClientInfo, input_stall_timeout: Duration) {
    client.session_extensions().insert(CopyBothOutput {
        session: Mutex::new(None),
        input_stall_timeout,
    });
}

pub(crate) struct CopyBothSession {
    pub output: SendableCopyDataStream,
    pub raw: bool,
    pub cancel: Option<oneshot::Receiver<()>>,
}

/// Start a COPY BOTH exchange. The Tokio socket driver polls the output
/// concurrently with incoming COPY messages after this function returns.
pub(crate) async fn start_copy_both<C>(
    client: &mut C,
    resp: CopyResponse,
    driver: &CopyBothOutput,
) -> PgWireResult<()>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let cancel = match client.session_extensions().get::<Arc<ConnectionHandle>>() {
        Some(handle) => Some(handle.start_query().await),
        None => None,
    };
    let header = CopyBothResponse::new(resp.format, resp.columns as i16, resp.column_formats());
    let session = CopyBothSession {
        output: resp.data_stream,
        raw: resp.raw,
        cancel,
    };
    client
        .send(PgWireBackendMessage::CopyBothResponse(header))
        .await?;
    *driver.session.lock().unwrap() = Some(session);
    Ok(())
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
    use super::*;
    use bytes::Bytes;
    use futures::{channel::mpsc, stream};
    use std::io;

    #[tokio::test]
    async fn standalone_copy_preserves_raw_frames() {
        let (tx, rx) = mpsc::unbounded();
        let mut sink = tx.sink_map_err(io::Error::other);
        let chunks = stream::iter(
            [Bytes::new(), Bytes::from_static(&[0xff, 0xff])]
                .map(|payload| Ok(CopyData::new(payload))),
        );
        send_copy_both_response(&mut sink, CopyResponse::raw(1, 0, chunks))
            .await
            .unwrap();
        drop(sink);
        let messages: Vec<_> = rx.collect().await;
        assert!(matches!(&messages[..], [
                PgWireBackendMessage::CopyBothResponse(_), PgWireBackendMessage::CopyData(empty),
                PgWireBackendMessage::CopyData(data), PgWireBackendMessage::CopyDone(_),
                PgWireBackendMessage::CommandComplete(tag)
            ] if empty.data.is_empty() && data.data.as_ref() == [0xff, 0xff] && tag.tag == "COPY 2"));
    }
}
