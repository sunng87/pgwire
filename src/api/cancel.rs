use std::sync::Arc;

use async_trait::async_trait;

use super::ConnectionManager;
use crate::messages::cancel::CancelRequest;

/// Handler for Cancel Request
#[async_trait]
pub trait CancelHandler: Send + Sync {
    /// Called when a client sends a cancel request.
    async fn on_cancel_request(&self, cancel_request: CancelRequest);

    /// Called when a TCP client disconnects while one of its messages is being
    /// processed after startup. `cancel_request` carries the session's backend key.
    ///
    /// The message processing has already started and runs concurrently with
    /// this callback. The session closes once both complete.
    ///
    /// Defaults to [`Self::on_cancel_request`].
    async fn on_client_disconnect(&self, cancel_request: CancelRequest) {
        self.on_cancel_request(cancel_request).await;
    }
}

/// Default cancel handler that delegates to the connection manager.
#[derive(Debug, derive_new::new)]
pub struct DefaultCancelHandler {
    manager: Arc<ConnectionManager>,
}

#[async_trait]
impl CancelHandler for DefaultCancelHandler {
    async fn on_cancel_request(&self, cancel_request: CancelRequest) {
        self.manager
            .cancel(cancel_request.pid, &cancel_request.secret_key)
            .await;
    }
}

#[async_trait]
impl CancelHandler for super::NoopHandler {
    async fn on_cancel_request(&self, _cancel_request: CancelRequest) {}
}
