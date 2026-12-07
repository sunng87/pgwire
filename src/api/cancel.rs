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
    async fn on_client_disconnect(&self, cancel_request: CancelRequest);
}

/// Default cancel handler that delegates to the connection manager.
///
/// Set [`Self::cancel_on_disconnect`] to automatically cancel running operations when the client disconnects.
#[derive(Debug, derive_new::new)]
pub struct DefaultCancelHandler {
    manager: Arc<ConnectionManager>,
    #[new(default)]
    cancel_on_disconnect: bool,
}

impl DefaultCancelHandler {
    /// Also cancel operations when the client disconnects (not enabled by default).
    #[inline]
    pub fn cancel_on_disconnect(mut self) -> Self {
        self.cancel_on_disconnect = true;
        self
    }
}

#[async_trait]
impl CancelHandler for DefaultCancelHandler {
    async fn on_cancel_request(&self, cancel_request: CancelRequest) {
        self.manager
            .cancel(cancel_request.pid, &cancel_request.secret_key)
            .await;
    }

    async fn on_client_disconnect(&self, cancel_request: CancelRequest) {
        if self.cancel_on_disconnect {
            self.on_cancel_request(cancel_request).await;
        }
    }
}

#[async_trait]
impl CancelHandler for super::NoopHandler {
    async fn on_cancel_request(&self, _cancel_request: CancelRequest) {}
    async fn on_client_disconnect(&self, _cancel_request: CancelRequest) {}
}
