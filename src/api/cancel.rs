use std::future::poll_fn;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use async_trait::async_trait;
use futures::task::AtomicWaker;

use super::ConnectionManager;
use crate::messages::cancel::CancelRequest;

/// Handler for Cancel Request
#[async_trait]
pub trait CancelHandler: Send + Sync {
    /// Called when a cancel request is received.
    async fn on_cancel_request(&self, cancel_request: CancelRequest);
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

/// Whether the message being processed should be canceled if the client
/// disconnects, see [`ClientInfo::set_cancel_on_disconnect`].
///
/// [`ClientInfo::set_cancel_on_disconnect`]: super::ClientInfo::set_cancel_on_disconnect
#[derive(Debug, Default)]
pub(crate) struct CancelOnDisconnect {
    enabled: AtomicBool,
    waker: AtomicWaker,
}

impl CancelOnDisconnect {
    /// Returns whether cancellation on disconnect is enabled.
    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    /// Enables or disables cancellation on disconnect.
    pub(crate) fn set(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Release);
        if enabled {
            self.waker.wake();
        }
    }

    /// Completes once cancellation on disconnect is enabled.
    pub(crate) async fn enabled(&self) {
        poll_fn(|cx| {
            if self.is_enabled() {
                return Poll::Ready(());
            }
            self.waker.register(cx.waker());
            // Checked again after registering, so a `set(true)` racing with
            // the registration cannot be missed.
            if self.is_enabled() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }
}
