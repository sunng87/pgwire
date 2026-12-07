//! A pgwire server behind a layer-4 proxy that speaks the PROXY protocol
//! (HAProxy, nginx `stream`, a cloud load balancer, ...).
//!
//! The listener on port 5433 only accepts connections from the networks in
//! `ProxyProtocolConfig::trusted_networks`, expects a PROXY header (version 1
//! or 2) as the first bytes of every connection, and then processes the
//! connection exactly like `examples/server.rs` does. Handlers see the client
//! address advertised in the header, not the proxy's.
//!
//! With HAProxy in front:
//!
//! ```text
//! frontend pgsql
//!     bind *:5432
//!     mode tcp
//!     default_backend pgsql_proxy
//! backend pgsql_proxy
//!     mode tcp
//!     server pg 127.0.0.1:5433 send-proxy-v2
//! ```
//!
//! then `psql -h 127.0.0.1 -p 5432`. Without a proxy, send a header by hand and
//! watch it being logged:
//!
//! ```text
//! printf 'PROXY TCP4 10.10.10.10 127.0.0.1 40000 5433\r\n' | nc 127.0.0.1 5433
//! ```

use std::sync::Arc;

use tokio::net::TcpListener;

use pgwire::api::PgWireServerHandlers;
use pgwire::api::auth::StartupHandler;
use pgwire::api::query::SimpleQueryHandler;
use pgwire::tokio::{ProxyProtocolConfig, ensure_proxy_protocol, process_socket};

mod common;

impl PgWireServerHandlers for common::DummyProcessorFactory {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.handler.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.handler.clone()
    }
}

#[tokio::main]
pub async fn main() {
    let factory = Arc::new(common::DummyProcessorFactory::new());

    // Only the proxy may use this listener. Every other peer is rejected before
    // it can send anything.
    let config = Arc::new(ProxyProtocolConfig::new(["127.0.0.1/32".parse().unwrap()]));

    let server_addr = "127.0.0.1:5433";
    let listener = TcpListener::bind(server_addr).await.unwrap();
    println!(
        "Listening to {server_addr} behind a PROXY protocol proxy, trusted networks: {:?}",
        config.trusted_networks
    );
    loop {
        let (socket, peer) = listener.accept().await.unwrap();
        let factory_ref = factory.clone();
        let config = config.clone();
        tokio::spawn(async move {
            let socket = match ensure_proxy_protocol(socket, &config).await {
                Ok(socket) => socket,
                Err(error) => {
                    // Nothing was sent to the client: it only sees a closed connection.
                    eprintln!("{peer}: {error}");
                    return;
                }
            };
            println!("{peer}: accepted {}", socket.proxy_header().unwrap());
            let _ = process_socket(socket, None, factory_ref).await;
        });
    }
}
