//! A pgwire server behind a PROXY protocol proxy. The listener on 5433 only
//! accepts the networks in `ProxyProtocolConfig::trusted_networks` and expects
//! a PROXY header (v1 or v2) first; handlers then see the client address from
//! the header. With HAProxy in front, `psql -h 127.0.0.1 -p 5432`:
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
//! Or send a header by hand: `printf 'PROXY TCP4 10.10.10.10 127.0.0.1 40000 5433\r\n' | nc 127.0.0.1 5433`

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

    // Every other peer is rejected before it can send anything.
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
                    eprintln!("{peer}: {error}");
                    return;
                }
            };
            println!("{peer}: accepted {}", socket.proxy_header().unwrap());
            let _ = process_socket(socket, None, factory_ref).await;
        });
    }
}
