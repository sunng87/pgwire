//! A single chat room over COPY BOTH. Run these in three terminals:
//!
//!     cargo run --features client-api --example chat-over-copy-both
//!     cargo run --features client-api --example chat-over-copy-both -- alice
//!     cargo run --features client-api --example chat-over-copy-both -- bob
//!
//! Each line is one CopyData frame. Type /quit to send CopyDone.

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::{Sink, SinkExt, StreamExt, TryStreamExt, stream};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{Notify, broadcast};

use pgwire::api::client::Config;
use pgwire::api::client::auth::DefaultStartupHandler;
use pgwire::api::copy::CopyHandler;
use pgwire::api::query::SimpleQueryHandler;
use pgwire::api::results::{CopyResponse, Response};
use pgwire::api::{ClientInfo, METADATA_USER, PgWireServerHandlers};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::copy::{CopyData, CopyDone};
use pgwire::messages::simplequery::Query;
use pgwire::messages::{PgWireBackendMessage as Backend, PgWireFrontendMessage as Frontend};
use pgwire::tokio::{client::PgWireClient, process_socket};

const PORT: u16 = 55432;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Clone)]
struct Chat {
    room: broadcast::Sender<Bytes>, // shared by everyone
    leave: Arc<Notify>,             // local to this connection
}

#[async_trait]
impl SimpleQueryHandler for Chat {
    async fn do_query<C>(&self, _client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + Sink<Backend> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        if query != "JOIN CHAT" {
            return Err(PgWireError::ApiError("expected JOIN CHAT".into()));
        }
        // Each subscriber receives messages even while its own client is silent.
        let messages = stream::unfold(self.room.subscribe(), |mut rx| async move {
            let line = match rx.recv().await {
                Ok(line) => line,
                Err(broadcast::error::RecvError::Lagged(n)) => format!("[missed {n} lines]").into(),
                Err(broadcast::error::RecvError::Closed) => return None,
            };
            Some((Ok(CopyData::new(line)), rx))
        })
        .take_until(self.leave.clone().notified_owned());
        Ok(vec![Response::CopyBoth(CopyResponse::new(0, 1, messages))])
    }
}

#[async_trait]
impl CopyHandler for Chat {
    async fn on_copy_data<C>(&self, client: &mut C, data: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<Backend> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        let name = client
            .metadata()
            .get(METADATA_USER)
            .ok_or(PgWireError::UserNameRequired)?;
        let line = String::from_utf8_lossy(&data.data);
        // Publishing never waits for slow readers, including our own output stream.
        let _ = self.room.send(format!("{name}: {line}").into());
        Ok(())
    }

    async fn on_copy_done<C>(&self, _client: &mut C, _done: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<Backend> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        // End just this subscription. pgwire sends CopyDone and CommandComplete.
        self.leave.notify_one();
        Ok(())
    }
}

impl PgWireServerHandlers for Chat {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        Arc::new(self.clone())
    }

    fn copy_handler(&self) -> Arc<impl CopyHandler> {
        Arc::new(self.clone())
    }
}

async fn serve(listener: TcpListener) -> std::io::Result<()> {
    let (room, _) = broadcast::channel(128);
    loop {
        let (socket, _) = listener.accept().await?;
        let chat = Chat {
            room: room.clone(),
            leave: Arc::new(Notify::new()),
        };
        tokio::spawn(process_socket(socket, None, chat));
    }
}

async fn join(port: u16, name: &str) -> Result<PgWireClient> {
    let mut config: Config = "host=127.0.0.1 sslmode=disable".parse()?;
    config.port(port).user(name);
    let mut client =
        PgWireClient::connect(Arc::new(config), DefaultStartupHandler::new(), None).await?;
    client
        .send(Frontend::Query(Query::new("JOIN CHAT".into())))
        .await?;
    match client.try_next().await? {
        Some(Backend::CopyBothResponse(_)) => Ok(client),
        other => Err(format!("could not join: {other:?}").into()),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let Some(name) = std::env::args().nth(1) else {
        let listener = TcpListener::bind(("127.0.0.1", PORT)).await?;
        println!("Chat listening on {}", listener.local_addr()?);
        return Ok(serve(listener).await?);
    };
    let mut client = join(PORT, &name).await?;
    println!("Joined as {name}. Type /quit to leave.");
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut sending = true;
    loop {
        tokio::select! {
            line = lines.next_line(), if sending => match line? {
                Some(line) if line != "/quit" => {
                    client.send(Frontend::CopyData(CopyData::new(line.into()))).await?;
                }
                _ => {
                    client.send(Frontend::CopyDone(CopyDone::new())).await?;
                    sending = false;
                }
            },
            msg = client.try_next() => match msg? {
                Some(Backend::CopyData(data)) => println!("{}", String::from_utf8_lossy(&data.data)),
                Some(Backend::CopyDone(_) | Backend::CommandComplete(_)) => {}
                Some(Backend::ReadyForQuery(_)) => return Ok(()),
                other => return Err(format!("chat interrupted: {other:?}").into()),
            },
        }
    }
}

#[tokio::test]
async fn chat_broadcasts_to_idle_peers_and_leaves_independently() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(serve(listener));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut alice = join(port, "alice").await.unwrap();
        let mut bob = join(port, "bob").await.unwrap();
        let hello = Frontend::CopyData(CopyData::new(Bytes::from_static(b"hi")));
        alice.send(hello).await.unwrap();
        for peer in [&mut bob, &mut alice] {
            let msg = peer.try_next().await.unwrap().unwrap();
            assert!(matches!(msg, Backend::CopyData(data) if data.data == "alice: hi"));
        }
        bob.send(Frontend::CopyDone(CopyDone::new())).await.unwrap();
        assert!(matches!(
            bob.try_next().await.unwrap(),
            Some(Backend::CopyDone(_))
        ));
        assert!(matches!(
            bob.try_next().await.unwrap(),
            Some(Backend::CommandComplete(_))
        ));
        assert!(matches!(
            bob.try_next().await.unwrap(),
            Some(Backend::ReadyForQuery(_))
        ));
        alice
            .send(Frontend::CopyData(CopyData::new(Bytes::from_static(
                b"still here",
            ))))
            .await
            .unwrap();
        let msg = alice.try_next().await.unwrap().unwrap();
        assert!(matches!(msg, Backend::CopyData(data) if data.data == "alice: still here"));
    })
    .await
    .unwrap();
}
