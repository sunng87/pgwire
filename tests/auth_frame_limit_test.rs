//! Frontend frames are limited to the size of a password message while
//! authentication is in progress. GHSA-8rj9-9hhv-8qxc

use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::{Sink, SinkExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

use pgwire::api::auth::{StartupHandler, save_startup_parameters_to_metadata};
use pgwire::api::{ClientInfo, PgWireConnectionState, PgWireServerHandlers};
use pgwire::error::{PgWireError, PgWireResult, SEVERITY_ERROR};
use pgwire::messages::Message;
use pgwire::messages::response::{ErrorResponse, ReadyForQuery, TransactionStatus};
use pgwire::messages::startup::{Authentication, PasswordMessageFamily};
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};
use pgwire::tokio::process_socket;

fn password_message_limit() -> usize {
    PasswordMessageFamily::max_message_length()
}

/// The only accepted password, nearly as long as a frame allows
fn expected_password() -> String {
    "p".repeat(password_message_limit() - 100)
}

/// Accepts `expected_password()` and reports any other message type to the client
struct AskPassword;

fn kind(message: &PgWireFrontendMessage) -> &'static str {
    match message {
        PgWireFrontendMessage::Query(_) => "Query",
        PgWireFrontendMessage::Parse(_) => "Parse",
        PgWireFrontendMessage::Bind(_) => "Bind",
        PgWireFrontendMessage::CopyData(_) => "CopyData",
        PgWireFrontendMessage::PasswordMessageFamily(_) => "PasswordMessageFamily",
        PgWireFrontendMessage::Startup(_) => "Startup",
        PgWireFrontendMessage::CancelRequest(_) => "CancelRequest",
        PgWireFrontendMessage::SslNegotiation(_) => "SslNegotiation",
        _ => "other",
    }
}

#[async_trait]
impl StartupHandler for AskPassword {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        match message {
            PgWireFrontendMessage::Startup(startup) => {
                save_startup_parameters_to_metadata(client, &startup);
                client.set_state(PgWireConnectionState::AuthenticationInProgress);
                client
                    .send(PgWireBackendMessage::Authentication(
                        Authentication::CleartextPassword,
                    ))
                    .await?
            }
            PgWireFrontendMessage::PasswordMessageFamily(password) => {
                let password = password.into_password()?;
                if password.password != expected_password() {
                    return Err(PgWireError::InvalidPassword("wrong password".to_owned()));
                }
                client.set_state(PgWireConnectionState::ReadyForQuery);
                client
                    .send(PgWireBackendMessage::Authentication(Authentication::Ok))
                    .await?;
                client
                    .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                        TransactionStatus::Idle,
                    )))
                    .await?;
            }
            other => {
                let error = ErrorResponse::new(vec![
                    (b'S', SEVERITY_ERROR.to_owned()),
                    (b'C', "XX000".to_owned()),
                    (
                        b'M',
                        format!("unexpected {} while authenticating", kind(&other)),
                    ),
                ]);
                client
                    .send(PgWireBackendMessage::ErrorResponse(error))
                    .await?
            }
        }
        Ok(())
    }
}

struct Handlers;

impl PgWireServerHandlers for Handlers {
    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        Arc::new(AskPassword)
    }
}

async fn spawn_server() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(process_socket(socket, None, Handlers));
        }
    });
    addr
}

async fn connect_until_password_request(addr: std::net::SocketAddr) -> TcpStream {
    let mut client = TcpStream::connect(addr).await.unwrap();
    let params = b"user\0test\0\0";
    client.write_i32(params.len() as i32 + 8).await.unwrap();
    client.write_i32(196608).await.unwrap();
    client.write_all(params).await.unwrap();

    // AuthenticationCleartextPassword
    let mut request = [0u8; 9];
    client.read_exact(&mut request).await.unwrap();
    assert_eq!(request, *b"R\0\0\0\x08\0\0\0\x03");
    client
}

/// Send a frame header declaring `len` bytes, the length field included
async fn send_header(client: &mut TcpStream, message_type: u8, len: usize) {
    client.write_u8(message_type).await.unwrap();
    client.write_i32(len as i32).await.unwrap();
}

async fn send_query_frame(client: &mut TcpStream, len: usize) {
    send_header(client, b'Q', len).await;
    // `len - 5` query bytes and the terminating NUL
    client.write_all(&vec![b'a'; len - 5]).await.unwrap();
    client.write_u8(0).await.unwrap();
}

/// Read one backend message, the type byte and length included
async fn read_message(client: &mut TcpStream) -> Vec<u8> {
    let mut message_type = [0u8; 1];
    client.read_exact(&mut message_type).await.unwrap();
    let len = client.read_i32().await.unwrap() as usize;
    let mut message = message_type.to_vec();
    let mut body = vec![0u8; len - 4];
    client.read_exact(&mut body).await.unwrap();
    message.extend_from_slice(&body);
    message
}

/// Whether the server closes the connection without sending anything
async fn closed_without_reply(client: &mut TcpStream) -> bool {
    matches!(
        timeout(Duration::from_secs(5), client.read(&mut [0u8; 1])).await,
        Ok(Ok(0) | Err(_))
    )
}

#[tokio::test]
async fn large_frames_are_refused_on_their_header_before_authentication() {
    let addr = spawn_server().await;
    // The types with a 1 GiB limit; no body is ever sent
    for message_type in *b"QPBd" {
        let mut client = connect_until_password_request(addr).await;
        send_header(&mut client, message_type, 500_000_000).await;
        assert!(
            closed_without_reply(&mut client).await,
            "message type {}",
            message_type as char
        );
    }
}

#[tokio::test]
async fn frames_over_the_password_limit_are_refused_before_authentication() {
    let addr = spawn_server().await;
    let mut client = connect_until_password_request(addr).await;
    // Complete frame; if accepted, the handler reports it like below
    send_query_frame(&mut client, password_message_limit() + 1).await;
    assert!(closed_without_reply(&mut client).await);
}

#[tokio::test]
async fn frames_within_the_password_limit_reach_the_startup_handler() {
    let addr = spawn_server().await;
    let mut client = connect_until_password_request(addr).await;
    send_query_frame(&mut client, password_message_limit()).await;
    let reply = read_message(&mut client).await;
    assert_eq!(reply[0], b'E');
    let marker = b"unexpected Query while authenticating";
    assert!(reply.windows(marker.len()).any(|w| w == marker));
}

#[tokio::test]
async fn large_password_still_authenticates() {
    let addr = spawn_server().await;
    let mut client = connect_until_password_request(addr).await;
    let password = expected_password();
    send_header(&mut client, b'p', 5 + password.len()).await;
    client.write_all(password.as_bytes()).await.unwrap();
    client.write_u8(0).await.unwrap();

    // AuthenticationOk
    let mut ok = [0u8; 9];
    client.read_exact(&mut ok).await.unwrap();
    assert_eq!(ok, *b"R\0\0\0\x08\0\0\0\x00");
    // ReadyForQuery
    let mut r4q = [0u8; 6];
    client.read_exact(&mut r4q).await.unwrap();
    assert_eq!(&r4q[..1], b"Z");
}
