use std::sync::Arc;

use russh::keys::{Algorithm, PrivateKey};
use russh::server::{Auth, Config, Handler, Server, Session};
use russh::*;

#[derive(Clone)]
struct SshServer;

impl Server for SshServer {
    type Handler = ClientSession;

    fn new_client(&mut self, _peer: Option<std::net::SocketAddr>) -> Self::Handler {
        ClientSession
    }
}

struct ClientSession;

impl Handler for ClientSession {
    type Error = russh::Error;

    // Handle public key authentication (accepting/rejecting keys)
    async fn auth_publickey(
        &mut self,
        _user: &str,
        _public_key: &russh::keys::PublicKey,
    ) -> Result<Auth, russh::Error> {
        // In production, verify against `authorized_keys`
        Ok(Auth::Accept)
    }

    // Handle password authentication
    async fn auth_password(&mut self, _user: &str, _password: &str) -> Result<Auth, russh::Error> {
        // In production, check password hash
        Ok(Auth::Accept)
    }

    // Handle incoming command execution or shell requests
    async fn channel_open_session(
        &mut self,
        _channel: Channel<server::Msg>,
        reply: server::ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), russh::Error> {
        reply.accept().await;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = PrivateKey::random(&mut rand::rng(), Algorithm::Rsa { hash: None })?;
    let config = Config {
        keys: vec![key],
        ..Default::default()
    };
    let config = Arc::new(config);

    let mut server = SshServer;
    server.run_on_address(config, "0.0.0.0:2222").await?;

    Ok(())
}
