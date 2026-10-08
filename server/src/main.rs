use std::env;
use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;

use russh::Channel;
use russh::keys::{Algorithm, PrivateKey, PublicKey};
use russh::server::{self, Auth, ChannelOpenHandle, Config, Handler, Server, Session};
use sha1::{Digest, Sha1};
use util::connection::Connection;
use util::protocol::{Have, Message, PROTOCOL_VERSION};
use walkdir::WalkDir;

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

    async fn auth_publickey(
        &mut self,
        _user: &str,
        _public_key: &PublicKey,
    ) -> Result<Auth, Self::Error> {
        // In production, verify against `authorized_keys`
        Ok(Auth::Accept)
    }

    // The client opens one long-lived session channel; hand it off to a task
    // that speaks the message protocol for the rest of the connection.
    async fn channel_open_session(
        &mut self,
        channel: Channel<server::Msg>,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        reply.accept().await;
        tokio::spawn(handle_client(channel));
        Ok(())
    }
}

async fn handle_client(channel: Channel<server::Msg>) {
    let Connection { tx, mut rx } = Connection::spawn(channel.into_stream());

    // Unprompted: the server speaks first
    let _ = tx
        .send(Message::Hello {
            version: PROTOCOL_VERSION,
        })
        .await;

    let root = env::current_dir().unwrap();

    for file in WalkDir::new(&root)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_file())
        .map(|e| e.into_path())
    {
        let hash = file_hash(&file);
        let rel = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");

        dbg!(&rel);
        let have_msg = Message::Have(Have::new(rel, hash));
        let _ = tx.send(have_msg).await;
    }

    while let Some(msg) = rx.recv().await {
        println!("Client says: {msg:?}");
        let reply = match msg {
            Message::Hello { .. } => None,
            Message::Have(_) => None,
        };
        if let Some(reply) = reply
            && tx.send(reply).await.is_err()
        {
            break;
        }
    }

    println!("Client disconnected");
}

fn file_hash(path: &PathBuf) -> [u8; 20] {
    let mut f = std::fs::File::open(path).unwrap();
    let mut hasher = Sha1::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }

    hasher.finalize().into()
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
