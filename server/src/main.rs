use std::env;
use std::sync::Arc;

use std::io::SeekFrom;

use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::mpsc;

use rayon::iter::{ParallelBridge, ParallelIterator};
use russh::Channel;
use russh::keys::{Algorithm, PrivateKey, PublicKey};
use russh::server::{self, Auth, ChannelOpenHandle, Config, Handler, Server, Session};
use util::connection::Connection;
use util::get_hashes;
use util::protocol::{File, Message, PROTOCOL_VERSION, Request};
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

    fn auth_publickey(
        &mut self,
        _user: &str,
        _public_key: &PublicKey,
    ) -> impl Future<Output = Result<Auth, Self::Error>> {
        // In production, verify against `authorized_keys`
        std::future::ready(Ok(Auth::Accept))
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

    let have_tx = tx.clone();
    tokio::task::spawn_blocking(move || {
        let root = env::current_dir().unwrap();

        let _ = WalkDir::new(&root)
            .into_iter()
            .filter_map(Result::ok)
            .filter(|e| e.file_type().is_file())
            .map(walkdir::DirEntry::into_path)
            .par_bridge()
            .try_for_each(|file| {
                get_hashes(file)
                    .unwrap()
                    .unwrap()
                    .try_for_each(|have| have_tx.blocking_send(have.unwrap().into()))
            });

        let _ = have_tx.blocking_send(Message::Done);
    });

    let (req_tx, mut req_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some(req) = req_rx.recv().await {
            if send_chunk(&tx, req).await.is_err() {
                break;
            }
        }
    });

    println!("Client connected... server listening");

    while let Some(msg) = rx.recv().await {
        println!("Client says: {msg:?}");
        match msg {
            Message::Request(req) => {
                if req_tx.send(req).is_err() {
                    break;
                }
            }

            Message::Hello { .. } | Message::Have(_) | Message::File(_) | Message::Done => {}
        }
    }

    println!("Client disconnected");
}

async fn send_chunk(tx: &mpsc::Sender<Message>, request: Request) -> Result<(), ()> {
    let Request { path, start, end } = request;

    let mut file = tokio::fs::File::open(&path).await.unwrap();
    let file_size = file.metadata().await.unwrap().len();

    let mut bytes = vec![0u8; (end - start) as usize];
    file.seek(SeekFrom::Start(start)).await.unwrap();
    file.read_exact(&mut bytes).await.unwrap();

    let done = end == file_size;
    let chunk = File::new(path, bytes, file_size, start, end, done);
    tx.send(Message::File(chunk)).await.map_err(|_| ())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = PrivateKey::random(&mut rand::rng(), Algorithm::Rsa { hash: None })?;
    let config = Config {
        keys: vec![key],
        nodelay: true,
        ..Default::default()
    };
    let config = Arc::new(config);

    let mut server = SshServer;
    server.run_on_address(config, "0.0.0.0:2222").await?;

    Ok(())
}
