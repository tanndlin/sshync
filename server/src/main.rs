use std::env;
use std::sync::Arc;

use std::io::SeekFrom;

use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::mpsc;

use russh::Channel;
use russh::keys::{Algorithm, PrivateKey, PublicKey};
use russh::server::{self, Auth, ChannelOpenHandle, Config, Handler, Server, Session};
use util::connection::Connection;
use util::protocol::{File, Message, PROTOCOL_VERSION, Request};
use util::{chunk_ranges, get_hashes, mtime_secs, relative_path};
use walkdir::WalkDir;

enum Job {
    Range(Request),
    Whole(String),
}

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

    let meta_tx = tx.clone();
    tokio::task::spawn_blocking(move || {
        let root = env::current_dir().unwrap();

        for entry in WalkDir::new(&root)
            .into_iter()
            .filter_map(Result::ok)
            .filter(|e| e.file_type().is_file())
        {
            let Ok(metadata) = entry.metadata() else {
                continue;
            };
            let meta = Message::Meta {
                path: relative_path(entry.path()),
                size: metadata.len(),
                mtime: mtime_secs(&metadata),
            };
            if meta_tx.blocking_send(meta).is_err() {
                return;
            }
        }

        let _ = meta_tx.blocking_send(Message::Done);
    });

    let have_tx = tx.clone();
    let (job_tx, mut job_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some(job) = job_rx.recv().await {
            let sent = match job {
                Job::Range(request) => send_chunk(&tx, request).await,
                Job::Whole(path) => send_file(&tx, path).await,
            };
            if sent.is_err() {
                break;
            }
        }
    });

    println!("Client connected... server listening");

    while let Some(msg) = rx.recv().await {
        println!("Client says: {msg:?}");
        let job = match msg {
            Message::Request(request) => Job::Range(request),
            Message::Fetch { path } => Job::Whole(path),
            Message::Compare { path } => {
                send_hashes(have_tx.clone(), path);
                continue;
            }
            Message::Hello { .. }
            | Message::Meta { .. }
            | Message::Have(_)
            | Message::File(_)
            | Message::Done => continue,
        };
        if job_tx.send(job).is_err() {
            break;
        }
    }

    println!("Client disconnected");
}

fn send_hashes(tx: mpsc::Sender<Message>, path: String) {
    rayon::spawn(move || {
        let absolute_path = env::current_dir().unwrap().join(path);
        let _ = get_hashes(absolute_path)
            .unwrap()
            .unwrap()
            .try_for_each(|have| tx.blocking_send(have.unwrap().into()));
    });
}

async fn send_file(tx: &mpsc::Sender<Message>, path: String) -> Result<(), ()> {
    let mut file = tokio::fs::File::open(&path).await.unwrap();
    let file_size = file.metadata().await.unwrap().len();

    for range in chunk_ranges(file_size) {
        let mut bytes = vec![0u8; (range.end - range.start) as usize];
        file.read_exact(&mut bytes).await.unwrap();
        let done = range.end == file_size;
        let chunk = File::new(path.clone(), bytes, file_size, range.start, range.end, done);
        tx.send(Message::File(chunk)).await.map_err(|_| ())?;
    }

    Ok(())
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
