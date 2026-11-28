use anyhow::Context;
use clap::Parser;
use russh::{
    client,
    keys::{PublicKeyOrCertificate, agent::client::AgentClient},
};

use std::{
    collections::HashMap,
    env,
    io::{Seek, SeekFrom, Write},
    path::Path,
    sync::Arc,
};
use tokio::sync::{mpsc, oneshot};
use util::{
    MAX_FILE_CHUNK_SIZE,
    connection::Connection,
    get_hashes,
    protocol::{File, Have, Message, PROTOCOL_VERSION, Request},
};

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(value_parser = validate_ssh_connection_string)]
    connection_string: String,
}

struct Client;

impl client::Handler for Client {
    type Error = russh::Error;

    fn check_server_key(
        &mut self,
        _server_public_key: &PublicKeyOrCertificate,
    ) -> impl Future<Output = Result<bool, Self::Error>> {
        std::future::ready(Ok(true))
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let path = env::current_dir()?;
    println!("Running in: {}", path.display());

    let Args { connection_string } = Args::parse();
    let (user, domain) = connection_string
        .split_once('@')
        .context("Failed to parse args")?;

    let config = Arc::new(client::Config {
        nodelay: true,
        ..Default::default()
    });
    let mut ssh_session = client::connect(config, (domain, 2222), Client).await?;

    #[cfg(windows)]
    let mut agent = AgentClient::connect_named_pipe(r"\\.\pipe\openssh-ssh-agent").await?;
    #[cfg(unix)]
    let mut agent = AgentClient::connect_env().await?;
    let hash_alg = ssh_session.best_supported_rsa_hash().await?.flatten();

    let mut is_authed = false;
    for identity in agent.request_identities().await? {
        let key = identity.public_key().into_owned();
        if ssh_session
            .authenticate_publickey_with(user, key, hash_alg, &mut agent)
            .await?
            .success()
        {
            is_authed = true;
            break;
        }
    }

    // TODO: Handle password if no ssh key worked
    assert!(is_authed);

    println!("Connceted to server ({domain}) via ssh");

    let channel = ssh_session.channel_open_session().await?;
    let Connection { tx, mut rx } = Connection::spawn(channel.into_stream());
    let (req_tx, mut req_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some(msg) = req_rx.recv().await {
            if tx.send(msg).await.is_err() {
                break;
            }
        }
    });

    let (have_tx, have_rx) = mpsc::unbounded_channel();
    let (total_tx, mut total_rx) = oneshot::channel();
    tokio::task::spawn_blocking(move || check_haves(have_rx, &req_tx, total_tx));

    let mut requested = None;
    let mut received = 0;

    loop {
        tokio::select! {
            msg = rx.recv() => {
                let Some(msg) = msg else { break };
                println!("Server says: {msg:?}");
                match msg {
                    Message::Hello { version } if version != PROTOCOL_VERSION => {
                        anyhow::bail!("Protocol mismatch: server {version}, client {PROTOCOL_VERSION}");
                    }
                    Message::Have(_) | Message::Done => {
                        let _ = have_tx.send(msg);
                    }
                    Message::File(file) => {
                        handle_file(file);
                        received += 1;
                    }
                    Message::Hello { .. } | Message::Request(_) => {}
                }
            }
            total = &mut total_rx, if requested.is_none() => {
                requested = Some(total?);
            }
        }

        if requested == Some(received) {
            println!("Sync complete");
            ssh_session
                .disconnect(russh::Disconnect::ByApplication, "", "en")
                .await?;
            return Ok(());
        }
    }

    println!("Server disconnected");

    Ok(())
}

fn validate_ssh_connection_string(s: &str) -> Result<String, String> {
    if let Some((user, domain)) = s.split_once('@')
        && !user.is_empty()
        && !domain.is_empty()
    {
        Ok(s.to_string())
    } else {
        Err("The string must be an ssh connection string: ie: user@domain".to_string())
    }
}

fn check_haves(
    mut haves: mpsc::UnboundedReceiver<Message>,
    requests: &mpsc::UnboundedSender<Message>,
    total: oneshot::Sender<usize>,
) {
    let mut hashes = HashMap::new();
    let mut requested = 0;

    while let Some(msg) = haves.blocking_recv() {
        match msg {
            Message::Have(have) => {
                if let Some(request) = check_have(&mut hashes, have) {
                    requested += 1;
                    let _ = requests.send(request);
                }
            }
            Message::Done => {
                let _ = total.send(requested);
                return;
            }
            Message::Hello { .. } | Message::Request(_) | Message::File(_) => {}
        }
    }
}

fn check_have(hashes: &mut HashMap<String, Option<Vec<u128>>>, have: Have) -> Option<Message> {
    let Have {
        path,
        file_size,
        start,
        end,
        hash,
        done,
    } = have;

    if done
        && let Ok(file) = std::fs::OpenOptions::new().write(true).open(&path)
        && file.metadata().is_ok_and(|m| m.len() != file_size)
    {
        file.set_len(file_size).unwrap();
    }

    let hashes = hashes.entry(path.clone()).or_insert_with(|| {
        let absolute_path = env::current_dir().unwrap().join(&path);
        get_hashes(absolute_path)
            .unwrap()
            .map(|haves| haves.map(|have| have.unwrap().hash).collect())
    });

    let index = (start / MAX_FILE_CHUNK_SIZE) as usize;
    let local_hash = hashes.as_ref().and_then(|hashes| hashes.get(index));
    if local_hash == Some(&hash) {
        return None;
    }

    if local_hash.is_some() {
        println!("Chunk hash mismatch for: {path} ({start}..{end})");
    }
    Some(Message::Request(Request::new(path, start, end)))
}

fn handle_file(file: File) {
    let File {
        path, start, bytes, ..
    } = file;

    if let Some(parent) = Path::new(&path).parent() {
        std::fs::create_dir_all(parent).unwrap();
    }

    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .unwrap();
    file.seek(SeekFrom::Start(start)).unwrap();
    file.write_all(&bytes).unwrap();
}
