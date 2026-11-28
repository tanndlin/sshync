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
    time::{Duration, UNIX_EPOCH},
};
use tokio::sync::mpsc;
use util::{
    MAX_FILE_CHUNK_SIZE,
    connection::Connection,
    get_hashes, mtime_secs,
    protocol::{File, Have, Message, PROTOCOL_VERSION, Request},
};

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(value_parser = validate_ssh_connection_string)]
    connection_string: String,

    #[arg(
        long,
        help = "Compare chunk hashes even when size and modification time match"
    )]
    checksum: bool,
}

struct Pending {
    mtime: u64,
    whole: bool,
    expected: Option<usize>,
    received: usize,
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

    let Args {
        connection_string,
        checksum,
    } = Args::parse();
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
    let (hashed_tx, mut hashed_rx) = mpsc::unbounded_channel();
    let worker_req_tx = req_tx.clone();
    tokio::task::spawn_blocking(move || check_haves(have_rx, &worker_req_tx, &hashed_tx));

    let mut pending = HashMap::new();
    let mut server_done = false;

    loop {
        tokio::select! {
            msg = rx.recv() => {
                let Some(msg) = msg else { break };
                println!("Server says: {msg:?}");
                match msg {
                    Message::Hello { version } if version != PROTOCOL_VERSION => {
                        anyhow::bail!("Protocol mismatch: server {version}, client {PROTOCOL_VERSION}");
                    }
                    Message::Meta { path, size, mtime } => {
                        if let Some(request) = check_meta(&mut pending, path, size, mtime, checksum) {
                            let _ = req_tx.send(request);
                        }
                    }
                    Message::Have(have) => {
                        let _ = have_tx.send(have);
                    }
                    Message::File(file) => on_file(&mut pending, file)?,
                    Message::Done => server_done = true,
                    Message::Hello { .. }
                    | Message::Fetch { .. }
                    | Message::Compare { .. }
                    | Message::Request(_) => {}
                }
            }
            Some((path, requested)) = hashed_rx.recv() => {
                if let Some(entry) = pending.get_mut(&path) {
                    entry.expected = Some(requested);
                }
                finish_if_complete(&mut pending, &path, None)?;
            }
        }

        if server_done && pending.is_empty() {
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

fn check_meta(
    pending: &mut HashMap<String, Pending>,
    path: String,
    size: u64,
    mtime: u64,
    checksum: bool,
) -> Option<Message> {
    let local = std::fs::metadata(&path).ok();
    if !checksum
        && local
            .as_ref()
            .is_some_and(|m| m.len() == size && mtime_secs(m) == mtime)
    {
        return None;
    }

    let whole = local.is_none();
    pending.insert(
        path.clone(),
        Pending {
            mtime,
            whole,
            expected: None,
            received: 0,
        },
    );

    Some(if whole {
        Message::Fetch { path }
    } else {
        Message::Compare { path }
    })
}

fn on_file(pending: &mut HashMap<String, Pending>, file: File) -> anyhow::Result<()> {
    let path = file.path.clone();
    let done = file.done;
    let written = handle_file(file);
    if let Some(entry) = pending.get_mut(&path) {
        entry.received += 1;
        if entry.whole && done {
            entry.expected = Some(entry.received);
        }
    }
    finish_if_complete(pending, &path, Some(&written))
}

fn finish_if_complete(
    pending: &mut HashMap<String, Pending>,
    path: &str,
    open_file: Option<&std::fs::File>,
) -> anyhow::Result<()> {
    let Some(entry) = pending.get(path) else {
        return Ok(());
    };
    if entry.expected != Some(entry.received) {
        return Ok(());
    }

    let mtime = UNIX_EPOCH + Duration::from_secs(entry.mtime);
    pending.remove(path);
    match open_file {
        Some(file) => file.set_modified(mtime)?,
        None => std::fs::OpenOptions::new()
            .write(true)
            .open(path)?
            .set_modified(mtime)?,
    }
    Ok(())
}

fn check_haves(
    mut haves: mpsc::UnboundedReceiver<Have>,
    requests: &mpsc::UnboundedSender<Message>,
    finished: &mpsc::UnboundedSender<(String, usize)>,
) {
    let mut hashes = HashMap::new();
    let mut requested: HashMap<String, usize> = HashMap::new();

    while let Some(have) = haves.blocking_recv() {
        let path = have.path.clone();
        let done = have.done;
        let count = requested.entry(path.clone()).or_default();
        if let Some(request) = check_have(&mut hashes, have) {
            *count += 1;
            let _ = requests.send(request);
        }

        if done {
            hashes.remove(&path);
            let count = requested.remove(&path).unwrap_or_default();
            let _ = finished.send((path, count));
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

fn handle_file(file: File) -> std::fs::File {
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
    file
}
