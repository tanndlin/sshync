use anyhow::Context;
use clap::Parser;
use russh::{
    client,
    keys::{PublicKeyOrCertificate, agent::client::AgentClient},
};
use std::{env, io::Write, sync::Arc};
use util::{
    connection::Connection,
    protocol::{File, Have, Request},
};
use util::{
    file_hash,
    protocol::{Message, PROTOCOL_VERSION},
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

    async fn check_server_key(
        &mut self,
        _server_public_key: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        Ok(true)
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let path = env::current_dir()?;
    println!("Running in: {path:?}");

    let Args { connection_string } = Args::parse();
    let (user, domain) = connection_string
        .split_once("@")
        .context("Failed to parse args")?;

    let config = Arc::new(client::Config::default());
    let mut ssh_session = client::connect(config, (domain, 2222), Client).await?;

    let mut agent = AgentClient::connect_named_pipe(r"\\.\pipe\openssh-ssh-agent").await?;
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

    loop {
        tokio::select! {
            msg = rx.recv() => {
                let Some(msg) = msg else { break };
                println!("Server says: {msg:?}");
                if let Message::Hello { version } = msg
                    && version != PROTOCOL_VERSION
                {
                    anyhow::bail!("Protocol mismatch: server {version}, client {PROTOCOL_VERSION}");
                }

                if let Some(res) = match msg {
                    Message::Hello { .. } => None,
                    Message::Have(have) => handle_have(have),
                    Message::Request(_) => None,
                    Message::File(file) => {handle_file(file); None},
                } {
                    let _ = tx.send(res).await;
                }
            }
        }
    }

    println!("Server disconnected");

    Ok(())
}

fn validate_ssh_connection_string(s: &str) -> Result<String, String> {
    if let Some((user, domain)) = s.split_once("@")
        && !user.is_empty()
        && !domain.is_empty()
    {
        Ok(s.to_string())
    } else {
        Err("The string must be an ssh connection string: ie: user@domain".to_string())
    }
}

fn handle_have(have: Have) -> Option<Message> {
    let Have { path, hash } = have;

    let should_request = !std::path::Path::new(&path).is_file() || file_hash(&path) != hash;
    if std::path::Path::new(&path).is_file() && file_hash(&path) != hash {
        println!("File hash mismatch for: {path}");
    }

    should_request.then_some(Message::Request(Request::new(path)))
}

fn handle_file(file: File) {
    let File { path, bytes } = file;

    if let Some(parent) = std::path::Path::new(&path).parent() {
        std::fs::create_dir_all(parent).unwrap();
    }

    match std::fs::File::create(path) {
        Ok(mut f) => {
            if let Err(e) = f.write_all(&bytes) {
                eprintln!("Error writing to file: {e}")
            }
        }
        Err(e) => eprintln!("Error opening file: {e}"),
    }
}
