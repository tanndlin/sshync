use anyhow::Context;
use clap::Parser;
use russh::{
    ChannelMsg, client,
    keys::{PublicKeyOrCertificate, agent::client::AgentClient},
};
use std::{env, io::Write, sync::Arc};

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

    // 4. Open a channel and run a command
    let mut channel = ssh_session.channel_open_session().await?;
    channel.exec(true, "uptime").await?;

    // 5. Read the output from the remote command
    let mut stdout = std::io::stdout();
    let mut exit_status = None;
    while let Some(msg) = channel.wait().await {
        match msg {
            ChannelMsg::Data { data } => {
                stdout.write_all(&data)?;
                stdout.flush()?;
            }
            ChannelMsg::ExitStatus { exit_status: code } => exit_status = Some(code),
            _ => {}
        }
    }

    // 6. Wait for the channel to close
    println!("Exit status: {exit_status:?}");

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
