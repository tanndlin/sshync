use anyhow::Context;
use clap::Parser;
use std::{env, net::TcpStream};

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(short, long, value_parser = validate_ssh_connection_string)]
    connection_string: String,
}

fn main() -> anyhow::Result<()> {
    let path = env::current_dir()?;
    println!("Running in: {path:?}");

    let Args { connection_string } = Args::parse();
    let (user, domain) = connection_string
        .split_once("@")
        .context("Failed to parse args")?;

    let tcp_client = TcpStream::connect(format!("{domain}:22"))?;
    println!("Connected to server: {domain}");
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
