use std::{
    env,
    net::{SocketAddr, TcpListener, TcpStream},
};

fn main() -> std::io::Result<()> {
    let path = env::current_dir()?;
    println!("Running in: {path:?}");

    let tcp_listener = TcpListener::bind("0.0.0.0:12345")?;
    loop {
        let (stream, client_addr) = tcp_listener.accept()?;
        handle_client(stream, client_addr);
    }
}

fn handle_client(stream: TcpStream, client_addr: SocketAddr) {
    println!("Connected to client: {client_addr}");
}
