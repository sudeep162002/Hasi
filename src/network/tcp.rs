use anyhow::{Ok, Result};
use tokio::net::{TcpListener, TcpStream};

async fn handle_connection(_socket: TcpStream) -> Result<()> {
    Ok(())
}

pub async fn start_tcp_server(addr: &str) -> Result<()> {
    let listner = TcpListener::bind(addr).await?;

    println!("TCP server listening on {}", addr);

    loop {
        let (socket, _) = listner.accept().await?;

        tokio::spawn(async move {
            if let Err(e) = handle_connection(socket).await {
                println!("connection error: {}", e);
            }
        });
    }
}
