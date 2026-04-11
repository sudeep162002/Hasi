use crate::engine::{get, init, set};
use crate::aof::aof::{commit, Aof};
use anyhow::{Result, anyhow};
use std::result::Result::{Err, Ok};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::io::{AsyncWriteExt, Interest};
use tokio::net::{TcpListener, TcpStream};

static REQ_ID: AtomicUsize = AtomicUsize::new(0);
async fn handle_connection(stream: TcpStream) -> Result<()> {
    let (reader, mut writer) = stream.into_split();

    let mut reader = BufReader::new(reader);

    let mut line = String::new();

    loop {
        line.clear();
        let req_id = REQ_ID.fetch_add(1, Ordering::Relaxed);
        let _ = reader.read_line(&mut line).await?;
        let chunk: Vec<&str> = line.trim().split_whitespace().collect();

        if chunk.is_empty() {
            continue;
        }

        match chunk[0] {
            "GET" => {
                if chunk.len() < 2 {
                    return Err(anyhow!("wrong req arguments"));
                }

                let key: String = chunk[1].to_string();

                match get(req_id, key).await {
                    Ok(v) => {
                        writer.write_all(format!("{}\n", v).as_bytes()).await?;
                    }
                    Err(e) => {
                        eprintln!("GET error: {:?}", e);
                        writer.write_all(b"NULL\n").await?;
                    }
                }
            }
            "SET" => {
                if chunk.len() != 3 {
                    writer.write_all(b"ERR\n").await?;
                    continue;
                }

                let key = chunk[1].to_string();
                let value = chunk[2].to_string();

                let aof_entry = Aof::new(&key,&value);

                tokio::spawn(async move {
                    let _ = commit(&aof_entry).await;
                });

                set(req_id, key, value).await?;

                writer.write_all(b"OK\n").await?;
            }

            _ => {
                writer.write_all(b"UNKNOWN\n").await?;
            }
        }
    }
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
