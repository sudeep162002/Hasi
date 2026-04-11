use tokio::fs::OpenOptions;
use crate::engine::{get, init, set};
use tokio::io::AsyncWriteExt;
use std::time::{UNIX_EPOCH, SystemTime};
use tokio::fs::read_to_string;
use anyhow::Result;

use anyhow::Ok;

#[derive(Debug)]
pub struct Aof {
    pub timestamp: u64,
    pub key: String,
    pub value: String,
}

impl Aof {
    pub fn new(key: &String,value: &String) -> Self {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        Self { timestamp,
               key: key.clone(),
               value: value.clone() }
    }
}


pub async fn commit(aof: &Aof) -> Result<()> {

    let mut file = OpenOptions::new()
        .append(true)
        .create(true)
        .open("00001.aof")
        .await?;

    file.write_all(aof.key.as_bytes()).await?;
    file.write_all(b"-").await?;
    file.write_all(aof.value.as_bytes()).await?;
    file.write_all(b"\n").await?;

    file.flush().await?;

    Ok(())
}


pub async fn replay() -> Result<()> {

    let content = read_to_string("00001.aof").await?;
    for line in content.lines().rev() {
        if let Some((key, value)) = line.split_once('-') {

            set(0000000, key.to_string(), value.to_string()).await?;
        } else {
            println!("invalid format");
        }
    }
    Ok(())
}
