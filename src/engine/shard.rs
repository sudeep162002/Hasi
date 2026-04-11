use crate::engine::worker::worker;
use anyhow::{Context, Result, anyhow};
use std::sync::OnceLock;
use tokio::sync::{mpsc, oneshot};
use crate::aof::aof::{commit, Aof, replay};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

#[derive(Debug)]
pub enum Command {
    Get(String),
    Put(String, String),
}

#[derive(Debug)]
pub enum Response {
    Value(Option<String>),
    Ok,
}

#[derive(Debug)]
pub struct Request {
    pub cmd: Command,
    pub resp: oneshot::Sender<Response>,
}

static SHARDS: OnceLock<Vec<mpsc::Sender<Request>>> = OnceLock::new();

fn hash_string(s: &String) -> u64 {
    let mut hasher = DefaultHasher::new();
    s.hash(&mut hasher);
    hasher.finish()
}

pub async fn get(id: usize, key: String) -> Result<String> {
    let (rtx, rrx) = oneshot::channel();

    let key_hash = hash_string(&key);

    let req = Request {
        cmd: Command::Get(key),
        resp: rtx,
    };

    let shards = SHARDS
        .get()
        .ok_or_else(|| anyhow!("engine not initialized"))?;


    let shard = (key_hash % shards.len() as u64) as usize;

    shards[shard].send(req).await?;

    match rrx.await.context("waiting for response")? {
        Response::Value(Some(v)) => Ok(v),
        Response::Value(None) => Err(anyhow!("key not found")),
        _ => Err(anyhow!("unexpected response")),
    }
}

pub async fn set(id: usize, key: String, value: String) -> Result<()> {
    let (rtx, rrx) = oneshot::channel();

    let key_hash = hash_string(&key);

    let req = Request {
        cmd: Command::Put(key, value),
        resp: rtx,
    };

    let shards = SHARDS
        .get()
        .ok_or_else(|| anyhow!("engine not initialized"))?;

    let shard = (key_hash % shards.len() as u64) as usize;

    shards[shard].send(req).await?;

    match rrx.await? {
        Response::Ok => Ok(()),
        _ => Err(anyhow!("unexpected response")),
    }
}

pub async fn init() -> Result<()> {
    let shard_count = 64;

    let mut shards = Vec::with_capacity(shard_count);

    for _ in 0..shard_count {
        let (tx, rx) = mpsc::channel::<Request>(10000);

        tokio::spawn(worker(rx));

        shards.push(tx);
    }

    SHARDS
        .set(shards)
        .map_err(|_| anyhow!("shards already initialized"))?;


    println!("Starting AOF replay");
    replay().await?;
    println!("Completed AOF replay");

    Ok(())
}
