use anyhow::{Context, Result, anyhow};
use num_cpus;
use std::any;
use std::collections::HashMap;
use std::sync::OnceLock;
use std::sync::RwLock;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;
use tokio::sync::{mpsc, oneshot};

#[derive(Debug)]
enum Command {
    Get(String),
    Put(String, String),
}

#[derive(Debug)]
enum Response {
    Value(Option<String>),
    Ok,
}

#[derive(Debug)]
struct Request {
    cmd: Command,
    resp: oneshot::Sender<Response>,
}

static SHARDS: OnceLock<Vec<mpsc::Sender<Request>>> = OnceLock::new();

async fn get(id: usize, key: String) -> Result<String> {
    let (rtx, rrx) = oneshot::channel();

    let req = Request {
        cmd: Command::Get(key),
        resp: rtx,
    };

    let shard_key = id % 64;

    let shards = SHARDS
        .get()
        .ok_or_else(|| anyhow!("shards not initialized"))?;

    let tx = shards
        .get(shard_key)
        .ok_or_else(|| anyhow!("not able to fetch the index tx"))?;

    tx.send(req)
        .await
        .map_err(|e| anyhow!("value of error while submiting the request is {}", e))?;

    match rrx.await.context("waiting for response of get request")? {
        Response::Value(Some(v)) => Ok(v),
        Response::Value(None) => Err(anyhow!("value for key not found")),
        _ => Err(anyhow!("unexpected response for get")),
    }
}

async fn set(id: usize, key: String, value: String) -> Result<()> {
    let (rtx, rrx) = oneshot::channel();

    let shard_key = id % 64;

    let shards = SHARDS
        .get()
        .ok_or_else(|| anyhow!("shards not initialized"))?;

    let tx = shards
        .get(shard_key)
        .ok_or_else(|| anyhow!("not able to fetch the channel index tx"))?;

    let req = Request {
        cmd: Command::Put(key, value),
        resp: rtx,
    };

    tx.send(req)
        .await
        .map_err(|e| anyhow!("value of error while submiting the request is {}", e))?;

    match rrx.await.context("waiting for response of set request") {
        Ok(Response::Ok) => Ok(()),
        _ => Err(anyhow!("unexpected response for set")),
    }
}

async fn worker(channel: &mut mpsc::Receiver<Request>) {
    let mut store: HashMap<String, String> = HashMap::new();

    while let Some(req) = channel.recv().await {
        match req.cmd {
            Command::Get(key) => {
                let val = store.get(&key).cloned();
                let _ = req.resp.send(Response::Value(val));
            }
            Command::Put(key, value) => {
                store.insert(key, value);
                let _ = req.resp.send(Response::Ok);
            }
        }
    }
}

fn init() -> Result<()> {
    let shard_count = 64;

    // initialize shard workers
    let mut shards = Vec::new();

    for _ in 0..shard_count {
        let (tx, mut rx) = mpsc::channel::<Request>(10000);

        tokio::spawn(async move {
            worker(&mut rx).await;
        });

        shards.push(tx);
    }

    SHARDS
        .set(shards)
        .map_err(|_| anyhow!("failed to initialize shards"))?;

    Ok(())
}

// #[tokio::main]
// async fn main() -> Result<()> {
//     let mut shards = Vec::new();
//
//     // create workers
//     for _ in 0..10 {
//         let (tx, mut rx) = mpsc::channel::<Request>(1000);
//
//         tokio::spawn(async move {
//             worker(&mut rx).await;
//         });
//
//         shards.push(tx);
//     }
//
//     // initialize global shard table
//     SHARDS
//         .set(shards)
//         .map_err(|_| anyhow!("failed to initialize shards"))?;
//
//     // sample operations
//     set(1, "name".to_string(), "sudeep".to_string()).await?;
//     set(2, "city".to_string(), "pune".to_string()).await?;
//
//     let name = get(1, "name".to_string()).await?;
//     let city = get(2, "city".to_string()).await?;
//
//     println!("name = {}", name);
//     println!("city = {}", city);
//
//     match get(3, "age".to_string()).await {
//         Ok(v) => println!("age = {}", v),
//         Err(e) => println!("error: {}", e),
//     }
//
//     Ok(())
// }
//

use std::time::Instant;

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    init()?;

    // benchmark parameters
    let workers = 100;
    let ops_per_worker = 10000;

    let start = Instant::now();

    let mut handles = Vec::new();

    for i in 0..workers {
        handles.push(tokio::spawn(async move {
            for j in 0..ops_per_worker {
                let id = i * ops_per_worker + j;

                let key = format!("key-{}", id);
                let val = format!("value-{}", id);

                set(id, key.clone(), val).await.unwrap();
                let _ = get(id, key).await.unwrap();
            }
        }));
    }

    // wait for tasks
    for h in handles {
        h.await.unwrap();
    }

    let duration = start.elapsed();

    let total_ops = workers * ops_per_worker * 2;

    println!("Total ops: {}", total_ops);
    println!("Time: {:?}", duration);
    println!(
        "Throughput: {:.2} ops/sec",
        total_ops as f64 / duration.as_secs_f64()
    );

    Ok(())
}
