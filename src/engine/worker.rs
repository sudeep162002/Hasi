use super::shard::{Command, Request, Response};
use std::collections::HashMap;
use tokio::sync::mpsc;

pub async fn worker(mut channel: mpsc::Receiver<Request>) {
    let mut store: HashMap<String, String> = HashMap::new();

    while let Some(req) = channel.recv().await {
        match req.cmd {
            Command::Get(key) => {
                let val = store.get(&key).cloned();
                let _ = req.resp.send(Response::Value(val));
            }

            Command::Put(key, value) => {
                store.insert(key, value);
                let val = store.get("top").cloned();
                let _ = req.resp.send(Response::Ok);
            }
        }
    }
}
