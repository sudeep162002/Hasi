use anyhow::Result;
use kvstore::engine::{get, init, set};
use std::time::Instant;

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    init()?;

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
