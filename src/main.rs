use kvstore::engine::init;
use kvstore::network::tcp::start_tcp_server;

#[tokio::main]
async fn main() {
    init().await.unwrap();
    if let Err(e) = start_tcp_server("127.0.0.1:6379").await {
        println!("Error while starting tcp server {}", e);
    };
    println!("engine started");
}
