use kvstore::engine::init;

#[tokio::main]
async fn main() {
    init().unwrap();

    println!("engine started");
}
