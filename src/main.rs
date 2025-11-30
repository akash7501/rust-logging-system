mod k_watcher;
mod log_consumer;
mod log_path;
mod tree_manager;
mod btree_node;
mod search;

use axum::{Router, routing::get};
use crate::search::search;
use tokio::net::TcpListener;


#[tokio::main]
async fn main() {

        println!("Starting Kubernetes Log Agent...");
    tokio::(async {
        println!("Connecting to K8s API watcher...");
        if let Err(e) = k_watcher::start().await {
            eprintln!("Watcher failed: {}", e);
        }
    });
    
    let app = Router::new().route("/search", get(search));
    let addr = "0.0.0.0:8080";
    let listener = TcpListener::bind(addr)
        .await
        .expect("Failed to bind TCP");

    println!("HTTP API running at {}", addr);
    axum::serve(listener, app)
        .await
        .expect("server error");
}

