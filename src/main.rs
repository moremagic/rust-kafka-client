use rust_kafka_client::*;
use tokio::sync::watch;

#[tokio::main]
async fn main() {
    println!("Hello, Rust Consumer!");

    let kafka_broker = std::env::var("KAFKA_BROKER").unwrap_or_else(|_| "localhost:9094".to_string());
    let kafka_topic = std::env::var("KAFKA_TOPIC").unwrap_or_else(|_| "my-topic".to_string());
    let kafka_group_id = std::env::var("KAFKA_GROUP_ID").unwrap_or_else(|_| "debug-group".to_string());

    println!("KAFKA_BROKER  is: {}", kafka_broker);
    println!("KAFKA_TOPIC  is: {}", kafka_topic);
    println!("KAFKA_GROUP_ID  is: {}", kafka_group_id);

    exec_producer(&kafka_broker, &kafka_topic).await;

    let mut handles = Vec::new();
    let (shutdown_tx, _) = watch::channel(false);
    for i in 0..10 {
        let broker = kafka_broker.clone();
        let topic = kafka_topic.clone();
        let group = kafka_group_id.clone();
        let shutdown = shutdown_tx.subscribe();

        let handle = tokio::spawn(async move {
            exec_consumer(&i.to_string(), &broker, &topic, &group, shutdown).await;
        });
        handles.push(handle);
        println!("Consumer {} is running... ", i);
    }

    tokio::signal::ctrl_c().await.unwrap(); // Ctrl+C待ち
    println!("Shutdown requested");
    shutdown_tx.send(true).unwrap(); // 全Consumerへ停止通知

    // 全Consumer終了待ち
    for handle in handles {
        handle.await.unwrap();
    }

    println!("All consumers stopped");
}
