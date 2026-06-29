use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::ClientConfig;
use rdkafka::message::Message;

#[tokio::main]
async fn main() {
    println!("Hello, Rust Consumer!");

    let kafka_broker = std::env::var("KAFKA_BROKER").unwrap_or_else(|_| "localhost:9094".to_string());
    let kafka_topic = std::env::var("KAFKA_TOPIC").unwrap_or_else(|_| "my-topic".to_string());
    let kafka_group_id = std::env::var("KAFKA_GROUP_ID").unwrap_or_else(|_| "debug-group".to_string());

    println!("KAFKA_BROKER  is: {}", kafka_broker);
    println!("KAFKA_TOPIC  is: {}", kafka_topic);
    println!("KAFKA_GROUP_ID  is: {}", kafka_group_id);

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &kafka_broker)
        .set("group.id", &kafka_group_id)
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("Consumer creation failed");

    consumer.subscribe(&[&kafka_topic]).unwrap();

    loop {
        match consumer.recv().await {
            Ok(m) => {
                let payload = m.payload().map(|b| std::str::from_utf8(b).unwrap_or(""));
                println!("key: {:?}, payload: {:?}", m.key(), payload);
                test(payload.unwrap_or(""));
            }
            Err(e) => eprintln!("Error: {}", e),
        }
    }
}

fn test(payload: &str) {
    println!("consume process : {}", payload);
}