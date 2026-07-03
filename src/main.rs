use std::time::Duration;
use rdkafka::ClientConfig;
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::consumer::{Consumer, StreamConsumer};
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

async fn exec_producer(kafka_broker: &str, kafka_topic: &str){
    // 1. Create producer configuration
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", kafka_broker)
        .set("message.timeout.ms", "5000")
        .create()
        .expect("Producer creation error");

    // 2. Define topic and message payload
    let payload = "Hello rdkafka in Rust!";
    let key = "";

    // 3. Send message asynchronously
    for i in 0..5000 {
        let delivery_status = producer
            .send(
                FutureRecord::to(kafka_topic)
                    .payload(&format!("{}-{}", payload, i))
                    .key(key),
                Duration::ZERO,
            )
            .await;

        // 4. Handle delivery result
        match delivery_status {
            Ok(delivery) =>{
                println!("Message delivered to partition {:?}, offset {:?}", delivery.partition, delivery.offset)
            },
            Err((e, _)) => println!("Error delivering message: {:?}", e),
        }
    }
}

async fn exec_consumer(number: &str, kafka_broker: &str, kafka_topic: &str, kafka_group_id: &str, mut shutdown: watch::Receiver<bool>) {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", kafka_broker)
        .set("group.id", kafka_group_id)
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("Consumer creation failed");

    consumer.subscribe(&[kafka_topic]).unwrap();

    loop {
        tokio::select! {
            result = consumer.recv() => {
                match result {
                    Ok(m) => {
                        let payload = m.payload().map(|b| std::str::from_utf8(b).unwrap_or(""));
                        let key = m.key().map(|b| std::str::from_utf8(b).unwrap_or(""));
                        println!("consumer: {:?} key: {:?}, payload: {:?}", number, key, payload);
                        consume_process(payload.unwrap_or(""));
                    }
                    Err(e) => {
                        eprintln!("Error: {}", e);
                        break;
                    }
                }
            }

            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    println!("Shutdown requested");
                    break;
                }
            }
        }
    }
    println!("Consumer {} stopped", number);
}

fn consume_process(payload: &str) -> String {
    format!("processing [{}]", payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consumer_prossesing_test(){
        assert_eq!(consume_process("message"), "processing [message]");
    }
}