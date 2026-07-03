use std::time::Duration;
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::Message;
use tokio::sync::watch;


pub async fn exec_producer(kafka_broker: &str, kafka_topic: &str){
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

pub async fn exec_consumer(number: &str, kafka_broker: &str, kafka_topic: &str, kafka_group_id: &str, mut shutdown: watch::Receiver<bool>) {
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

pub fn consume_process(payload: &str) -> String {
    format!("processing [{}]", payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consumer_prossesing_test() {
        assert_eq!(consume_process("message"), "processing [message]");
    }
}