#[cfg(test)]
mod integration_tests {
    use rust_kafka_client::exec_consumer;
    use rdkafka::consumer::{Consumer, StreamConsumer};
    use rdkafka::producer::{FutureProducer, FutureRecord};
    use rdkafka::{ClientConfig, Offset, TopicPartitionList};
    use std::time::Duration;
    use testcontainers::runners::AsyncRunner;
    use testcontainers_modules::kafka::apache;
    use tokio::sync::watch;

    async fn create_producer(broker: &str) -> FutureProducer {
        ClientConfig::new()
            .set("bootstrap.servers", broker)
            .create()
            .expect("Producer creation failed")
    }

    #[tokio::test]
    async fn test_exec_consumer_receives_message() {
        let kafka_node = apache::Kafka::default().start().await.unwrap();
        let port = kafka_node.get_host_port_ipv4(9092).await.unwrap();
        let broker = format!("127.0.0.1:{}", port);
        let topic = "test-topic";
        let group_id = "test-group";

        let producer = create_producer(&broker).await;
        producer.send(
            FutureRecord::to(topic).payload("hello").key("key1"),
            Duration::from_secs(3),
        ).await.unwrap();

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let broker_clone = broker.clone();
        tokio::spawn(async move {
            exec_consumer("0", &broker_clone, topic, group_id, shutdown_rx).await;
        });

        // オフセットが進むまで待機
        let check_consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &broker)
            .set("group.id", group_id)
            .create().unwrap();

        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let mut tpl = TopicPartitionList::new();
                tpl.add_partition(topic, 0);
                let offset = check_consumer
                    .committed_offsets(tpl, Duration::from_millis(500))
                    .ok()
                    .and_then(|offsets| offsets.find_partition(topic, 0).map(|p| p.offset()));

                if offset == Some(Offset::Offset(1)) { break; }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }).await.expect("Timed out");

        shutdown_tx.send(true).unwrap();
    }
}