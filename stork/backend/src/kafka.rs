use prometheus::IntCounterVec;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use std::env;
use std::time::Duration;
use tracing::{error, info};

#[derive(Clone)]
pub struct KafkaService {
    producer: FutureProducer,
    topic: String,
    brokers: String,
    group_id: String,
    redis_key: String,
    rdb: ConnectionManager,
    events_consumed: IntCounterVec,
}

impl KafkaService {
    pub fn new(rdb: ConnectionManager, events_consumed: IntCounterVec) -> Result<Self, String> {
        let brokers = env::var("KAFKA_BROKERS")
            .unwrap_or_else(|_| "my-cluster-kafka-bootstrap.messaging.svc.cluster.local:9092".into());
        let topic = env::var("KAFKA_TOPIC").unwrap_or_else(|_| "events-topic".into());
        let group_id = env::var("KAFKA_GROUP_ID")
            .unwrap_or_else(|_| "rust-backend-consumer-group".into());
        let redis_key =
            env::var("REDIS_KAFKA_KEY").unwrap_or_else(|_| "rust_recent_messages".into());

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("message.timeout.ms", "5000")
            .create()
            .map_err(|e| format!("Failed to create Kafka producer: {e}"))?;

        Ok(Self {
            producer,
            topic,
            brokers,
            group_id,
            redis_key,
            rdb,
            events_consumed,
        })
    }

    pub async fn publish(&self, payload: &str) -> Result<(), String> {
        let record = FutureRecord::to(&self.topic)
            .payload(payload)
            .key("rust-event");

        self.producer
            .send(record, Duration::from_secs(5))
            .await
            .map_err(|(e, _)| format!("Kafka publish failed: {e}"))?;

        Ok(())
    }

    pub fn spawn_consumer(&self) {
        let brokers = self.brokers.clone();
        let topic = self.topic.clone();
        let group_id = self.group_id.clone();
        let redis_key = self.redis_key.clone();
        let mut rdb = self.rdb.clone();
        let counter = self.events_consumed.clone();

        tokio::spawn(async move {
            let consumer: StreamConsumer = match ClientConfig::new()
                .set("group.id", &group_id)
                .set("bootstrap.servers", &brokers)
                .set("auto.offset.reset", "earliest")
                .set("enable.auto.commit", "true")
                .create()
            {
                Ok(c) => c,
                Err(e) => {
                    error!("Failed to initialize Kafka consumer: {e}");
                    return;
                }
            };

            if let Err(e) = consumer.subscribe(&[&topic]) {
                error!("Failed to subscribe to Kafka topic '{topic}': {e}");
                return;
            }

            info!("Connected to Kafka consumer on topic '{topic}' (group: {group_id})");

            loop {
                match consumer.recv().await {
                    Ok(msg) => {
                        if let Some(Ok(text)) = msg.payload_view::<str>() {
                            info!("[Kafka Consumer] Received: {text}");
                            counter.with_label_values(&["kafka"]).inc();

                            let res: redis::RedisResult<()> = async {
                                let _: () = rdb.lpush(&redis_key, text).await?;
                                let _: () = rdb.ltrim(&redis_key, 0, 9).await?;
                                Ok(())
                            }
                            .await;

                            if let Err(e) = res {
                                error!("Redis push error ({redis_key}): {e}");
                            }
                        }
                    }
                    Err(e) => {
                        error!("Kafka consumer read error: {e}");
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                }
            }
        });
    }
}