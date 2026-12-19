use futures_util::StreamExt;
use lapin::{
    options::{BasicAckOptions, BasicConsumeOptions, BasicPublishOptions, QueueDeclareOptions},
    types::FieldTable,
    BasicProperties, Channel, Connection, ConnectionProperties,
};
use prometheus::IntCounterVec;
use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use std::env;
use tracing::{error, info};

#[derive(Clone)]
pub struct RabbitService {
    channel: Channel,
    queue_name: String,
    redis_key: String,
    rdb: ConnectionManager,
    events_consumed: IntCounterVec,
}

impl RabbitService {
    pub async fn connect(
        rdb: ConnectionManager,
        events_consumed: IntCounterVec,
    ) -> Result<Self, String> {
        let url = env::var("RABBITMQ_URL").unwrap_or_else(|_| {
            "amqp://guest:guest@rabbitmq-service.messaging.svc.cluster.local:5672/".into()
        });
        let queue_name =
            env::var("RABBITMQ_QUEUE").unwrap_or_else(|_| "rust_events_queue".into());
        let redis_key =
            env::var("REDIS_RABBIT_KEY").unwrap_or_else(|_| "rust_rabbit_messages".into());

        let conn = Connection::connect(&url, ConnectionProperties::default())
            .await
            .map_err(|e| format!("RabbitMQ connect error: {e}"))?;

        let channel = conn
            .create_channel()
            .await
            .map_err(|e| format!("RabbitMQ channel error: {e}"))?;

        channel
            .queue_declare(
                &queue_name,
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(|e| format!("RabbitMQ queue declare error: {e}"))?;

        info!("Connected to RabbitMQ queue '{queue_name}'");

        Ok(Self {
            channel,
            queue_name,
            redis_key,
            rdb,
            events_consumed,
        })
    }

    pub async fn publish(&self, payload: &str) -> Result<(), String> {
        self.channel
            .basic_publish(
                "",
                &self.queue_name,
                BasicPublishOptions::default(),
                payload.as_bytes(),
                BasicProperties::default()
                    .with_delivery_mode(2) // persistent
                    .with_content_type("text/plain".into()),
            )
            .await
            .map_err(|e| format!("RabbitMQ publish error: {e}"))?
            .await
            .map_err(|e| format!("RabbitMQ publish confirm error: {e}"))?;

        Ok(())
    }

    pub fn spawn_consumer(&self) {
        let channel = self.channel.clone();
        let queue_name = self.queue_name.clone();
        let redis_key = self.redis_key.clone();
        let mut rdb = self.rdb.clone();
        let counter = self.events_consumed.clone();

        tokio::spawn(async move {
            let mut consumer = match channel
                .basic_consume(
                    &queue_name,
                    "rust-consumer",
                    BasicConsumeOptions::default(),
                    FieldTable::default(),
                )
                .await
            {
                Ok(c) => c,
                Err(e) => {
                    error!("Failed to start RabbitMQ consumer: {e}");
                    return;
                }
            };

            while let Some(delivery) = consumer.next().await {
                match delivery {
                    Ok(deliv) => {
                        let text = String::from_utf8_lossy(&deliv.data).to_string();
                        info!("[RabbitMQ Consumer] Received: {text}");
                        counter.with_label_values(&["rabbitmq"]).inc();

                        let res: redis::RedisResult<()> = async {
                            let _: () = rdb.lpush(&redis_key, &text).await?;
                            let _: () = rdb.ltrim(&redis_key, 0, 9).await?;
                            Ok(())
                        }
                        .await;

                        if let Err(e) = res {
                            error!("Redis push error ({redis_key}): {e}");
                        }

                        if let Err(e) = deliv.ack(BasicAckOptions::default()).await {
                            error!("RabbitMQ ack error: {e}");
                        }
                    }
                    Err(e) => error!("RabbitMQ delivery error: {e}"),
                }
            }
        });
    }
}