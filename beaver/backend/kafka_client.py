import asyncio
import logging
import os
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import Counter
import redis.asyncio as redis

logger = logging.getLogger("kafka-client")

EVENTS_PUBLISHED = Counter("events_published_total", "Total events published", ["broker"])
EVENTS_CONSUMED = Counter("events_consumed_total", "Total events consumed", ["broker"])


class KafkaService:
    def __init__(self, rdb: redis.Redis):
        self.brokers = os.getenv(
            "KAFKA_BROKERS",
            "my-cluster-kafka-bootstrap.messaging.svc.cluster.local:9092",
        )
        self.topic = os.getenv("KAFKA_TOPIC", "events-topic")
        self.group_id = os.getenv("KAFKA_GROUP_ID", "backend-consumer-group")
        self.rdb = rdb
        self.producer: AIOKafkaProducer | None = None
        self.consumer: AIOKafkaConsumer | None = None
        self._consumer_task: asyncio.Task | None = None

    async def start(self) -> None:
        self.producer = AIOKafkaProducer(bootstrap_servers=self.brokers)
        await self.producer.start()
        logger.info("Connected to Kafka producer at %s", self.brokers)

        self.consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=self.brokers,
            group_id=self.group_id,
            auto_offset_reset="earliest",
        )
        await self.consumer.start()
        logger.info("Connected to Kafka consumer on topic '%s'", self.topic)
        self._consumer_task = asyncio.create_task(self._consume_loop())

    async def publish(self, message: str) -> None:
        if not self.producer:
            raise RuntimeError("Kafka producer not initialized")
        await self.producer.send_and_wait(self.topic, message.encode("utf-8"))
        EVENTS_PUBLISHED.labels(broker="kafka").inc()

    async def _consume_loop(self) -> None:
        assert self.consumer is not None
        try:
            async for msg in self.consumer:
                payload = msg.value.decode("utf-8")
                logger.info("[Kafka Consumer] Received: %s", payload)
                EVENTS_CONSUMED.labels(broker="kafka").inc()
                await self.rdb.lpush("recent_messages", payload)
                await self.rdb.ltrim("recent_messages", 0, 9)
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            logger.error("Kafka consumer error: %s", exc)

    async def stop(self) -> None:
        if self._consumer_task:
            self._consumer_task.cancel()
        if self.consumer:
            await self.consumer.stop()
        if self.producer:
            await self.producer.stop()