import logging
import os
import aio_pika
from aio_pika.abc import AbstractIncomingMessage
from prometheus_client import Counter
import redis.asyncio as redis

logger = logging.getLogger("rabbitmq-client")

RABBIT_PUBLISHED = Counter("rabbit_published_total", "RabbitMQ messages published")
RABBIT_CONSUMED = Counter("rabbit_consumed_total", "RabbitMQ messages consumed")


class RabbitService:
    def __init__(self, rdb: redis.Redis):
        self.url = os.getenv(
            "RABBITMQ_URL",
            "amqp://guest:guest@rabbitmq-service.messaging.svc.cluster.local:5672/",
        )
        self.queue_name = os.getenv("RABBITMQ_QUEUE", "events_queue")
        self.rdb = rdb
        self.connection: aio_pika.abc.AbstractRobustConnection | None = None
        self.channel: aio_pika.abc.AbstractChannel | None = None
        self.queue: aio_pika.abc.AbstractQueue | None = None

    async def start(self) -> None:
        self.connection = await aio_pika.connect_robust(self.url)
        self.channel = await self.connection.channel()
        self.queue = await self.channel.declare_queue(self.queue_name, durable=True)
        await self.queue.consume(self._on_message)
        logger.info("Connected to RabbitMQ queue '%s'", self.queue_name)

    async def publish(self, message: str) -> None:
        if not self.channel:
            raise RuntimeError("RabbitMQ channel not initialized")
        await self.channel.default_exchange.publish(
            aio_pika.Message(
                body=message.encode("utf-8"),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key=self.queue_name,
        )
        RABBIT_PUBLISHED.inc()

    async def _on_message(self, message: AbstractIncomingMessage) -> None:
        async with message.process():
            payload = message.body.decode("utf-8")
            logger.info("[RabbitMQ Consumer] Received: %s", payload)
            RABBIT_CONSUMED.inc()
            await self.rdb.lpush("rabbit_messages", payload)
            await self.rdb.ltrim("rabbit_messages", 0, 9)

    async def stop(self) -> None:
        if self.connection:
            await self.connection.close()