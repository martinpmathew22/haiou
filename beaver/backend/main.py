import asyncio
from contextlib import asynccontextmanager
import logging
import os
import socket
from fastapi import FastAPI, HTTPException  # pyright: ignore[reportMissingImports]
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import make_asgi_app
from pydantic import BaseModel
import redis.asyncio as redis

from kafka_client import KafkaService
from rabbitmq_client import RabbitService

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("backend")

REDIS_ADDR = os.getenv("REDIS_ADDR", "redis-service.messaging.svc.cluster.local:6379")
redis_host, redis_port = REDIS_ADDR.split(":")
rdb = redis.Redis(host=redis_host, port=int(redis_port), decode_responses=True)

kafka_svc = KafkaService(rdb)
rabbit_svc = RabbitService(rdb)


async def connect_with_retry(name: str, coro_fn, retries: int = 10, delay: float = 3.0) -> None:
    for attempt in range(1, retries + 1):
        try:
            await coro_fn()
            return
        except Exception as exc:
            logger.warning("%s not ready (attempt %d/%d): %s", name, attempt, retries, exc)
            await asyncio.sleep(delay)
    logger.error("Proceeding without %s after %d attempts", name, retries)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await connect_with_retry("Kafka", kafka_svc.start)
    await connect_with_retry("RabbitMQ", rabbit_svc.start)
    yield
    await kafka_svc.stop()
    await rabbit_svc.stop()
    await rdb.aclose()


app = FastAPI(title="Messaging Microservice", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Expose Prometheus metrics at /metrics
app.mount("/metrics", make_asgi_app())


class PublishRequest(BaseModel):
    message: str
    broker: str = "both"  # "kafka", "rabbitmq", or "both"


@app.get("/healthz")
async def healthz():
    return {"status": "ok", "host": socket.gethostname()}


@app.post("/api/publish")
async def publish_event(req: PublishRequest):
    errors = []
    if req.broker in ("kafka", "both"):
        try:
            await kafka_svc.publish(req.message)
        except Exception as exc:
            logger.error("Kafka publish error: %s", exc)
            errors.append(f"kafka: {exc}")

    if req.broker in ("rabbitmq", "both"):
        try:
            await rabbit_svc.publish(req.message)
        except Exception as exc:
            logger.error("RabbitMQ publish error: %s", exc)
            errors.append(f"rabbitmq: {exc}")

    if errors:
        raise HTTPException(status_code=502, detail="; ".join(errors))

    return {"status": "published", "message": req.message, "broker": req.broker}


@app.get("/api/data")
async def get_data():
    recent_msgs = await rdb.lrange("recent_messages", 0, 9)
    rabbit_msgs = await rdb.lrange("rabbit_messages", 0, 9)
    return {
        "host": socket.gethostname(),
        "recent_messages": recent_msgs,
        "rabbit_messages": rabbit_msgs,
    }