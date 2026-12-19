mod kafka;
mod rabbitmq;

use axum::{
    extract::State,
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use kafka::KafkaService;
use prometheus::{Encoder, IntCounterVec, Opts, Registry, TextEncoder};
use rabbitmq::RabbitService;
use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use std::{env, sync::Arc, time::Duration};
use tower_http::cors::{Any, CorsLayer};
use tracing::{error, info, warn};

struct AppState {
    rdb: ConnectionManager,
    kafka: Option<KafkaService>,
    rabbit: Option<RabbitService>,
    registry: Registry,
    events_published: IntCounterVec,
    kafka_redis_key: String,
    rabbit_redis_key: String,
}

#[derive(Deserialize)]
struct PublishRequest {
    message: String,
    #[serde(default = "default_broker")]
    broker: String,
}

fn default_broker() -> String {
    "both".into()
}

#[derive(Serialize)]
struct PublishResponse {
    status: String,
    message: String,
    broker: String,
}

#[derive(Serialize)]
struct DataResponse {
    host: String,
    recent_messages: Vec<String>,
    rabbit_messages: Vec<String>,
}

#[derive(Serialize)]
struct HealthResponse {
    status: String,
    host: String,
}

fn hostname() -> String {
    env::var("HOSTNAME").unwrap_or_else(|_| "rust-backend".into())
}

async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok".into(),
        host: hostname(),
    })
}

async fn publish_event(
    State(state): State<Arc<AppState>>,
    Json(req): Json<PublishRequest>,
) -> Result<Json<PublishResponse>, (StatusCode, String)> {
    if req.message.trim().is_empty() {
        return Err((StatusCode::BAD_REQUEST, "'message' is required".into()));
    }

    let mut errors = Vec::new();

    if req.broker == "kafka" || req.broker == "both" {
        match &state.kafka {
            Some(k) => {
                if let Err(e) = k.publish(&req.message).await {
                    error!("{e}");
                    errors.push(e);
                } else {
                    state.events_published.with_label_values(&["kafka"]).inc();
                }
            }
            None => errors.push("Kafka service unavailable".into()),
        }
    }

    if req.broker == "rabbitmq" || req.broker == "both" {
        match &state.rabbit {
            Some(r) => {
                if let Err(e) = r.publish(&req.message).await {
                    error!("{e}");
                    errors.push(e);
                } else {
                    state.events_published.with_label_values(&["rabbitmq"]).inc();
                }
            }
            None => errors.push("RabbitMQ service unavailable".into()),
        }
    }

    if !errors.is_empty() {
        return Err((StatusCode::BAD_GATEWAY, errors.join("; ")));
    }

    Ok(Json(PublishResponse {
        status: "published".into(),
        message: req.message,
        broker: req.broker,
    }))
}

async fn get_data(State(state): State<Arc<AppState>>) -> Json<DataResponse> {
    let mut rdb = state.rdb.clone();

    let recent_messages: Vec<String> = rdb
        .lrange(&state.kafka_redis_key, 0, 9)
        .await
        .unwrap_or_default();

    let rabbit_messages: Vec<String> = rdb
        .lrange(&state.rabbit_redis_key, 0, 9)
        .await
        .unwrap_or_default();

    Json(DataResponse {
        host: hostname(),
        recent_messages,
        rabbit_messages,
    })
}

async fn metrics(State(state): State<Arc<AppState>>) -> String {
    let encoder = TextEncoder::new();
    let metric_families = state.registry.gather();
    let mut buffer = Vec::new();
    encoder.encode(&metric_families, &mut buffer).unwrap_or_default();
    String::from_utf8(buffer).unwrap_or_default()
}

async fn connect_rabbit_with_retry(
    rdb: ConnectionManager,
    consumed_counter: IntCounterVec,
    attempts: usize,
) -> Option<RabbitService> {
    for attempt in 1..=attempts {
        match RabbitService::connect(rdb.clone(), consumed_counter.clone()).await {
            Ok(svc) => {
                svc.spawn_consumer();
                return Some(svc);
            }
            Err(e) => {
                warn!("RabbitMQ not ready (attempt {attempt}/{attempts}): {e}");
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        }
    }
    warn!("Proceeding without RabbitMQ after {attempts} attempts");
    None
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let redis_addr = env::var("REDIS_ADDR")
        .unwrap_or_else(|_| "redis-service.messaging.svc.cluster.local:6379".into());
    let redis_url = format!("redis://{redis_addr}");

    let redis_client =
        redis::Client::open(redis_url).expect("Invalid REDIS_ADDR configuration");
    let rdb = ConnectionManager::new(redis_client)
        .await
        .expect("Failed to connect to Redis");

    let registry = Registry::new();
    let events_published = IntCounterVec::new(
        Opts::new("events_published_total", "Total events published"),
        &["broker"],
    )
    .unwrap();
    let events_consumed = IntCounterVec::new(
        Opts::new("events_consumed_total", "Total events consumed"),
        &["broker"],
    )
    .unwrap();
    registry.register(Box::new(events_published.clone())).unwrap();
    registry.register(Box::new(events_consumed.clone())).unwrap();

    let kafka = match KafkaService::new(rdb.clone(), events_consumed.clone()) {
        Ok(svc) => {
            svc.spawn_consumer();
            Some(svc)
        }
        Err(e) => {
            warn!("Kafka initialization failed: {e}");
            None
        }
    };

    let rabbit = connect_rabbit_with_retry(rdb.clone(), events_consumed, 10).await;

    let state = Arc::new(AppState {
        rdb,
        kafka,
        rabbit,
        registry,
        events_published,
        kafka_redis_key: env::var("REDIS_KAFKA_KEY")
            .unwrap_or_else(|_| "rust_recent_messages".into()),
        rabbit_redis_key: env::var("REDIS_RABBIT_KEY")
            .unwrap_or_else(|_| "rust_rabbit_messages".into()),
    });

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/api/publish", post(publish_event))
        .route("/api/data", get(get_data))
        .route("/metrics", get(metrics))
        .layer(cors)
        .with_state(state);

    let port = env::var("PORT").unwrap_or_else(|_| "8080".into());
    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{port}"))
        .await
        .expect("Failed to bind port");

    info!("Rust backend listening on :{port}");
    axum::serve(listener, app).await.unwrap();
}