import logging
import threading
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from kafka import KafkaProducer

from app.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC
from app.schemas import FinancialEvent

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("financial-producer")

_kafka_producer: KafkaProducer | None = None
_producer_lock = threading.Lock()
_metrics = {"published": 0, "publish_errors": 0}


def get_producer() -> KafkaProducer:
    global _kafka_producer
    if _kafka_producer is not None:
        return _kafka_producer

    with _producer_lock:
        if _kafka_producer is not None:
            return _kafka_producer
        try:
            _kafka_producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                acks="all",
                retries=10,
                max_in_flight_requests_per_connection=1,
                linger_ms=5,
                request_timeout_ms=30000,
                max_block_ms=10000,
                api_version_auto_timeout_ms=5000,
            )
            logger.info(
                "Kafka producer connected bootstrap=%s topic=%s acks=all",
                KAFKA_BOOTSTRAP_SERVERS,
                KAFKA_TOPIC,
            )
            return _kafka_producer
        except Exception as exc:
            logger.warning("Kafka is not ready yet: %s", exc)
            raise


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    global _kafka_producer
    if _kafka_producer is not None:
        _kafka_producer.flush(timeout=10)
        _kafka_producer.close(timeout=10)
        _kafka_producer = None


app = FastAPI(
    title="Distributed Financial Event Producer",
    version="1.0.0",
    description="Publishes validated financial events to Apache Kafka.",
    lifespan=lifespan,
)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/ready")
def ready() -> dict[str, str]:
    try:
        get_producer()
        return {"status": "ready", "topic": KAFKA_TOPIC}
    except Exception:
        raise HTTPException(status_code=503, detail="Kafka is not ready")


@app.get("/metrics")
def metrics() -> dict[str, Any]:
    return dict(_metrics)


@app.post("/events", status_code=202)
def publish_event(event: FinancialEvent) -> dict[str, Any]:
    try:
        producer = get_producer()
        payload = event.model_dump_json().encode("utf-8")
        metadata = producer.send(
            KAFKA_TOPIC,
            key=event.account_id.encode("utf-8"),
            value=payload,
        ).get(timeout=35)
        _metrics["published"] += 1
        logger.info(
            "PUBLISHED event_id=%s account_id=%s partition=%s offset=%s",
            event.event_id,
            event.account_id,
            metadata.partition,
            metadata.offset,
        )
        return {
            "status": "accepted",
            "event_id": event.event_id,
            "topic": metadata.topic,
            "partition": metadata.partition,
            "offset": metadata.offset,
            "key": event.account_id,
        }
    except Exception as exc:
        _metrics["publish_errors"] += 1
        logger.exception("PUBLISH_FAILED event_id=%s", event.event_id)
        raise HTTPException(status_code=503, detail=f"Kafka publish failed: {exc}") from exc


@app.post("/events/batch", status_code=202)
def publish_batch(events: list[FinancialEvent]) -> dict[str, Any]:
    if not events:
        raise HTTPException(status_code=400, detail="events list must not be empty")
    if len(events) > 500:
        raise HTTPException(status_code=400, detail="maximum batch size is 500")
    results = []
    for event in events:
        results.append(publish_event(event))
    return {"count": len(results), "results": results}
