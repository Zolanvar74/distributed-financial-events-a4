import json
import logging
import signal
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from kafka import KafkaConsumer, KafkaProducer
from pydantic import ValidationError

from app.config import (
    APP_ROLE, AUTO_OFFSET_RESET, CONSUMER_GROUP, FRAUD_THRESHOLD, HEALTH_PORT,
    KAFKA_BOOTSTRAP_SERVERS, KAFKA_DLQ_TOPIC, KAFKA_TOPIC, RETRY_ATTEMPTS,
    RETRY_BACKOFF_SECONDS,
)
from app.db import ensure_schema, store_analytics, store_fraud
from app.schemas import FinancialEvent

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("financial-consumer")

STOP = threading.Event()
HEALTH = {"alive": True, "ready": False}
threshold = Decimal(FRAUD_THRESHOLD)


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            status = 200 if HEALTH["alive"] else 503
            body = {"status": "ok" if status == 200 else "stopping"}
        elif self.path == "/ready":
            status = 200 if HEALTH["ready"] else 503
            body = {"status": "ready" if status == 200 else "not-ready"}
        else:
            status = 404
            body = {"error": "not-found"}
        encoded = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def log_message(self, fmt, *args):
        return


def start_health_server():
    server = ThreadingHTTPServer(("0.0.0.0", HEALTH_PORT), HealthHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def on_signal(signum, frame):
    logger.warning("Received signal=%s; graceful shutdown requested", signum)
    STOP.set()


def make_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        group_id=CONSUMER_GROUP,
        enable_auto_commit=False,
        auto_offset_reset=AUTO_OFFSET_RESET,
        max_poll_records=1,
        max_poll_interval_ms=300000,
        session_timeout_ms=10000,
        heartbeat_interval_ms=3000,
        request_timeout_ms=40000,
        api_version_auto_timeout_ms=5000,
    )


def make_dlq_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=1,
        request_timeout_ms=30000,
        api_version_auto_timeout_ms=5000,
    )


def send_to_dlq(producer, message, error: Exception):
    envelope = {
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "consumer_group": CONSUMER_GROUP,
        "consumer_role": APP_ROLE,
        "source_topic": message.topic,
        "source_partition": message.partition,
        "source_offset": message.offset,
        "message_key": (
            message.key.decode("utf-8", errors="replace")
            if message.key is not None else None
        ),
        "raw_value": message.value.decode("utf-8", errors="replace"),
        "error_type": type(error).__name__,
        "error": str(error)[:1000],
    }
    future = producer.send(
        KAFKA_DLQ_TOPIC,
        key=message.key,
        value=json.dumps(envelope, ensure_ascii=False).encode("utf-8"),
    )
    dlq_metadata = future.get(timeout=35)
    logger.error(
        "SENT_TO_DLQ source=%s[%s]@%s dlq=%s[%s]@%s reason=%s",
        message.topic, message.partition, message.offset,
        dlq_metadata.topic, dlq_metadata.partition, dlq_metadata.offset,
        type(error).__name__,
    )


def process_valid_event(event: FinancialEvent, message) -> tuple[bool, str]:
    if APP_ROLE == "analytics":
        inserted = store_analytics(event, message)
        return inserted, "analytics_saved" if inserted else "duplicate_skipped"
    if APP_ROLE == "fraud":
        inserted, suspicious, reason = store_fraud(event, message, threshold)
        if not inserted:
            return False, "duplicate_skipped"
        return True, f"fraud_saved suspicious={suspicious} reason={reason}"
    raise RuntimeError(f"Unsupported APP_ROLE={APP_ROLE!r}")


def handle_message(message, dlq_producer, consumer):
    try:
        event = FinancialEvent.model_validate_json(message.value)
    except (ValidationError, ValueError, UnicodeDecodeError, TypeError) as exc:
        send_to_dlq(dlq_producer, message, exc)
        consumer.commit()
        logger.info(
            "OFFSET_COMMITTED after DLQ partition=%s offset=%s",
            message.partition, message.offset,
        )
        return

    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            _inserted, outcome = process_valid_event(event, message)
            logger.info(
                "PROCESSED role=%s group=%s event_id=%s account_id=%s "
                "partition=%s offset=%s attempt=%s outcome=%s",
                APP_ROLE, CONSUMER_GROUP, event.event_id, event.account_id,
                message.partition, message.offset, attempt, outcome,
            )
            consumer.commit()
            logger.info(
                "OFFSET_COMMITTED group=%s partition=%s offset=%s",
                CONSUMER_GROUP, message.partition, message.offset,
            )
            return
        except Exception as exc:
            logger.exception(
                "PROCESS_ATTEMPT_FAILED event_id=%s attempt=%s/%s",
                event.event_id, attempt, RETRY_ATTEMPTS,
            )
            if attempt < RETRY_ATTEMPTS:
                time.sleep(RETRY_BACKOFF_SECONDS * attempt)
            else:
                # The original offset is committed only after the DLQ write succeeds.
                send_to_dlq(dlq_producer, message, exc)
                consumer.commit()
                logger.error(
                    "OFFSET_COMMITTED_AFTER_RETRY_EXHAUSTED group=%s partition=%s offset=%s",
                    CONSUMER_GROUP, message.partition, message.offset,
                )
                return


def run():
    if APP_ROLE not in {"analytics", "fraud"}:
        raise RuntimeError("APP_ROLE must be analytics or fraud")

    health_server = start_health_server()
    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    consumer = None
    dlq_producer = None
    previous_assignment = set()

    try:
        while not STOP.is_set():
            try:
                ensure_schema()
                consumer = make_consumer()
                dlq_producer = make_dlq_producer()
                consumer.subscribe([KAFKA_TOPIC])
                logger.info(
                    "STARTED role=%s group=%s topic=%s bootstrap=%s offset_reset=%s",
                    APP_ROLE, CONSUMER_GROUP, KAFKA_TOPIC,
                    KAFKA_BOOTSTRAP_SERVERS, AUTO_OFFSET_RESET,
                )

                while not STOP.is_set():
                    records = consumer.poll(timeout_ms=1000, max_records=1)
                    assignment = set(consumer.assignment())
                    if assignment != previous_assignment:
                        logger.info(
                            "PARTITION_ASSIGNMENT group=%s member_role=%s partitions=%s",
                            CONSUMER_GROUP, APP_ROLE,
                            sorted([f"{tp.topic}-{tp.partition}" for tp in assignment]),
                        )
                        previous_assignment = assignment

                    HEALTH["ready"] = True
                    for _tp, messages in records.items():
                        for message in messages:
                            handle_message(message, dlq_producer, consumer)

            except Exception:
                HEALTH["ready"] = False
                logger.exception("Consumer loop failed; reconnecting in 5 seconds")
                time.sleep(5)
            finally:
                HEALTH["ready"] = False
                if consumer is not None:
                    try:
                        consumer.close(autocommit=False)
                    except Exception:
                        pass
                    consumer = None
                if dlq_producer is not None:
                    try:
                        dlq_producer.flush(timeout=5)
                        dlq_producer.close(timeout=5)
                    except Exception:
                        pass
                    dlq_producer = None
    finally:
        HEALTH["alive"] = False
        HEALTH["ready"] = False
        health_server.shutdown()
        logger.info("Consumer stopped")


if __name__ == "__main__":
    run()
