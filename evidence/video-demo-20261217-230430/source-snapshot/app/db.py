from decimal import Decimal
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from app.config import DATABASE_URL
from app.schemas import FinancialEvent


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS analytics_events (
    event_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    amount NUMERIC(20, 2) NOT NULL,
    currency CHAR(3) NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    payload JSONB NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_analytics_account_offset
    ON analytics_events(account_id, kafka_partition, kafka_offset);

CREATE TABLE IF NOT EXISTS fraud_events (
    event_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    amount NUMERIC(20, 2) NOT NULL,
    currency CHAR(3) NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    is_suspicious BOOLEAN NOT NULL,
    reason TEXT,
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    payload JSONB NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_fraud_account_offset
    ON fraud_events(account_id, kafka_partition, kafka_offset);
"""


def connect():
    return psycopg.connect(DATABASE_URL, connect_timeout=5)


def ensure_schema() -> None:
    with connect() as conn:
        conn.execute(SCHEMA_SQL)


def _common_values(event: FinancialEvent, message: Any):
    payload = event.model_dump(mode="json")
    return (
        event.event_id,
        event.account_id,
        event.event_type,
        Decimal(event.amount),
        event.currency,
        event.event_timestamp,
        message.topic,
        message.partition,
        message.offset,
        Jsonb(payload),
    )


def store_analytics(event: FinancialEvent, message: Any) -> bool:
    # The unique event_id makes the database effect idempotent.
    with connect() as conn:
        row = conn.execute(
            """
            INSERT INTO analytics_events (
                event_id, account_id, event_type, amount, currency,
                event_timestamp, kafka_topic, kafka_partition, kafka_offset, payload
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            _common_values(event, message),
        ).fetchone()
        return row is not None


def store_fraud(event: FinancialEvent, message: Any, threshold: Decimal) -> tuple[bool, bool, str | None]:
    amount = Decimal(event.amount)
    suspicious = amount >= threshold or (
        event.event_type == "WITHDRAWAL" and amount >= (threshold / Decimal("2"))
    )
    reason = None
    if amount >= threshold:
        reason = f"amount_at_or_above_threshold:{threshold}"
    elif event.event_type == "WITHDRAWAL" and amount >= (threshold / Decimal("2")):
        reason = f"large_withdrawal_at_or_above:{threshold / Decimal('2')}"

    values = _common_values(event, message)
    with connect() as conn:
        row = conn.execute(
            """
            INSERT INTO fraud_events (
                event_id, account_id, event_type, amount, currency,
                event_timestamp, kafka_topic, kafka_partition, kafka_offset,
                payload, is_suspicious, reason
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            values + (suspicious, reason),
        ).fetchone()
    return row is not None, suspicious, reason
