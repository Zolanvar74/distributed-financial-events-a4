import argparse
from kafka import KafkaProducer

from app.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC
from app.db import connect


def verify():
    with connect() as conn:
        analytics_count = conn.execute("SELECT COUNT(*) FROM analytics_events").fetchone()[0]
        fraud_count = conn.execute("SELECT COUNT(*) FROM fraud_events").fetchone()[0]
        suspicious_count = conn.execute(
            "SELECT COUNT(*) FROM fraud_events WHERE is_suspicious = TRUE"
        ).fetchone()[0]
        print("DATABASE VERIFICATION")
        print(f"analytics_events={analytics_count}")
        print(f"fraud_events={fraud_count}")
        print(f"suspicious_events={suspicious_count}")
        print("event_id is PRIMARY KEY in both result tables; repeated IDs cannot create a second row.")


def send_invalid():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        acks="all",
        retries=10,
        api_version_auto_timeout_ms=5000,
    )
    raw = b'{"event_id":'
    metadata = producer.send(KAFKA_TOPIC, key=b"ACC-INVALID", value=raw).get(timeout=30)
    producer.flush()
    producer.close()
    print(
        f"Invalid payload published: topic={metadata.topic} "
        f"partition={metadata.partition} offset={metadata.offset}"
    )


def show_order(account_id: str):
    with connect() as conn:
        rows = conn.execute(
            """
            SELECT event_id, event_type, amount, kafka_partition, kafka_offset
            FROM analytics_events
            WHERE account_id = %s
            ORDER BY kafka_partition, kafka_offset
            """,
            (account_id,),
        ).fetchall()
    print(f"Analytics events for account={account_id}")
    for row in rows:
        print(
            f"event_id={row[0]} type={row[1]} amount={row[2]} "
            f"partition={row[3]} offset={row[4]}"
        )


def main():
    parser = argparse.ArgumentParser(description="Project verification utilities")
    parser.add_argument("command", choices=["verify", "send-invalid", "order"])
    parser.add_argument("account_id", nargs="?")
    args = parser.parse_args()
    if args.command == "verify":
        verify()
    elif args.command == "send-invalid":
        send_invalid()
    elif args.command == "order":
        if not args.account_id:
            parser.error("order requires an account_id")
        show_order(args.account_id)


if __name__ == "__main__":
    main()
