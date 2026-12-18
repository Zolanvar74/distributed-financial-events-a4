import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "financial-events")
KAFKA_DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "financial-events-dlq")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://banking_app:local-dev-change-me@localhost:5432/banking",
)
APP_ROLE = os.getenv("APP_ROLE", "producer")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "analytics-group")
AUTO_OFFSET_RESET = os.getenv("AUTO_OFFSET_RESET", "earliest")
RETRY_ATTEMPTS = int(os.getenv("RETRY_ATTEMPTS", "3"))
RETRY_BACKOFF_SECONDS = float(os.getenv("RETRY_BACKOFF_SECONDS", "1"))
FRAUD_THRESHOLD = os.getenv("FRAUD_THRESHOLD", "10000")
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8080"))
