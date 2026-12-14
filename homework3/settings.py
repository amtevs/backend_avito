import os

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5435/hw",
)
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MODERATION_TOPIC = "moderation.requests"
MODERATION_DLQ_TOPIC = "moderation.requests.dlq"
MODERATION_CONSUMER_GROUP = "moderation-worker"
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_TTL_SECONDS = int(os.getenv("REDIS_TTL_SECONDS", "300"))
PREDICTION_DELAY_MIN_S = float(os.getenv("PREDICTION_DELAY_MIN_S", "0.1"))
PREDICTION_DELAY_MAX_S = float(os.getenv("PREDICTION_DELAY_MAX_S", "6"))
