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
MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))
PG_POOL_ACQUIRE_TIMEOUT_S = float(os.getenv("PG_POOL_ACQUIRE_TIMEOUT_S", "0.5"))
MODEL_MAX_CONCURRENCY = int(os.getenv("MODEL_MAX_CONCURRENCY", "20"))
MODEL_QUEUE_TIMEOUT_S = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))
