import asyncio
import logging
import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import start_http_server
from clients.kafka import get_kafka_producer
from clients.postgres import get_pg_connection
from observability.tracing import configure_logging, trace_id
from observability.metrics import OUTBOX_OLDEST_UNPUBLISHED_AGE_SECONDS, OUTBOX_UNPUBLISHED
from repositories.outbox import OutboxPostgresStorage

BATCH_SIZE = 100
POLL_INTERVAL_S = 1.0
RECONNECT_INTERVAL_S = 5.0

logger = logging.getLogger("outbox_relay")
outbox = OutboxPostgresStorage()


async def update_outbox_metrics() -> None:
    async with get_pg_connection() as connection:
        count, age = await outbox.get_unpublished_stats(connection)
    OUTBOX_UNPUBLISHED.set(count)
    OUTBOX_OLDEST_UNPUBLISHED_AGE_SECONDS.set(age)


async def publish_batch(
    producer: AIOKafkaProducer,
    limit: int = BATCH_SIZE,
) -> int:
    async with get_pg_connection() as connection:
        async with connection.transaction():
            rows = await outbox.select_unpublished_for_update(connection, limit)
            for row in rows:
                request_id = row.get("trace_id") or str(row["event_id"])
                token = trace_id.set(request_id)
                try:
                    await producer.send_and_wait(
                        row["topic"],
                        key=row["key"],
                        value=row["payload"],
                        headers=[("trace_id", request_id.encode("utf-8"))],
                    )
                    logger.info("Событие %s отправлено", row["event_id"])
                finally:
                    trace_id.reset(token)
            await outbox.mark_published(
                connection,
                [row["event_id"] for row in rows],
            )
    return len(rows)


async def main() -> None:
    while True:
        try:
            await update_outbox_metrics()
            async with get_kafka_producer() as producer:
                logger.info("Relay запущен")
                while True:
                    published = await publish_batch(producer)
                    await update_outbox_metrics()
                    if published == 0:
                        await asyncio.sleep(POLL_INTERVAL_S)
        except asyncio.CancelledError:
            raise
        except (
            KafkaError,
            asyncpg.PostgresError,
            asyncpg.InterfaceError,
            OSError,
        ) as error:
            logger.warning(
                "Kafka или PostgreSQL недоступны (%s), повтор через %s с",
                error,
                RECONNECT_INTERVAL_S,
            )
            await asyncio.sleep(RECONNECT_INTERVAL_S)


if __name__ == "__main__":
    start_http_server(8002)
    configure_logging()
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
