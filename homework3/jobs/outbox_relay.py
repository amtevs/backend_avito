import asyncio
import logging
import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from clients.kafka import get_kafka_producer
from clients.postgres import get_pg_connection
from repositories.outbox import OutboxPostgresStorage

BATCH_SIZE = 100
POLL_INTERVAL_S = 1.0
RECONNECT_INTERVAL_S = 5.0

logger = logging.getLogger("outbox_relay")
outbox = OutboxPostgresStorage()


async def publish_batch(
    producer: AIOKafkaProducer,
    limit: int = BATCH_SIZE,
) -> int:
    async with get_pg_connection() as connection:
        async with connection.transaction():
            rows = await outbox.select_unpublished_for_update(connection, limit)
            for row in rows:
                await producer.send_and_wait(
                    row["topic"],
                    key=row["key"],
                    value=row["payload"],
                )
            await outbox.mark_published(
                connection,
                [row["event_id"] for row in rows],
            )
    return len(rows)


async def main() -> None:
    while True:
        try:
            async with get_kafka_producer() as producer:
                logger.info("Relay запущен")
                while True:
                    published = await publish_batch(producer)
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
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(name)s] %(message)s",
    )
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
