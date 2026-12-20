import asyncio
import json
import logging
import random
from datetime import datetime, timezone
from typing import Any
from uuid import UUID
import asyncpg
from aiokafka import AIOKafkaProducer, ConsumerRecord
from aiokafka.errors import KafkaError
from prometheus_client import start_http_server
import settings
from clients.kafka import get_kafka_consumer, get_kafka_producer
from clients.postgres import get_pg_connection
from errors import ModelError, PermanentModerationError, TemporaryModerationError
from observability.tracing import configure_logging, new_trace_id, trace_id
from observability.metrics import (
    MODERATION_DLQ_TOTAL,
    MODERATION_MESSAGES_TOTAL,
    MODERATION_RETRIES_TOTAL,
    MODERATION_TASK_E2E_SECONDS,
)
from repositories.items import ItemRepository
from services.moderation import assess_prediction

MAX_ATTEMPTS = 3
BACKOFF_BASE_S = 0.5
BACKOFF_MAX_S = 10.0
BACKOFF_JITTER_S = 0.5
RECONNECT_INTERVAL_S = 5.0

logger = logging.getLogger("moderation_worker")


def parse_event(raw: bytes) -> dict[str, Any]:
    try:
        event = json.loads(raw.decode("utf-8"))
        if not isinstance(event, dict):
            raise TypeError("Ожидался JSON-объект")
        event["event_id"] = str(UUID(event["event_id"]))
        event["task_id"] = int(event["task_id"])
        event["item_id"] = int(event["item_id"])
        return event
    except (
        UnicodeDecodeError,
        json.JSONDecodeError,
        KeyError,
        TypeError,
        ValueError,
    ) as error:
        raise PermanentModerationError(f"Невалидное сообщение: {error}") from error


async def handle_event(
    connection: asyncpg.Connection,
    event: dict[str, Any],
) -> bool:
    try:
        async with connection.transaction():
            event_id = UUID(event["event_id"])
            inserted_event = await connection.fetchval(
                """
                INSERT INTO processed_events (event_id)
                VALUES ($1)
                ON CONFLICT DO NOTHING
                RETURNING event_id
                """,
                event_id,
            )
            if inserted_event is None:
                logger.info("Пропускаем повторное событие %s", event_id)
                return False

            item = await ItemRepository(connection).get_for_prediction(event["item_id"])
            if item is None:
                raise PermanentModerationError(
                    f"Объявление {event['item_id']} не найдено"
                )
            is_violation = await assess_prediction(
                is_verified_seller=item["is_verified_seller"],
                images_qty=item["images_qty"],
            )
            result = await connection.fetchrow(
                """
                UPDATE moderation_results
                SET status = 'completed',
                    is_violation = $2,
                    error_message = NULL,
                    processed_at = clock_timestamp()
                WHERE id = $1
                RETURNING EXTRACT(EPOCH FROM (processed_at - created_at)) AS e2e_seconds
                """,
                event["task_id"],
                is_violation,
            )
            if result is None:
                raise PermanentModerationError(f"Задача {event['task_id']} не найдена")
        MODERATION_TASK_E2E_SECONDS.observe(float(result["e2e_seconds"]))
        return True
    except (TemporaryModerationError, PermanentModerationError):
        raise
    except ModelError as error:
        raise TemporaryModerationError(str(error)) from error
    except (
        asyncpg.PostgresError,
        asyncpg.InterfaceError,
        OSError,
        TimeoutError,
    ) as error:
        raise TemporaryModerationError(str(error)) from error
    except Exception as error:
        raise PermanentModerationError(str(error)) from error


def backoff_delay(attempt: int) -> float:
    return min(BACKOFF_BASE_S * 2**attempt, BACKOFF_MAX_S) + random.uniform(
        0,
        BACKOFF_JITTER_S,
    )


async def handle_with_retry(
    connection: asyncpg.Connection,
    event: dict[str, Any],
) -> bool:
    for attempt in range(MAX_ATTEMPTS):
        try:
            return await handle_event(connection, event)
        except PermanentModerationError as error:
            error.attempts = attempt + 1
            raise
        except TemporaryModerationError as error:
            if attempt + 1 == MAX_ATTEMPTS:
                error.attempts = MAX_ATTEMPTS
                raise
            MODERATION_RETRIES_TOTAL.inc()
            await asyncio.sleep(backoff_delay(attempt))
    return False


async def send_to_dlq(
    producer: AIOKafkaProducer,
    msg: ConsumerRecord,
    error: Exception,
    attempts: int,
) -> None:
    raw_message = msg.value.decode("utf-8", errors="replace")
    try:
        original = json.loads(raw_message)
    except json.JSONDecodeError:
        original = raw_message
        
    payload = {
        "error_type": type(error).__name__,
        "error": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source": {
            "topic": msg.topic,
            "partition": msg.partition,
            "offset": msg.offset,
        },
        "original": original,
    }
    key = msg.key.decode("utf-8") if msg.key else None
    await producer.send_and_wait(
        settings.MODERATION_DLQ_TOPIC,
        key=key,
        value=payload,
    )
    MODERATION_DLQ_TOTAL.inc()


def get_event_ids(raw: bytes) -> tuple[UUID | None, int | None]:
    event = {}
    try:
        event = json.loads(raw.decode("utf-8"))
        event_id = UUID(event["event_id"])
    except (
        UnicodeDecodeError,
        json.JSONDecodeError,
        KeyError,
        TypeError,
        ValueError,
    ):
        event_id = None

    try:
        task_id = int(event["task_id"])
    except (KeyError, TypeError, ValueError):
        task_id = None
    return event_id, task_id


async def mark_failed(
    connection: asyncpg.Connection,
    raw: bytes,
    error: Exception,
) -> None:
    event_id, task_id = get_event_ids(raw)
    async with connection.transaction():
        if event_id is not None:
            await connection.execute(
                """
                INSERT INTO processed_events (event_id)
                VALUES ($1)
                ON CONFLICT DO NOTHING
                """,
                event_id,
            )
        result = None
        if task_id is not None:
            result = await connection.fetchval(
                """
                UPDATE moderation_results
                SET status = 'failed',
                    error_message = $2,
                    processed_at = clock_timestamp()
                WHERE id = $1
                RETURNING EXTRACT(EPOCH FROM (processed_at - created_at))
                """,
                task_id,
                str(error),
            )
    if result is not None:
        MODERATION_TASK_E2E_SECONDS.observe(float(result))


async def _process_message(
    connection: asyncpg.Connection,
    dlq_producer: AIOKafkaProducer,
    msg: ConsumerRecord,
) -> None:
    key = msg.key.decode("utf-8") if msg.key else None
    logger.info(
        "Получено сообщение: partition=%s offset=%s key=%s",
        msg.partition,
        msg.offset,
        key,
    )

    try:
        event = parse_event(msg.value)
        processed = await handle_with_retry(connection, event)
        MODERATION_MESSAGES_TOTAL.labels("completed" if processed else "duplicate").inc()
        logger.info("Обработано: %s (новое=%s)", event["event_id"], processed)
    except (PermanentModerationError, TemporaryModerationError) as error:
        attempts = getattr(error, "attempts", 1)
        logger.error("Не удалось обработать сообщение: %s", error)
        await send_to_dlq(dlq_producer, msg, error, attempts)
        await mark_failed(connection, msg.value, error)
        MODERATION_MESSAGES_TOTAL.labels("failed").inc()


async def process_message(
    connection: asyncpg.Connection,
    dlq_producer: AIOKafkaProducer,
    msg: ConsumerRecord,
) -> None:
    headers = dict(getattr(msg, "headers", None) or [])
    raw_trace_id = headers.get("trace_id")
    request_id = raw_trace_id.decode("utf-8", errors="replace") if raw_trace_id else new_trace_id()
    token = trace_id.set(request_id)
    try:
        await _process_message(connection, dlq_producer, msg)
    finally:
        trace_id.reset(token)


async def consume_messages(
    connection: asyncpg.Connection,
    dlq_producer: AIOKafkaProducer,
    consumer,
) -> None:
    async for msg in consumer:
        await process_message(connection, dlq_producer, msg)
        await consumer.commit()


async def main() -> None:
    while True:
        try:
            async with (
                get_pg_connection() as connection,
                get_kafka_producer() as dlq_producer,
                get_kafka_consumer(
                    settings.MODERATION_TOPIC,
                    settings.MODERATION_CONSUMER_GROUP,
                ) as consumer,
            ):
                logger.info(
                    "Читаем %s в группе %s",
                    settings.MODERATION_TOPIC,
                    settings.MODERATION_CONSUMER_GROUP,
                )
                await consume_messages(connection, dlq_producer, consumer)
        except asyncio.CancelledError:
            raise
        except (
            KafkaError,
            asyncpg.PostgresError,
            asyncpg.InterfaceError,
            OSError,
            TimeoutError,
        ) as error:
            logger.warning(
                "Kafka или PostgreSQL недоступны (%s), повтор через %s с",
                error,
                RECONNECT_INTERVAL_S,
            )
            await asyncio.sleep(RECONNECT_INTERVAL_S)


if __name__ == "__main__":
    start_http_server(8001)
    configure_logging()
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
