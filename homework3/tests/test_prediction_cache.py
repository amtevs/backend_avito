import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4
import pytest
from redis.asyncio import Redis
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from repositories.prediction_cache import PredictionRedisStorage
import settings


def test_item_repository_returns_cached_prediction_without_postgres():
    connection = AsyncMock()
    cache = AsyncMock(spec=PredictionRedisStorage)
    cache.select.return_value = False
    repository = ItemRepository(connection, cache)

    result = asyncio.run(repository.get_prediction(42))

    assert result is False
    cache.select.assert_awaited_once_with("prediction:item:42")
    connection.fetchrow.assert_not_awaited()


def test_item_repository_caches_prediction_after_postgres_miss():
    connection = AsyncMock()
    connection.fetchrow.return_value = {
        "is_verified_seller": False,
        "images_qty": 0,
    }
    cache = AsyncMock(spec=PredictionRedisStorage)
    cache.select.return_value = None
    repository = ItemRepository(connection, cache)

    result = asyncio.run(repository.get_prediction(42))

    assert result is True
    connection.fetchrow.assert_awaited_once()
    cache.insert.assert_awaited_once_with("prediction:item:42", True)


def test_moderation_repository_returns_cached_task_result_without_postgres():
    connection = AsyncMock()
    cache = AsyncMock(spec=PredictionRedisStorage)
    expected = {
        "task_id": 42,
        "status": "completed",
        "is_violation": True,
        "error_message": None,
    }
    cache.select.return_value = expected
    repository = ModerationRepository(connection, cache)

    result = asyncio.run(repository.get_result(42))

    assert result == expected
    cache.select.assert_awaited_once_with("prediction:task:42")
    connection.fetchrow.assert_not_awaited()


@pytest.mark.integration
def test_redis_storage_reads_writes_and_deletes():
    client = Redis(
        host=settings.REDIS_HOST,
        port=settings.REDIS_PORT,
        decode_responses=True,
    )
    storage = PredictionRedisStorage(client=client)
    key = f"test:{uuid4()}"

    async def exercise():
        try:
            await storage.insert(key, {"is_violation": True})
            assert await storage.select(key) == {"is_violation": True}
            assert await client.ttl(key) > 0
            await storage.delete(key)
            assert await storage.select(key) is None
        finally:
            await client.aclose()

    asyncio.run(exercise())
