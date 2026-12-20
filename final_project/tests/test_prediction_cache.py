import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4
import pytest
from redis.asyncio import Redis
from repositories.prediction_cache import PredictionRedisStorage
from repositories.predictions import PredictionRepository
import settings


def test_item_repository_returns_cached_prediction_without_postgres():
    connection = AsyncMock()
    cache = AsyncMock(spec=PredictionRedisStorage)
    cache.select.return_value = False
    pool = AsyncMock()
    pool.acquire.return_value = connection
    repository = PredictionRepository(pool, cache)

    result = asyncio.run(repository.get_prediction(42))

    assert result is False
    cache.select.assert_awaited_once_with("prediction:item:42")
    pool.acquire.assert_not_awaited()


def test_item_repository_caches_prediction_after_postgres_miss():
    connection = AsyncMock()
    connection.fetchrow.return_value = {
        "is_verified_seller": False,
        "images_qty": 0,
    }
    cache = AsyncMock(spec=PredictionRedisStorage)
    cache.select.return_value = None
    pool = AsyncMock()
    pool.acquire.return_value = connection
    repository = PredictionRepository(pool, cache)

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
    pool = AsyncMock()
    repository = PredictionRepository(pool, cache)

    result = asyncio.run(repository.get_task_result(42))

    assert result == expected
    cache.select.assert_awaited_once_with("prediction:task:42")
    pool.acquire.assert_not_awaited()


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


def test_close_item_invalidates_item_and_task_keys(monkeypatch):
    from repositories.items import ItemRepository
    from unittest.mock import call

    monkeypatch.setattr(ItemRepository, "close", AsyncMock(return_value=[11, 12]))
    pool = AsyncMock()
    cache = AsyncMock(spec=PredictionRedisStorage)
    repository = PredictionRepository(pool, cache)

    assert asyncio.run(repository.close_item(42)) is True
    assert cache.delete.await_args_list == [
        call("prediction:item:42"),
        call("prediction:task:11"),
        call("prediction:task:12"),
    ]
