import asyncpg
from redis.exceptions import RedisError

from clients.postgres import acquire_pool_connection
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from repositories.prediction_cache import PredictionRedisStorage
from services.moderation import assess_sync_prediction


class PredictionRepository:
    def __init__(self, pool: asyncpg.Pool, cache: PredictionRedisStorage | None = None) -> None:
        self._pool = pool
        self._cache = cache or PredictionRedisStorage()

    async def get_prediction(self, item_id: int) -> bool | None:
        key = PredictionRedisStorage.item_key(item_id)
        try:
            cached = await self._cache.select(key)
            if cached is not None:
                return bool(cached)
        except RedisError:
            pass

        async with acquire_pool_connection(self._pool) as connection:
            item = await ItemRepository(connection).get_for_prediction(item_id)
        if item is None:
            return None

        result = await assess_sync_prediction(item["is_verified_seller"], item["images_qty"])
        try:
            await self._cache.insert(key, result)
        except RedisError:
            pass
        return result

    async def get_task_result(self, task_id: int) -> dict | None:
        key = PredictionRedisStorage.task_key(task_id)
        try:
            cached = await self._cache.select(key)
            if cached is not None:
                return cached
        except RedisError:
            pass

        async with acquire_pool_connection(self._pool) as connection:
            result = await ModerationRepository(connection).get_result(task_id)
        if result is not None and result["status"] != "pending":
            try:
                await self._cache.insert(key, result)
            except RedisError:
                pass
        return result

    async def close_item(self, item_id: int) -> bool:
        async with acquire_pool_connection(self._pool) as connection:
            task_ids = await ItemRepository(connection).close(item_id)
        if task_ids is None:
            return False

        keys = [PredictionRedisStorage.item_key(item_id)]
        keys.extend(PredictionRedisStorage.task_key(task_id) for task_id in task_ids)
        for key in keys:
            try:
                await self._cache.delete(key)
            except RedisError:
                pass
        return True
