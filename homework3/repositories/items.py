import asyncpg
from redis.exceptions import RedisError

from repositories.prediction_cache import PredictionRedisStorage
from services.moderation import assess_prediction


class ItemRepository:
    def __init__(
        self,
        connection: asyncpg.Connection,
        cache: PredictionRedisStorage | None = None,
    ) -> None:
        self._connection = connection
        self._cache = cache

    def _get_cache(self) -> PredictionRedisStorage:
        if self._cache is None:
            self._cache = PredictionRedisStorage()
        return self._cache

    async def create(
        self,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> int:
        item_id = await self._connection.fetchval(
            """
            INSERT INTO items (
                seller_id, name, description, category, images_qty
            )
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )
        return item_id

    async def get_for_prediction(self, item_id: int) -> asyncpg.Record | None:
        return await self._connection.fetchrow(
            """
            SELECT
                items.id AS item_id,
                items.name,
                items.description,
                items.category,
                items.images_qty,
                users.id AS seller_id,
                users.is_verified AS is_verified_seller,
                users.violations_qty
            FROM items
            JOIN users ON users.id = items.seller_id
            WHERE items.id = $1
                AND items.is_closed = FALSE
            """,
            item_id,
        )

    async def get_prediction(self, item_id: int) -> bool | None:
        cache = self._get_cache()
        key = cache.item_key(item_id)
        try:
            cached_result = await cache.select(key)
            if cached_result is not None:
                return bool(cached_result)
        except RedisError:
            pass

        item = await self.get_for_prediction(item_id)
        if item is None:
            return None

        result = await assess_prediction(
            is_verified_seller=item["is_verified_seller"],
            images_qty=item["images_qty"],
        )
        try:
            await cache.insert(key, result)
        except RedisError:
            pass
        return result

    async def close(self, item_id: int) -> bool:
        async with self._connection.transaction():
            item = await self._connection.fetchrow(
                "UPDATE items SET is_closed = TRUE WHERE id = $1 RETURNING id",
                item_id,
            )
            if item is None:
                return False

            task_ids = await self._connection.fetch(
                "SELECT id FROM moderation_results WHERE item_id = $1",
                item_id,
            )
            await self._connection.execute(
                "DELETE FROM moderation_results WHERE item_id = $1",
                item_id,
            )

        cache = self._get_cache()
        keys = [cache.item_key(item_id)]
        keys.extend(cache.task_key(row["id"]) for row in task_ids)
        for key in keys:
            try:
                await cache.delete(key)
            except RedisError:
                pass
        return True
