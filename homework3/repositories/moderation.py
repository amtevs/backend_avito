from uuid import uuid4
from typing import Any
import asyncpg
from redis.exceptions import RedisError
from repositories.outbox import OutboxPostgresStorage
from repositories.prediction_cache import PredictionRedisStorage


class ModerationRepository:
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

    async def create_pending_task(self, item_id: int) -> asyncpg.Record | None:
        async with self._connection.transaction():
            task = await self._connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id, status)
                SELECT id, 'pending'
                FROM items
                WHERE id = $1 AND is_closed = FALSE
                RETURNING id AS task_id, created_at
                """,
                item_id,
            )
            if task is None:
                return None

            event_id = uuid4()
            payload = {
                "task_id": task["task_id"],
                "item_id": item_id,
                "created_at": task["created_at"].isoformat(),
            }
            await OutboxPostgresStorage().insert(
                connection=self._connection,
                topic="moderation.requests",
                key=str(item_id),
                payload=payload,
                event_id=event_id,
            )
        return task

    async def get_result(self, task_id: int) -> dict[str, Any] | None:
        cache = self._get_cache()
        key = cache.task_key(task_id)
        try:
            cached_result = await cache.select(key)
            if cached_result is not None:
                return cached_result
        except RedisError:
            pass

        row = await self._connection.fetchrow(
            """
            SELECT
                id AS task_id,
                status,
                is_violation,
                error_message
            FROM moderation_results
            WHERE id = $1
            """,
            task_id,
        )
        if row is None:
            return None
        result = dict(row)
        if result["status"] != "pending":
            try:
                await cache.insert(key, result)
            except RedisError:
                pass
        return result
