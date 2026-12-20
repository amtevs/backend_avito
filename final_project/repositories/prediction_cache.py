import json
import logging
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any
from redis.asyncio import Redis
from redis.exceptions import RedisError
import settings
from clients.redis import get_redis_client
from observability.metrics import CACHE_REQUESTS_TOTAL

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PredictionRedisStorage:
    # TTL по умолчанию 5 минут сокращает повторные вызовы модели; при закрытии кэш удаляется сразу.
    TTL = timedelta(seconds=settings.REDIS_TTL_SECONDS)
    client: Redis = field(default_factory=get_redis_client)

    async def select(self, key: str) -> Any | None:
        try:
            value = await self.client.get(key)
        except RedisError:
            CACHE_REQUESTS_TOTAL.labels("error").inc()
            logger.warning("Не удалось прочитать кэш", exc_info=True)
            raise
        CACHE_REQUESTS_TOTAL.labels("hit" if value is not None else "miss").inc()
        return json.loads(value) if value is not None else None

    async def insert(self, key: str, value: Any) -> None:
        try:
            await self.client.set(key, json.dumps(value), ex=self.TTL)
        except RedisError:
            CACHE_REQUESTS_TOTAL.labels("error").inc()
            logger.warning("Не удалось записать кэш", exc_info=True)
            raise

    async def delete(self, key: str) -> None:
        try:
            await self.client.delete(key)
        except RedisError:
            CACHE_REQUESTS_TOTAL.labels("error").inc()
            logger.warning("Не удалось удалить кэш", exc_info=True)
            raise

    @staticmethod
    def item_key(item_id: int) -> str:
        return f"prediction:item:{item_id}"

    @staticmethod
    def task_key(task_id: int) -> str:
        return f"prediction:task:{task_id}"
