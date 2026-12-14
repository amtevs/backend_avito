import json
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any
from redis.asyncio import Redis
import settings
from clients.redis import get_redis_client


@dataclass(frozen=True)
class PredictionRedisStorage:
    TTL = timedelta(seconds=settings.REDIS_TTL_SECONDS)
    client: Redis = field(default_factory=get_redis_client)

    async def select(self, key: str) -> Any | None:
        value = await self.client.get(key)
        return json.loads(value) if value is not None else None

    async def insert(self, key: str, value: Any) -> None:
        await self.client.set(key, json.dumps(value), ex=self.TTL)

    async def delete(self, key: str) -> None:
        await self.client.delete(key)

    @staticmethod
    def item_key(item_id: int) -> str:
        return f"prediction:item:{item_id}"

    @staticmethod
    def task_key(task_id: int) -> str:
        return f"prediction:task:{task_id}"
