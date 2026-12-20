from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
import settings


_redis_client: Redis | None = None


@asynccontextmanager
async def redis_lifespan() -> AsyncIterator[None]:
    global _redis_client

    async with Redis(
        host=settings.REDIS_HOST,
        port=settings.REDIS_PORT,
        decode_responses=True,
        max_connections=5,
        socket_connect_timeout=0.15,
        socket_timeout=0.15,
        retry=Retry(NoBackoff(), retries=0),
    ) as client:
        _redis_client = client
        try:
            yield
        finally:
            _redis_client = None


def get_redis_client() -> Redis:
    if _redis_client is None:
        raise RuntimeError(
            "Redis-клиент доступен только во время работы приложения"
        )
    return _redis_client
