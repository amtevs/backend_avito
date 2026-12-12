from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
import asyncpg
import settings


@asynccontextmanager
async def get_pg_connection() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(settings.DATABASE_URL)
    try:
        yield connection
    finally:
        await connection.close()
