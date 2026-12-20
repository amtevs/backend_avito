from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
import asyncpg
import settings
from errors import DatabaseBusyError


@asynccontextmanager
async def acquire_pool_connection(pool: asyncpg.Pool) -> AsyncIterator[asyncpg.Connection]:
    try:
        connection = await pool.acquire(timeout=settings.PG_POOL_ACQUIRE_TIMEOUT_S)
    except (TimeoutError, OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as error:
        raise DatabaseBusyError("PostgreSQL недоступен или нет свободного соединения") from error
    try:
        yield connection
    finally:
        await pool.release(connection)


@asynccontextmanager
async def get_pg_connection() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(settings.DATABASE_URL)
    try:
        yield connection
    finally:
        await connection.close()
