from contextlib import asynccontextmanager
import asyncpg
from redis.exceptions import RedisError
from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from observability.middleware import PrometheusMiddleware
from observability.tracing import TraceMiddleware, configure_logging
from routers.users import router as user_router
from clients.postgres import acquire_pool_connection
from clients.redis import get_redis_client, redis_lifespan
from errors import DatabaseBusyError
import settings

configure_logging()

DATABASE_URL = settings.DATABASE_URL


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=0)
    try:
        async with redis_lifespan():
            yield
    finally:
        await app.state.db_pool.close()


app = FastAPI(lifespan=lifespan)
app.add_middleware(PrometheusMiddleware)
app.add_middleware(TraceMiddleware)


@app.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(content=generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.exception_handler(Exception)
async def handle_unexpected_error(request: Request, error: Exception) -> JSONResponse:
    request_id = getattr(request.state, "trace_id", None)
    headers = {"X-Request-ID": request_id} if request_id else None
    return JSONResponse(status_code=500, content={"detail": "Internal Server Error"}, headers=headers)


@app.exception_handler(DatabaseBusyError)
async def handle_database_busy(request: Request, error: DatabaseBusyError) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": str(error)})


@app.get("/health/live", include_in_schema=False)
async def health_live() -> dict:
    return {"status": "ok"}


@app.get("/health/ready", include_in_schema=False)
async def health_ready(request: Request) -> JSONResponse:
    dependencies = {"postgres": "ok", "redis": "ok"}
    try:
        async with acquire_pool_connection(request.app.state.db_pool) as connection:
            await connection.fetchval("SELECT 1", timeout=settings.PG_POOL_ACQUIRE_TIMEOUT_S)
    except (DatabaseBusyError, TimeoutError, OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
        dependencies["postgres"] = "unavailable"
    try:
        await get_redis_client().ping()
    except RedisError:
        dependencies["redis"] = "unavailable"
    if dependencies["postgres"] == "unavailable":
        status, code = "unavailable", 503
    elif dependencies["redis"] == "unavailable":
        status, code = "degraded", 200
    else:
        status, code = "ok", 200
    return JSONResponse(status_code=code, content={"status": status, "dependencies": dependencies})


@app.exception_handler(RequestValidationError)
async def handle_validation_error(request: Request, error: RequestValidationError) -> JSONResponse:
    status_code = 400 if request.url.path == "/async_predict" else 422
    return JSONResponse(
        status_code=status_code,
        content={"detail": jsonable_encoder(error.errors())},
    )


app.include_router(user_router)
