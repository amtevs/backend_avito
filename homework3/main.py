from contextlib import asynccontextmanager
import asyncpg
from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from routers.users import router as user_router
from clients.redis import redis_lifespan
import settings

DATABASE_URL = settings.DATABASE_URL


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db_pool = await asyncpg.create_pool(DATABASE_URL)
    try:
        async with redis_lifespan():
            yield
    finally:
        await app.state.db_pool.close()


app = FastAPI(lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def handle_validation_error(request: Request, error: RequestValidationError) -> JSONResponse:
    status_code = 400 if request.url.path == "/async_predict" else 422
    return JSONResponse(
        status_code=status_code,
        content={"detail": jsonable_encoder(error.errors())},
    )


app.include_router(user_router)
