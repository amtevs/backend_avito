from contextlib import asynccontextmanager
import asyncpg
from fastapi import FastAPI
from routers.users import router as user_router

DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db_pool = await asyncpg.create_pool(DATABASE_URL)
    try:
        yield
    finally:
        await app.state.db_pool.close()

app = FastAPI(lifespan=lifespan)
app.include_router(user_router)