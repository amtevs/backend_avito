import asyncio
import asyncpg
import pytest
from fastapi.testclient import TestClient
from main import app
from repositories.items import ItemRepository
from repositories.users import UserRepository

DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"

@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client

@pytest.fixture
def create_ad(client):
    created_records = []

    def create(is_verified: bool, images_qty: int) -> tuple[int, int]:
        async def insert():
            connection = await asyncpg.connect(DATABASE_URL)
            try:
                user_id = await UserRepository(connection).create(
                    first_name="Тест",
                    last_name="Пользователь",
                    is_verified=is_verified,
                )
                item_id = await ItemRepository(connection).create(
                    seller_id=user_id,
                    name="Объявление",
                    description="Описание",
                    category=1,
                    images_qty=images_qty,
                )
                return user_id, item_id
            finally:
                await connection.close()

        records = asyncio.run(insert())
        created_records.append(records)
        return records

    yield create

    async def cleanup():
        connection = await asyncpg.connect(DATABASE_URL)
        try:
            for user_id, item_id in created_records:
                await connection.execute(
                    "DELETE FROM items WHERE id = $1", item_id
                )
                await connection.execute(
                    "DELETE FROM users WHERE id = $1", user_id
                )
        finally:
            await connection.close()

    asyncio.run(cleanup())


@pytest.mark.parametrize(
    ("is_verified", "images_qty", "expected"),
    [
        (False, 0, True),   
        (True, 0, False),   
        (False, 1, False),  
    ],
)
def test_simple_predict_result(
    client,
    create_ad,
    is_verified: bool,
    images_qty: int,
    expected: bool,
) -> None:
    _, item_id = create_ad(is_verified, images_qty)
    response = client.get(
        "/simple_predict",
        params={"item_id": item_id},
    )
    assert response.status_code == 200
    assert response.json() is expected

def test_create_user_and_item(client, create_ad) -> None:
    user_id, item_id = create_ad(is_verified=False, images_qty=2)

    async def get_item():
        connection = await asyncpg.connect(DATABASE_URL)
        try:
            return await ItemRepository(connection).get_for_prediction(item_id)
        finally:
            await connection.close()

    item = asyncio.run(get_item())
    assert user_id > 0
    assert item_id > 0
    assert item is not None
    assert item["seller_id"] == user_id
    assert item["images_qty"] == 2


@pytest.mark.parametrize(
    "params",
    [
        {},                         
        {"item_id": "не число"},   
    ],
)
def test_simple_predict_validates_item_id(client, params) -> None:
    response = client.get("/simple_predict", params=params)
    assert response.status_code == 422


def test_simple_predict_returns_404_for_missing_item(client) -> None:
    response = client.get(
        "/simple_predict",
        params={"item_id": 2_000_000_000},
    )
    assert response.status_code == 404