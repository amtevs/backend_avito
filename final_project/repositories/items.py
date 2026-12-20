import asyncpg
from errors import UserNotFoundError
from storages.postgres import ItemPostgresStorage


class ItemRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self._storage = ItemPostgresStorage(connection)

    async def create(self, seller_id: int, name: str, description: str,
                     category: int, images_qty: int) -> int:
        try:
            return await self._storage.create(seller_id, name, description, category, images_qty)
        except asyncpg.ForeignKeyViolationError as error:
            raise UserNotFoundError("Пользователь не найден") from error

    async def get_for_prediction(self, item_id: int) -> asyncpg.Record | None:
        return await self._storage.get_for_prediction(item_id)

    async def close(self, item_id: int) -> list[int] | None:
        return await self._storage.close(item_id)
